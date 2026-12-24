package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ntnj/tunwg"
	"github.com/pion/ice/v4"
)

type Config struct {
	ListenAddr     string
	ICETCPAddr     string
	ICEUDPMux      ice.UDPMux // Optional; owned and closed by WebRTCManager.
	NAT1To1IPs     []string
	Tunwg          bool
	TunwgName      string
	UpstreamURL    *url.URL
	STUNServers    []string
	AllowHTTPProxy bool
	MaxPeers       int
}

func main() {
	listenAddr := flag.String("listen", ":0", "HTTP address to listen on (ignored when -tunwg is set)")
	iceTCPAddr := flag.String("ice-tcp-listen", ":0", "Passive ICE-TCP address (:port tries IPv4 and IPv6; empty to disable)")
	iceUDPPort := flag.Int("ice-udp-port", 0, "Shared port for ICE-UDP host candidates on IPv4 and IPv6 (0 uses dynamic ports; STUN sockets remain dynamic)")
	nat1To1Raw := flag.String("nat-1to1-ips", "", "Optional comma-separated external IPs to advertise for 1:1 NAT (e.g. Docker host IP)")
	useTunwg := flag.Bool("tunwg", false, "Listen using a github.com/ntnj/tunwg WireGuard tunnel listener")
	tunwgName := flag.String("tunwg-name", "webrtc-proxy", "Listener name passed to tunwg.NewListener when -tunwg is set")
	upstreamRaw := flag.String("upstream", "", "Upstream HTTP(S) URL, optionally with a path prefix (required, e.g. http://localhost:8080)")
	stunRaw := flag.String("stun", "stun:stun.l.google.com:19302", "Comma-separated STUN server URLs (empty to disable)")
	allowHTTP := flag.Bool("allow-http-proxy", false, "Allow direct HTTP/WS reverse-proxying for non-WebRTC endpoints (for unmodified clients)")
	maxPeers := flag.Int("max-peers", 64, "Maximum number of concurrent WebRTC peer connections")
	flag.Parse()

	upstreamClean := strings.TrimRight(strings.TrimSpace(*upstreamRaw), "/")
	if upstreamClean == "" {
		log.Fatalf("-upstream is required (e.g. -upstream http://localhost:8080)")
	}
	upstreamURL, err := url.Parse(upstreamClean)
	if err != nil || (upstreamURL.Scheme != "http" && upstreamURL.Scheme != "https") ||
		upstreamURL.Hostname() == "" || upstreamURL.RawQuery != "" || upstreamURL.ForceQuery || upstreamURL.Fragment != "" {
		log.Fatal("-upstream must be an HTTP(S) URL without a query or fragment")
	}
	if *maxPeers <= 0 {
		log.Fatal("-max-peers must be positive")
	}

	var stunServers []string
	for _, s := range strings.Split(*stunRaw, ",") {
		s = strings.TrimSpace(s)
		if s != "" {
			stunServers = append(stunServers, s)
		}
	}

	var nat1To1IPs []string
	for _, ip := range strings.Split(*nat1To1Raw, ",") {
		ip = strings.TrimSpace(ip)
		if ip != "" {
			nat1To1IPs = append(nat1To1IPs, ip)
		}
	}

	udpMux, err := listenICEUDP(*iceUDPPort, nat1To1IPs)
	if err != nil {
		log.Fatalf("failed to configure -ice-udp-port: %v", err)
	}

	cfg := Config{
		ListenAddr:     *listenAddr,
		ICETCPAddr:     strings.TrimSpace(*iceTCPAddr),
		ICEUDPMux:      udpMux,
		NAT1To1IPs:     nat1To1IPs,
		Tunwg:          *useTunwg,
		TunwgName:      strings.TrimSpace(*tunwgName),
		UpstreamURL:    upstreamURL,
		STUNServers:    stunServers,
		AllowHTTPProxy: *allowHTTP,
		MaxPeers:       *maxPeers,
	}

	var ln net.Listener
	if cfg.Tunwg {
		ln, err = tunwg.NewListener(cfg.TunwgName)
		if err != nil {
			log.Fatalf("failed to create tunwg listener: %v", err)
		}
		apiDomain := os.Getenv("TUNWG_API")
		if apiDomain == "" {
			apiDomain = "l.tunwg.com"
		}
		log.Printf("tunwg listener addr: %s (url: https://%s.%s)", ln.Addr().String(), ln.Addr().String(), apiDomain)
	} else {
		ln, err = net.Listen("tcp", cfg.ListenAddr)
		if err != nil {
			log.Fatalf("failed to listen on %s: %v", cfg.ListenAddr, err)
		}
		if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
			log.Printf("http listener addr: %s (url: http://localhost:%d)", ln.Addr().String(), tcpAddr.Port)
		}
	}

	manager := NewWebRTCManager(cfg)
	handler := NewProxyHandler(cfg, manager)

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
	}

	go func() {
		log.Printf("webrtc-proxy listening on %s (%s) -> upstream %s://%s (allow-http-proxy=%v, stun-servers=%d)",
			ln.Addr().String(), ln.Addr().Network(), cfg.UpstreamURL.Scheme, cfg.UpstreamURL.Host, cfg.AllowHTTPProxy, len(cfg.STUNServers))
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Printf("shutting down proxy...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	manager.CloseAll()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("http shutdown error: %v", err)
	}
}
