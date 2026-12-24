package main

import (
	"fmt"
	"log"
	"net"

	"github.com/pion/ice/v4"
	"github.com/pion/webrtc/v4"
)

// Do not log candidate addresses, ports, or ICE credentials.
func candidateSummary(c *webrtc.ICECandidate) string {
	family := "unknown"
	if ip := net.ParseIP(c.Address); ip != nil {
		family = "IPv6"
		if ip.To4() != nil {
			family = "IPv4"
		}
	}
	return fmt.Sprintf("%s/%s/%s", c.Protocol, family, c.Typ)
}

// A bare external IP maps all addresses in its family to one candidate.
// Pion keeps only the first duplicate IP:port, so don't let a loopback
// socket claim a forwarded port. Explicit external/local mappings are left alone.
func allowMuxIP(ip net.IP, nat1To1IPs []string) bool {
	if ip.IsLoopback() {
		for _, raw := range nat1To1IPs {
			if external := net.ParseIP(raw); external != nil && (external.To4() != nil) == (ip.To4() != nil) {
				return false
			}
		}
	}
	return true
}

func listenICEUDP(port int, nat1To1IPs []string) (ice.UDPMux, error) {
	if port == 0 {
		return nil, nil
	}
	if port < 0 || port > 65535 {
		return nil, fmt.Errorf("port %d outside 0-65535", port)
	}

	// Bind each eligible IPv4 and IPv6 interface address, not a wildcard
	// socket: the mux needs the actual local address to route packets.
	mux, err := ice.NewMultiUDPMuxFromPort(port, ice.UDPMuxFromPortWithLoopback(),
		ice.UDPMuxFromPortWithIPFilter(func(ip net.IP) bool { return allowMuxIP(ip, nat1To1IPs) }))
	if err != nil {
		return nil, err
	}
	if len(mux.GetListenAddresses()) == 0 {
		_ = mux.Close()
		return nil, fmt.Errorf("no eligible local addresses for UDP port %d", port)
	}
	log.Printf("[webrtc] ICE-UDP host mux listening on port %d", port)
	return mux, nil
}

// Pion ICE v4.0.8 gathers TCP for the union of TCP and UDP address
// families. Filter at the mux, not via SetIPFilter, which also affects UDP.
type boundTCPMux struct {
	ice.TCPMux
	ip         net.IP
	nat1To1IPs []string
}

func (m boundTCPMux) GetConnByUfrag(ufrag string, ipv6 bool, local net.IP) (net.PacketConn, error) {
	matches := m.ip.Equal(local)
	if m.ip.IsUnspecified() {
		matches = (m.ip.To4() == nil) == ipv6 && allowMuxIP(local, m.nat1To1IPs)
	}
	if !matches {
		// MultiTCPMuxDefault.GetAllConns skips nil connections.
		return nil, nil
	}
	return m.TCPMux.GetConnByUfrag(ufrag, ipv6, local)
}

func listenICETCP(address string, nat1To1IPs []string) (ice.TCPMux, []webrtc.NetworkType) {
	if address == "" {
		return nil, nil
	}
	addr, err := net.ResolveTCPAddr("tcp", address)
	if err != nil {
		log.Printf("[webrtc] warning: invalid ICE-TCP listener %q: %v (UDP only)", address, err)
		return nil, nil
	}

	var muxes []ice.TCPMux
	var networks []webrtc.NetworkType
	// Separate sockets avoid relying on platform-specific dual-stack defaults.
	// An omitted host requests both families; an explicit host selects one.
	for _, network := range []webrtc.NetworkType{webrtc.NetworkTypeTCP4, webrtc.NetworkTypeTCP6} {
		if addr.IP != nil && (addr.IP.To4() != nil) != (network == webrtc.NetworkTypeTCP4) {
			continue
		}
		ln, err := net.ListenTCP(network.String(), addr)
		if err != nil {
			log.Printf("[webrtc] warning: failed to bind ICE %s on %s: %v", network, addr, err)
			continue
		}
		bound := ln.Addr().(*net.TCPAddr)
		addr.Port = bound.Port // Share the OS-assigned port for :0.
		muxes = append(muxes, boundTCPMux{webrtc.NewICETCPMux(nil, ln, 8), bound.IP, nat1To1IPs})
		networks = append(networks, network)
		log.Printf("[webrtc] ICE-TCP passive mux listening on %s (%s)", bound, network)
	}
	if len(muxes) == 0 {
		return nil, nil
	}
	return ice.NewMultiTCPMuxDefault(muxes...), networks
}
