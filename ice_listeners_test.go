package main

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/webrtc/v4"
)

func iceTestOffer(t *testing.T) (*webrtc.PeerConnection, webrtc.SessionDescription) {
	t.Helper()
	var se webrtc.SettingEngine
	se.SetIncludeLoopbackCandidate(true)
	se.SetIPFilter(net.IP.IsLoopback)
	pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(se)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	if _, err := pc.CreateDataChannel("control", nil); err != nil {
		t.Fatal(err)
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	return pc, offer
}

func iceAnswerCandidates(t *testing.T, answer *webrtc.SessionDescription) []ice.Candidate {
	t.Helper()
	var candidates []ice.Candidate
	for line := range strings.Lines(answer.SDP) {
		if raw, ok := strings.CutPrefix(strings.TrimSpace(line), "a=candidate:"); ok {
			c, err := ice.UnmarshalCandidate(raw)
			if err != nil {
				t.Fatal(err)
			}
			candidates = append(candidates, c)
		}
	}
	return candidates
}

func TestICETCPBoundAddressPreservesUDP(t *testing.T) {
	_, offer := iceTestOffer(t)
	var baseline []string
	for _, address := range []string{"", "127.0.0.1:0"} {
		m := NewWebRTCManager(Config{ICETCPAddr: address, MaxPeers: 1})
		t.Cleanup(m.CloseAll)
		answer, _, err := m.HandleOffer(t.Context(), offer.SDP)
		if err != nil {
			t.Fatal(err)
		}
		var udp []string
		var tcpPort int
		for _, c := range iceAnswerCandidates(t, answer) {
			if c.NetworkType().IsTCP() {
				if address == "" || c.Address() != "127.0.0.1" || c.TCPType() != ice.TCPTypePassive {
					t.Fatalf("unexpected TCP candidate on %q: %s", address, c)
				}
				tcpPort = c.Port()
			} else {
				udp = append(udp, c.Address())
			}
		}
		slices.Sort(udp)
		if address == "" {
			if !slices.Contains(udp, "127.0.0.1") {
				t.Fatalf("missing UDP loopback: %v", udp)
			}
			baseline = udp
			continue
		}
		if tcpPort == 0 || !slices.Equal(udp, baseline) {
			t.Fatalf("got TCP port %d, UDP addresses %v; expected TCP and UDP %v", tcpPort, udp, baseline)
		}
		m.CloseAll()
		ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: tcpPort})
		if err != nil {
			t.Fatalf("TCP listener not released: %v", err)
		}
		_ = ln.Close()
	}
}

func TestICEWildcardTCPFamilies(t *testing.T) {
	mux, networks := listenICETCP(":0", nil)
	if mux == nil {
		t.Fatal("no TCP listener")
	}
	defer mux.Close()
	var port int
	for _, network := range []webrtc.NetworkType{webrtc.NetworkTypeTCP4, webrtc.NetworkTypeTCP6} {
		ip := net.IPv4(127, 0, 0, 1)
		if network == webrtc.NetworkTypeTCP6 {
			ip = net.IPv6loopback
		}
		conns, err := mux.(ice.AllConnsGetter).GetAllConns("test", network == webrtc.NetworkTypeTCP6, ip)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(networks, network) {
			if len(conns) != 0 {
				t.Fatalf("unbound %s was advertised", network)
			}
			continue
		}
		if len(conns) != 1 {
			t.Fatalf("got %d mux connections for %s", len(conns), network)
		}
		got := conns[0].LocalAddr().(*net.TCPAddr).Port
		if got == 0 || (port != 0 && port != got) {
			t.Fatalf("expected shared TCP port, got %d and %d", port, got)
		}
		port = got
	}
}

func TestICEMuxMappedLoopback(t *testing.T) {
	loopback := net.IPv4(127, 0, 0, 1)
	mapping := []string{"192.0.2.1"}
	if allowMuxIP(loopback, mapping) || !allowMuxIP(net.IPv6loopback, mapping) ||
		!allowMuxIP(net.IPv4(10, 0, 0, 1), mapping) {
		t.Fatal("only the mapped family's loopback should be excluded")
	}
	if !allowMuxIP(loopback, []string{"192.0.2.1/127.0.0.1"}) {
		t.Fatal("explicit loopback mapping was excluded")
	}
}

func TestICECandidateSummary(t *testing.T) {
	c := &webrtc.ICECandidate{
		Address: "2001:db8::1", Port: 12345, RelatedAddress: "192.0.2.1",
		Protocol: webrtc.ICEProtocolUDP, Typ: webrtc.ICECandidateTypeSrflx,
	}
	if got := candidateSummary(c); got != "udp/IPv6/srflx" {
		t.Fatalf("unexpected ICE diagnostic: %q", got)
	}
}

func TestICESharedUDPPort(t *testing.T) {
	for _, invalid := range []int{-1, 65536} {
		if _, err := listenICEUDP(invalid, nil); err == nil {
			t.Fatalf("accepted invalid port %d", invalid)
		}
	}
	if mux, err := listenICEUDP(0, nil); mux != nil || err != nil {
		t.Fatalf("default should use dynamic ports, got %v, %v", mux, err)
	}
	ln, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	port := ln.LocalAddr().(*net.UDPAddr).Port
	_, err = listenICEUDP(port, nil)
	_ = ln.Close()
	if err == nil {
		t.Fatal("occupied port did not fail")
	}
	mux, err := listenICEUDP(port, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := NewWebRTCManager(Config{ICEUDPMux: mux, MaxPeers: 2})
	t.Cleanup(m.CloseAll)
	for range 2 {
		pc, offer := iceTestOffer(t)
		connected := make(chan struct{}, 1)
		pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
			if state == webrtc.PeerConnectionStateConnected {
				connected <- struct{}{}
			}
		})
		if err := pc.SetLocalDescription(offer); err != nil {
			t.Fatal(err)
		}
		answer, _, err := m.HandleOffer(t.Context(), offer.SDP)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range iceAnswerCandidates(t, answer) {
			if !c.NetworkType().IsUDP() || c.Port() != port {
				t.Fatalf("unexpected candidate for UDP port %d: %s", port, c)
			}
		}
		if err := pc.SetRemoteDescription(*answer); err != nil {
			t.Fatal(err)
		}
		select {
		case <-connected:
		case <-time.After(5 * time.Second):
			t.Fatal("ICE connection timed out")
		}
	}
	m.CloseAll()
	rebound, err := listenICEUDP(port, nil)
	if err != nil {
		t.Fatalf("UDP listener not released: %v", err)
	}
	_ = rebound.Close()
}

func TestICEPeerReservations(t *testing.T) {
	invalid := NewWebRTCManager(Config{MaxPeers: 1, STUNServers: []string{"bad-scheme:"}})
	t.Cleanup(invalid.CloseAll)
	if _, _, err := invalid.HandleOffer(t.Context(), ""); err == nil || invalid.ActivePeerCount() != 0 {
		t.Fatal("peer creation failure should release the reservation")
	}

	m := NewWebRTCManager(Config{MaxPeers: 2})
	t.Cleanup(m.CloseAll)
	_, offer := iceTestOffer(t)
	if _, _, err := m.HandleOffer(t.Context(), "invalid"); err == nil || m.ActivePeerCount() != 0 {
		t.Fatal("invalid offer should fail without retaining a reservation")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := m.HandleOffer(ctx, offer.SDP); !errors.Is(err, context.Canceled) || m.ActivePeerCount() != 0 {
		t.Fatalf("canceled offer retained a reservation or returned unexpected error: %v", err)
	}

	const attempts = 16
	start := make(chan struct{})
	results := make(chan error, attempts)
	for range attempts {
		go func() {
			<-start
			_, _, err := m.HandleOffer(t.Context(), offer.SDP)
			results <- err
		}()
	}
	close(start)
	accepted := 0
	for range attempts {
		if err := <-results; err == nil {
			accepted++
		} else if !errors.Is(err, errMaxPeers) {
			t.Errorf("unexpected error: %v", err)
		}
	}
	if accepted != 2 || m.ActivePeerCount() != 2 {
		t.Fatalf("accepted %d, active %d; want 2", accepted, m.ActivePeerCount())
	}
	m.CloseAll()
	if _, _, err := m.HandleOffer(t.Context(), offer.SDP); !errors.Is(err, net.ErrClosed) || m.ActivePeerCount() != 0 {
		t.Fatalf("expected closed manager with no peers, got %v", err)
	}
}
