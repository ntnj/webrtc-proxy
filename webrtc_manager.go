package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/webrtc/v4"
)

var errMaxPeers = errors.New("max peers limit reached")

type WebRTCManager struct {
	cfg        Config
	api        *webrtc.API
	tcpMux     ice.TCPMux
	httpClient *http.Client

	mu     sync.Mutex
	peers  map[string]*peerSession // Includes pending offers; nil after shutdown.
	offers sync.WaitGroup
}

type peerSession struct {
	id        string
	pc        *webrtc.PeerConnection
	cancel    context.CancelFunc
	ctx       context.Context
	closeOnce sync.Once
}

func NewWebRTCManager(cfg Config) *WebRTCManager {
	se := webrtc.SettingEngine{}
	se.SetSCTPMaxReceiveBufferSize(4 * 1024 * 1024)
	se.SetIncludeLoopbackCandidate(true)

	if len(cfg.NAT1To1IPs) > 0 {
		se.SetNAT1To1IPs(cfg.NAT1To1IPs, webrtc.ICECandidateTypeHost)
	}

	if cfg.ICEUDPMux != nil {
		se.SetICEUDPMux(cfg.ICEUDPMux)
	}
	tcpMux, tcpNetworks := listenICETCP(cfg.ICETCPAddr, cfg.NAT1To1IPs)
	if tcpMux != nil {
		se.SetICETCPMux(tcpMux)
	}
	se.SetNetworkTypes(append([]webrtc.NetworkType{webrtc.NetworkTypeUDP4, webrtc.NetworkTypeUDP6}, tcpNetworks...))

	api := webrtc.NewAPI(webrtc.WithSettingEngine(se))

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext
	transport.MaxIdleConns = 64
	transport.MaxIdleConnsPerHost = 16
	transport.MaxConnsPerHost = 16
	transport.IdleConnTimeout = 90 * time.Second
	transport.ResponseHeaderTimeout = 30 * time.Second

	return &WebRTCManager{
		cfg:    cfg,
		api:    api,
		tcpMux: tcpMux,
		httpClient: &http.Client{
			Transport: transport,
		},
		peers: make(map[string]*peerSession),
	}
}

func (m *WebRTCManager) ActivePeerCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.peers)
}

// Reserve capacity before allocating a PeerConnection, without holding the
// manager lock through certificate generation or ICE gathering.
func (m *WebRTCManager) reservePeer() (*peerSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.peers == nil {
		return nil, net.ErrClosed
	}
	if len(m.peers) >= m.cfg.MaxPeers {
		return nil, errMaxPeers
	}
	id := randomID()
	for m.peers[id] != nil {
		id = randomID()
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &peerSession{id: id, ctx: ctx, cancel: cancel}
	m.peers[id] = s
	m.offers.Add(1)
	return s, nil
}

func (m *WebRTCManager) closePeer(s *peerSession) {
	s.closeOnce.Do(func() {
		s.cancel()
		if s.pc != nil {
			_ = s.pc.Close()
		}
		m.mu.Lock()
		delete(m.peers, s.id)
		m.mu.Unlock()
		log.Printf("[webrtc:%s] peer closed (active=%d)", s.id, m.ActivePeerCount())
	})
}

func (m *WebRTCManager) HandleOffer(ctx context.Context, offerSDP string) (*webrtc.SessionDescription, string, error) {
	session, err := m.reservePeer()
	if err != nil {
		return nil, "", err
	}
	defer m.offers.Done()
	accepted := false
	defer func() {
		if !accepted {
			m.closePeer(session)
		}
	}()
	sessionID := session.id

	var iceServers []webrtc.ICEServer
	if len(m.cfg.STUNServers) > 0 {
		iceServers = append(iceServers, webrtc.ICEServer{
			URLs: m.cfg.STUNServers,
		})
	}

	pc, err := m.api.NewPeerConnection(webrtc.Configuration{
		ICEServers: iceServers,
	})
	if err != nil {
		return nil, "", fmt.Errorf("new peer connection: %w", err)
	}

	session.pc = pc
	pc.SCTP().Transport().ICETransport().OnSelectedCandidatePairChange(func(pair *webrtc.ICECandidatePair) {
		log.Printf("[webrtc:%s] selected ICE pair: local=%s remote=%s", sessionID, candidateSummary(pair.Local), candidateSummary(pair.Remote))
	})

	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		log.Printf("[webrtc:%s] connection state -> %s", sessionID, state.String())
		switch state {
		case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
			m.closePeer(session)
		case webrtc.PeerConnectionStateDisconnected:
			go func() {
				select {
				case <-time.After(15 * time.Second):
					if pc.ConnectionState() == webrtc.PeerConnectionStateDisconnected {
						log.Printf("[webrtc:%s] still disconnected after grace period, closing", sessionID)
						m.closePeer(session)
					}
				case <-session.ctx.Done():
				}
			}()
		}
	})

	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		label := dc.Label()
		switch {
		case label == "control":
			m.handleControlChannel(session, dc)
		case strings.HasPrefix(label, "http:"):
			m.handleHTTPChannel(session, dc)
		case strings.HasPrefix(label, "ws:"):
			m.handleWSChannel(session, dc)
		default:
			log.Printf("[webrtc:%s] ignoring unknown datachannel %q", sessionID, label)
		}
	})

	offer := webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer,
		SDP:  offerSDP,
	}
	if err := pc.SetRemoteDescription(offer); err != nil {
		return nil, "", fmt.Errorf("set remote description: %w", err)
	}

	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		return nil, "", fmt.Errorf("create answer: %w", err)
	}

	gatherComplete := webrtc.GatheringCompletePromise(pc)

	if err := pc.SetLocalDescription(answer); err != nil {
		return nil, "", fmt.Errorf("set local description: %w", err)
	}

	select {
	case <-gatherComplete:
	case <-time.After(5 * time.Second):
		log.Printf("[webrtc:%s] ICE gathering timed out after 5s, returning available candidates", sessionID)
	case <-ctx.Done():
	case <-session.ctx.Done():
	}

	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if session.ctx.Err() != nil {
		return nil, "", net.ErrClosed
	}
	localDesc := pc.LocalDescription()
	if localDesc == nil {
		return nil, "", fmt.Errorf("local description is nil")
	}

	accepted = true
	log.Printf("[webrtc:%s] offer accepted (active=%d)", sessionID, m.ActivePeerCount())
	return localDesc, sessionID, nil
}

func (m *WebRTCManager) handleControlChannel(session *peerSession, dc *webrtc.DataChannel) {
	dc.OnOpen(func() {
		log.Printf("[webrtc:%s] control channel open", session.id)
	})

	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		if !msg.IsString {
			return
		}
		var payload map[string]any
		if err := json.Unmarshal(msg.Data, &payload); err != nil {
			return
		}
		if payload["type"] == "ping" {
			resp, _ := json.Marshal(map[string]any{
				"type": "pong",
				"ts":   payload["ts"],
			})
			_ = dc.SendText(string(resp))
		}
	})
}

func (m *WebRTCManager) CloseAll() {
	m.mu.Lock()
	sessions := m.peers
	m.peers = nil
	m.mu.Unlock()
	if sessions == nil {
		return
	}

	for _, s := range sessions {
		s.cancel()
	}
	// No new reservations are possible. Wait for pending offers to finish
	// assigning or closing their connections before releasing the muxes.
	m.offers.Wait()
	for _, s := range sessions {
		m.closePeer(s)
	}

	if m.tcpMux != nil {
		_ = m.tcpMux.Close()
	}
	if m.cfg.ICEUDPMux != nil {
		_ = m.cfg.ICEUDPMux.Close()
	}
}

func randomID() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
