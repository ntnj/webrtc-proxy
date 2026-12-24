package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
)

func setupTestProxy(t *testing.T, allowHTTP bool) (*httptest.Server, *WebRTCManager) {
	t.Helper()

	upgrader := websocket.Upgrader{
		CheckOrigin: func(*http.Request) bool { return true },
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/info":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"test-id","name":"Test Upstream","version":"1.0.0"}`))
		case "/files/sample.bin":
			data := bytes.Repeat([]byte("0123456789ABCDEF"), 4096) // 64 KB
			http.ServeContent(w, r, "sample.bin", time.Unix(0, 0), bytes.NewReader(data))
		case "/api/echo":
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		case "/ws":
			c, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			for {
				mt, msg, err := c.ReadMessage()
				if err != nil {
					return
				}
				_ = c.WriteMessage(mt, append([]byte("echo:"), msg...))
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}

	cfg := Config{
		ICETCPAddr:     "127.0.0.1:0",
		UpstreamURL:    upstreamURL,
		STUNServers:    nil, // localhost host candidates only for fast deterministic tests
		AllowHTTPProxy: allowHTTP,
		MaxPeers:       8,
	}

	manager := NewWebRTCManager(cfg)
	t.Cleanup(manager.CloseAll)

	proxySrv := httptest.NewServer(NewProxyHandler(cfg, manager))
	t.Cleanup(proxySrv.Close)

	return proxySrv, manager
}

func TestWebRTCInfoAndStrictHTTPRejection(t *testing.T) {
	proxySrv, _ := setupTestProxy(t, false)

	resp, err := http.Post(proxySrv.URL+"/webrtc/offer", "application/json", strings.NewReader(`{"sdp":"test"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("offer without type: expected 400, got %d", resp.StatusCode)
	}

	for _, infoPath := range []string{"/webrtc/info", "/subpath/webrtc/info"} {
		resp, err := http.Get(proxySrv.URL + infoPath)
		if err != nil {
			t.Fatalf("GET %s failed: %v", infoPath, err)
		}

		var info map[string]any
		err = json.NewDecoder(resp.Body).Decode(&info)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("decode %s failed: %v", infoPath, err)
		}

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 for %s, got %d", infoPath, resp.StatusCode)
		}
		if _, ok := info["iceServers"].([]any); !ok {
			t.Fatalf("expected iceServers array for %s, got %#v", infoPath, info["iceServers"])
		}
	}

	// All upstream endpoints must be rejected over direct HTTP in strict mode
	for _, blockedPath := range []string{"/api/info", "/files/sample.bin"} {
		rejResp, err := http.Get(proxySrv.URL + blockedPath)
		if err != nil {
			t.Fatalf("GET %s failed: %v", blockedPath, err)
		}
		rejResp.Body.Close()

		if rejResp.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 403 for %s over HTTP, got %d", blockedPath, rejResp.StatusCode)
		}
	}
}

func TestTCPOnlyDataChannel(t *testing.T) {
	_, manager := setupTestProxy(t, false)
	var se webrtc.SettingEngine
	se.SetIncludeLoopbackCandidate(true)
	se.SetIPFilter(net.IP.IsLoopback)
	se.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeTCP4})
	pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(se)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()

	ctrl, err := pc.CreateDataChannel("control", nil)
	if err != nil {
		t.Fatal(err)
	}
	replies := make(chan string, 1)
	ctrl.OnOpen(func() { _ = ctrl.SendText(`{"type":"ping"}`) })
	ctrl.OnMessage(func(msg webrtc.DataChannelMessage) { replies <- string(msg.Data) })
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	answer, _, err := manager.HandleOffer(t.Context(), offer.SDP)
	if err != nil {
		t.Fatal(err)
	}
	if err := pc.SetRemoteDescription(*answer); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-replies:
		if !strings.Contains(msg, `"type":"pong"`) {
			t.Fatalf("unexpected response: %s", msg)
		}
		pair, err := pc.SCTP().Transport().ICETransport().GetSelectedCandidatePair()
		if err != nil || pair == nil || pair.Remote.Protocol != webrtc.ICEProtocolTCP {
			t.Fatalf("expected TCP pair: %v, %v", pair, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for TCP control reply")
	}
}

func TestWebRTCHTTPAndWSTunneling(t *testing.T) {
	proxySrv, _ := setupTestProxy(t, false)

	clientPC, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatalf("new client pc: %v", err)
	}
	defer clientPC.Close()

	ctrlDC, err := clientPC.CreateDataChannel("control", nil)
	if err != nil {
		t.Fatalf("create control dc: %v", err)
	}
	ctrlOpen := make(chan struct{})
	ctrlDC.OnOpen(func() { close(ctrlOpen) })

	offer, err := clientPC.CreateOffer(nil)
	if err != nil {
		t.Fatalf("create offer: %v", err)
	}
	gatherDone := webrtc.GatheringCompletePromise(clientPC)
	if err := clientPC.SetLocalDescription(offer); err != nil {
		t.Fatalf("set local desc: %v", err)
	}
	<-gatherDone

	offerJSON, _ := json.Marshal(map[string]string{
		"sdp":  clientPC.LocalDescription().SDP,
		"type": "offer",
	})
	resp, err := http.Post(proxySrv.URL+"/webrtc/offer", "application/json", bytes.NewReader(offerJSON))
	if err != nil {
		t.Fatalf("POST offer: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200 on offer, got %d: %s", resp.StatusCode, string(body))
	}

	var answerResp struct {
		SDP  string `json:"sdp"`
		Type string `json:"type"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&answerResp); err != nil {
		t.Fatalf("decode answer: %v", err)
	}
	if !strings.Contains(answerResp.SDP, "127.0.0.1") || !strings.Contains(strings.ToLower(answerResp.SDP), "tcptype passive") {
		t.Fatalf("expected loopback ICE-TCP passive candidate in SDP answer, got:\n%s", answerResp.SDP)
	}

	if err := clientPC.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeAnswer,
		SDP:  answerResp.SDP,
	}); err != nil {
		t.Fatalf("set remote desc: %v", err)
	}

	select {
	case <-ctrlOpen:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for control channel open")
	}

	// 1. Test HTTP GET JSON over DataChannel
	t.Run("HTTP GET over WebRTC", func(t *testing.T) {
		dc, err := clientPC.CreateDataChannel("http:0", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer dc.Close()

		done := make(chan struct{})
		var respMeta dcHTTPResponseMeta
		var gotBody bytes.Buffer
		var gotHeader bool

		dc.OnOpen(func() {
			reqBytes, _ := json.Marshal(dcHTTPRequestMeta{
				Method:         http.MethodGet,
				Path:           "/api/info",
				ResponseWindow: maxResponseWindow,
			})
			_ = dc.SendText(string(reqBytes))
		})

		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			if msg.IsString {
				if !gotHeader {
					_ = json.Unmarshal(msg.Data, &respMeta)
					gotHeader = true
					return
				}
				var ctrl dcHTTPControlMsg
				_ = json.Unmarshal(msg.Data, &ctrl)
				if ctrl.EOF {
					close(done)
				}
				return
			}
			gotBody.Write(msg.Data)
		})

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for /api/info over WebRTC")
		}

		if respMeta.Status != http.StatusOK {
			t.Fatalf("expected 200, got %d", respMeta.Status)
		}
		if !strings.Contains(gotBody.String(), "Test Upstream") {
			t.Fatalf("unexpected body: %s", gotBody.String())
		}
	})

	// 2. Test HTTP Range request (206 Partial Content) over DataChannel
	t.Run("HTTP Range Stream", func(t *testing.T) {
		dc, err := clientPC.CreateDataChannel("http:1", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer dc.Close()

		done := make(chan struct{})
		var respMeta dcHTTPResponseMeta
		var gotBody bytes.Buffer
		var gotHeader bool

		dc.OnOpen(func() {
			reqBytes, _ := json.Marshal(dcHTTPRequestMeta{
				Method:         http.MethodGet,
				Path:           "/files/sample.bin",
				Headers:        [][2]string{{"Range", "bytes=0-1023"}},
				ResponseWindow: 1024,
			})
			_ = dc.SendText(string(reqBytes))
		})

		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			if msg.IsString {
				if !gotHeader {
					if err := json.Unmarshal(msg.Data, &respMeta); err != nil {
						t.Errorf("unmarshal meta: %v", err)
					}
					gotHeader = true
					return
				}
				var ctrl dcHTTPControlMsg
				_ = json.Unmarshal(msg.Data, &ctrl)
				if ctrl.EOF || ctrl.Error != "" {
					if ctrl.Error != "" {
						t.Errorf("unexpected error: %s", ctrl.Error)
					}
					close(done)
				}
				return
			}
			gotBody.Write(msg.Data)
		})

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for http response")
		}

		if respMeta.Status != http.StatusPartialContent {
			t.Fatalf("expected 206, got %d", respMeta.Status)
		}
		if gotBody.Len() != 1024 {
			t.Fatalf("expected 1024 bytes, got %d", gotBody.Len())
		}
	})

	// 3. Test HTTP POST with body over DataChannel
	t.Run("HTTP POST Body", func(t *testing.T) {
		dc, err := clientPC.CreateDataChannel("http:2", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer dc.Close()

		done := make(chan struct{})
		var gotBody bytes.Buffer
		var gotHeader bool
		payload := []byte(`{"message":"hello"}`)

		dc.OnOpen(func() {
			reqBytes, _ := json.Marshal(dcHTTPRequestMeta{
				Method:         http.MethodPost,
				Path:           "/api/echo",
				Headers:        [][2]string{{"Content-Type", "application/json"}},
				HasBody:        true,
				ResponseWindow: maxResponseWindow,
			})
			_ = dc.SendText(string(reqBytes))
			_ = dc.Send(payload)
			eofBytes, _ := json.Marshal(dcHTTPControlMsg{EOF: true})
			_ = dc.SendText(string(eofBytes))
		})

		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			if msg.IsString {
				if !gotHeader {
					gotHeader = true
					return
				}
				var ctrl dcHTTPControlMsg
				_ = json.Unmarshal(msg.Data, &ctrl)
				if ctrl.EOF {
					close(done)
				}
				return
			}
			gotBody.Write(msg.Data)
		})

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for POST response")
		}

		if !bytes.Equal(gotBody.Bytes(), payload) {
			t.Fatalf("expected %q, got %q", string(payload), gotBody.String())
		}
	})

	for name, request := range map[string]string{
		"missing":   `{"method":"GET","path":"/api/info"}`,
		"zero":      `{"method":"GET","path":"/api/info","responseWindow":0}`,
		"oversized": `{"method":"GET","path":"/api/info","responseWindow":1048577}`,
	} {
		t.Run("reject "+name+" response window", func(t *testing.T) {
			dc, err := clientPC.CreateDataChannel("http:"+name, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer dc.Close()
			reply := make(chan string, 1)
			dc.OnMessage(func(msg webrtc.DataChannelMessage) { reply <- string(msg.Data) })
			dc.OnOpen(func() { _ = dc.SendText(request) })
			select {
			case raw := <-reply:
				var ctrl dcHTTPControlMsg
				if err := json.Unmarshal([]byte(raw), &ctrl); err != nil || !strings.Contains(ctrl.Error, "responseWindow") {
					t.Fatalf("expected responseWindow error, got %s", raw)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("expected an explicit window error")
			}
		})
	}

	t.Run("HTTP response window", func(t *testing.T) {
		dc, err := clientPC.CreateDataChannel("http:window", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer dc.Close()

		const window = 4096
		messages := make(chan webrtc.DataChannelMessage, 32)
		dc.OnMessage(func(msg webrtc.DataChannelMessage) { messages <- msg })
		dc.OnOpen(func() {
			req, _ := json.Marshal(dcHTTPRequestMeta{Method: "GET", Path: "/files/sample.bin", ResponseWindow: window})
			_ = dc.SendText(string(req))
		})
		next := func() webrtc.DataChannelMessage {
			t.Helper()
			select {
			case msg := <-messages:
				return msg
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for response")
				return webrtc.DataChannelMessage{}
			}
		}
		var meta dcHTTPResponseMeta
		if err := json.Unmarshal(next().Data, &meta); err != nil || meta.Status != http.StatusOK {
			t.Fatalf("unexpected response: %+v (%v)", meta, err)
		}
		var body bytes.Buffer
		remaining := window
		for {
			msg := next()
			if msg.IsString {
				var ctrl dcHTTPControlMsg
				if err := json.Unmarshal(msg.Data, &ctrl); err != nil || !ctrl.EOF {
					t.Fatalf("expected EOF, got %s", msg.Data)
				}
				break
			}
			remaining -= len(msg.Data)
			if remaining < 0 {
				t.Fatal("proxy exceeded available credit")
			}
			body.Write(msg.Data)
			if remaining == 0 {
				if body.Len() == window {
					select {
					case <-messages:
						t.Fatal("proxy sent more data before the reader returned credit")
					case <-time.After(50 * time.Millisecond):
					}
				}
				credit, _ := json.Marshal(dcHTTPControlMsg{Credit: window})
				if err := dc.SendText(string(credit)); err != nil {
					t.Fatal(err)
				}
				remaining = window
			}
		}
		if !bytes.Equal(body.Bytes(), bytes.Repeat([]byte("0123456789ABCDEF"), 4096)) {
			t.Fatalf("unexpected response body (%d bytes)", body.Len())
		}
	})

	// 4. Test WebSocket tunneling over DataChannel
	t.Run("WebSocket Tunnel", func(t *testing.T) {
		dc, err := clientPC.CreateDataChannel("ws:1", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer dc.Close()

		gotEcho := make(chan string, 1)
		opened := false

		dc.OnOpen(func() {
			initBytes, _ := json.Marshal(dcWSInitMsg{Path: "/ws?token=test"})
			_ = dc.SendText(string(initBytes))
		})

		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			if !opened {
				var st dcWSStatusMsg
				if err := json.Unmarshal(msg.Data, &st); err == nil && st.Open {
					opened = true
					_ = dc.SendText("ping")
				}
				return
			}
			gotEcho <- string(msg.Data)
		})

		select {
		case reply := <-gotEcho:
			if !strings.EqualFold(reply, "echo:ping") {
				t.Fatalf("expected echo:ping, got %q", reply)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for ws echo")
		}
		if err := dc.Send([]byte{0, 1, 255}); err != nil {
			t.Fatal(err)
		}
		select {
		case reply := <-gotEcho:
			if reply != "echo:\x00\x01\xff" {
				t.Fatalf("unexpected binary reply: %q", reply)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for binary echo")
		}
	})
}
