package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
)

type dcWSInitMsg struct {
	Path string `json:"path"`
}

type dcWSStatusMsg struct {
	Open  bool   `json:"open,omitempty"`
	Error string `json:"error,omitempty"`
}

func (m *WebRTCManager) handleWSChannel(session *peerSession, dc *webrtc.DataChannel) {
	wsCtx, cancelWS := context.WithCancel(session.ctx)
	lowWaterCh := watchBuffer(dc)

	var (
		mu      sync.Mutex
		started bool
		conn    *websocket.Conn
		writeMu sync.Mutex
	)

	closeAll := func() {
		cancelWS()
		mu.Lock()
		c := conn
		conn = nil
		mu.Unlock()
		if c != nil {
			_ = c.Close()
		}
	}

	dc.OnClose(closeAll)

	dc.OnError(func(err error) {
		if err != nil && !strings.Contains(err.Error(), "User Initiated Abort") && !strings.Contains(err.Error(), "Closed") {
			log.Printf("[webrtc:%s:%s] ws datachannel error: %v", session.id, dc.Label(), err)
		}
		closeAll()
	})

	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		mu.Lock()
		if !started {
			if !msg.IsString {
				mu.Unlock()
				sendWSStatus(dc, dcWSStatusMsg{Error: "expected JSON init message"})
				_ = dc.Close()
				return
			}
			var initMsg dcWSInitMsg
			if err := json.Unmarshal(msg.Data, &initMsg); err != nil {
				mu.Unlock()
				sendWSStatus(dc, dcWSStatusMsg{Error: "invalid init JSON: " + err.Error()})
				_ = dc.Close()
				return
			}
			started = true
			mu.Unlock()

			go func() {
				defer dc.Close()
				defer closeAll()

				c, err := m.dialUpstreamWS(wsCtx, initMsg.Path)
				if err != nil {
					log.Printf("[webrtc:%s:%s] upstream ws dial failed: %T", session.id, dc.Label(), err)
					sendWSStatus(dc, dcWSStatusMsg{Error: "upstream WebSocket connection failed"})
					return
				}

				// Each WebSocket message maps to exactly one SCTP message.
				if limit := dc.Transport().GetCapabilities().MaxMessageSize; limit > 0 {
					c.SetReadLimit(int64(limit))
				}
				mu.Lock()
				if wsCtx.Err() != nil {
					mu.Unlock()
					_ = c.Close()
					return
				}
				conn = c
				mu.Unlock()

				if err := sendWSStatus(dc, dcWSStatusMsg{Open: true}); err != nil {
					return
				}
				log.Printf("[webrtc:%s:%s] upstream ws connected", session.id, dc.Label())

				for {
					msgType, data, err := c.ReadMessage()
					if err != nil || waitForBuffer(wsCtx, dc, lowWaterCh) != nil {
						return
					}
					if msgType == websocket.TextMessage {
						err = dc.SendText(string(data))
					} else if msgType == websocket.BinaryMessage {
						err = dc.Send(data)
					}
					if err != nil {
						return
					}
				}
			}()
			return
		}

		c := conn
		mu.Unlock()

		if c == nil {
			return
		}

		writeMu.Lock()
		defer writeMu.Unlock()
		messageType := websocket.BinaryMessage
		if msg.IsString {
			messageType = websocket.TextMessage
		}
		_ = c.SetWriteDeadline(time.Now().Add(30 * time.Second))
		if err := c.WriteMessage(messageType, msg.Data); err != nil {
			closeAll()
			_ = dc.Close()
		}
	})
}

func (m *WebRTCManager) dialUpstreamWS(ctx context.Context, path string) (*websocket.Conn, error) {
	if !isSafeRelativePath(path) {
		return nil, errors.New("invalid ws path")
	}

	target := *m.cfg.UpstreamURL
	if strings.EqualFold(target.Scheme, "https") {
		target.Scheme = "wss"
	} else {
		target.Scheme = "ws"
	}

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, target.String()+path, nil)
	return conn, err
}

func sendWSStatus(dc *webrtc.DataChannel, status dcWSStatusMsg) error {
	encoded, _ := json.Marshal(status)
	return dc.SendText(string(encoded))
}
