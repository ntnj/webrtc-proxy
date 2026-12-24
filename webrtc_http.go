package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
)

const (
	httpChunkSize       = 32 * 1024
	maxResponseWindow   = 1024 * 1024
	dcHighWaterMark     = 1024 * 1024
	dcLowWaterThreshold = 256 * 1024
)

type dcHTTPRequestMeta struct {
	Method         string      `json:"method"`
	Path           string      `json:"path"`
	Headers        [][2]string `json:"headers"`
	HasBody        bool        `json:"hasBody"`
	ResponseWindow int         `json:"responseWindow"`
}

type dcHTTPControlMsg struct {
	EOF    bool   `json:"eof,omitempty"`
	Error  string `json:"error,omitempty"`
	Credit int    `json:"credit,omitempty"`
}

type dcHTTPResponseMeta struct {
	Status     int         `json:"status"`
	StatusText string      `json:"statusText"`
	Headers    [][2]string `json:"headers"`
}

// Transport buffering alone can't tell whether the remote application is
// consuming the body. Clients return credit as their reader drains.
type responseWindow struct {
	mu               sync.Mutex
	limit, available int
	ready            chan struct{}
}

func (w *responseWindow) grant(n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if n <= 0 || n > w.limit-w.available {
		return
	}
	w.available += n
	select {
	case w.ready <- struct{}{}:
	default:
	}
}

func (w *responseWindow) reserve(ctx context.Context, size int) (int, error) {
	for {
		w.mu.Lock()
		n := min(w.available, size)
		w.available -= n
		w.mu.Unlock()
		if n > 0 {
			return n, nil
		}
		select {
		case <-w.ready:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

var skipRequestHeaders = map[string]bool{
	"host":              true,
	"connection":        true,
	"keep-alive":        true,
	"transfer-encoding": true,
	"upgrade":           true,
	"origin":            true,
	"referer":           true,
	"accept-encoding":   true,
	"content-length":    true,
}

var skipResponseHeaders = map[string]bool{
	"connection":        true,
	"keep-alive":        true,
	"transfer-encoding": true,
	"upgrade":           true,
}

func watchBuffer(dc *webrtc.DataChannel) <-chan struct{} {
	lowWaterCh := make(chan struct{}, 1)
	dc.SetBufferedAmountLowThreshold(dcLowWaterThreshold)
	dc.OnBufferedAmountLow(func() {
		select {
		case lowWaterCh <- struct{}{}:
		default:
		}
	})
	return lowWaterCh
}

func (m *WebRTCManager) handleHTTPChannel(session *peerSession, dc *webrtc.DataChannel) {
	reqCtx, cancelReq := context.WithCancel(session.ctx)
	lowWaterCh := watchBuffer(dc)
	var (
		mu         sync.Mutex
		bodyWriter *io.PipeWriter
		window     *responseWindow
		closed     bool
	)

	dc.OnClose(func() {
		mu.Lock()
		closed = true
		bw := bodyWriter
		bodyWriter = nil
		mu.Unlock()
		if bw != nil {
			_ = bw.CloseWithError(context.Canceled)
		}
		cancelReq()
	})

	dc.OnError(func(err error) {
		if err != nil && !strings.Contains(err.Error(), "User Initiated Abort") && !strings.Contains(err.Error(), "Closed") {
			log.Printf("[webrtc:%s:%s] datachannel error: %v", session.id, dc.Label(), err)
		}
		cancelReq()
	})

	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		mu.Lock()
		if closed {
			mu.Unlock()
			return
		}

		if window == nil {
			if !msg.IsString {
				mu.Unlock()
				sendDCError(dc, "expected JSON request metadata as first message")
				return
			}
			var meta dcHTTPRequestMeta
			if err := json.Unmarshal(msg.Data, &meta); err != nil {
				mu.Unlock()
				sendDCError(dc, "invalid request metadata JSON: "+err.Error())
				return
			}

			if meta.ResponseWindow < 1 || meta.ResponseWindow > maxResponseWindow {
				closed = true
				mu.Unlock()
				sendDCError(dc, "responseWindow must be between 1 byte and 1 MiB")
				return
			}
			window = &responseWindow{limit: meta.ResponseWindow, available: meta.ResponseWindow, ready: make(chan struct{}, 1)}
			var bodyReader io.ReadCloser
			if meta.HasBody {
				pr, pw := io.Pipe()
				bodyReader = pr
				bodyWriter = pw
			}
			mu.Unlock()

			go m.executeHTTPRequest(reqCtx, session, dc, meta, bodyReader, lowWaterCh, window)
			return
		}

		bw := bodyWriter
		mu.Unlock()

		if msg.IsString {
			var ctrl dcHTTPControlMsg
			if err := json.Unmarshal(msg.Data, &ctrl); err != nil {
				return
			}
			if ctrl.Credit > 0 {
				window.grant(ctrl.Credit)
			}
			if ctrl.EOF && bw != nil {
				mu.Lock()
				bodyWriter = nil
				mu.Unlock()
				_ = bw.Close()
			}
			return
		}

		if bw == nil {
			return
		}
		if _, err := bw.Write(msg.Data); err != nil {
			mu.Lock()
			bodyWriter = nil
			mu.Unlock()
			_ = bw.CloseWithError(err)
		}
	})
}

func (m *WebRTCManager) executeHTTPRequest(
	ctx context.Context,
	session *peerSession,
	dc *webrtc.DataChannel,
	meta dcHTTPRequestMeta,
	bodyReader io.ReadCloser,
	lowWaterCh <-chan struct{},
	window *responseWindow,
) {
	if bodyReader != nil {
		defer bodyReader.Close()
	}
	if !isSafeRelativePath(meta.Path) {
		sendDCError(dc, "invalid request path")
		return
	}

	method := meta.Method
	if method == "" {
		method = http.MethodGet
	}

	targetURL := m.cfg.UpstreamURL.String() + meta.Path
	req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
	if err != nil {
		sendDCError(dc, "invalid upstream request")
		return
	}

	for _, kv := range meta.Headers {
		k := strings.TrimSpace(kv[0])
		if k == "" {
			continue
		}
		lk := strings.ToLower(k)
		if skipRequestHeaders[lk] || strings.HasPrefix(lk, "sec-fetch-") {
			continue
		}
		req.Header.Add(k, kv[1])
	}

	var resp *http.Response
	canRetry := (method == http.MethodGet || method == http.MethodHead) && bodyReader == nil
	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 {
			select {
			case <-time.After(200 * time.Millisecond):
			case <-ctx.Done():
				return
			}
		}

		resp, err = m.httpClient.Do(req.Clone(ctx))
		if err == nil {
			break
		}
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return
		}
		if !canRetry || attempt == 1 {
			// net/url errors contain the full URL, including any query credentials.
			log.Printf("[webrtc:%s:%s] upstream %s %s failed: %T", session.id, dc.Label(), method, req.URL.EscapedPath(), err)
			sendDCError(dc, "upstream request failed")
			return
		}
	}
	defer resp.Body.Close()

	respHeaders := make([][2]string, 0, len(resp.Header))
	for k, vals := range resp.Header {
		if skipResponseHeaders[strings.ToLower(k)] {
			continue
		}
		for _, v := range vals {
			respHeaders = append(respHeaders, [2]string{k, v})
		}
	}

	respMeta := dcHTTPResponseMeta{
		Status:     resp.StatusCode,
		StatusText: http.StatusText(resp.StatusCode),
		Headers:    respHeaders,
	}
	metaBytes, err := json.Marshal(respMeta)
	if err != nil {
		sendDCError(dc, "marshal response headers failed")
		return
	}

	if err := waitForBuffer(ctx, dc, lowWaterCh); err != nil {
		return
	}
	if err := dc.SendText(string(metaBytes)); err != nil {
		_ = dc.Close()
		return
	}

	chunkSize := httpChunkSize
	if maxSize := dc.Transport().GetCapabilities().MaxMessageSize; maxSize > 0 {
		chunkSize = int(min(maxSize, httpChunkSize))
	}
	buf := make([]byte, chunkSize)
	for {
		n, readErr := resp.Body.Read(buf)
		for sent := 0; sent < n; {
			size, err := window.reserve(ctx, n-sent)
			if err != nil {
				return
			}
			if err := waitForBuffer(ctx, dc, lowWaterCh); err != nil {
				return
			}
			// Pion copies the payload during SCTP packetization before Send returns.
			if err := dc.Send(buf[sent : sent+size]); err != nil {
				_ = dc.Close()
				return
			}
			sent += size
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			if errors.Is(readErr, context.Canceled) || ctx.Err() != nil {
				return
			}
			sendDCError(dc, "upstream response interrupted")
			return
		}
	}

	if err := waitForBuffer(ctx, dc, lowWaterCh); err != nil {
		return
	}
	eofBytes, _ := json.Marshal(dcHTTPControlMsg{EOF: true})
	if err := dc.SendText(string(eofBytes)); err != nil {
		_ = dc.Close()
	}
}

func waitForBuffer(ctx context.Context, dc *webrtc.DataChannel, lowWaterCh <-chan struct{}) error {
	for dc.BufferedAmount() > dcHighWaterMark {
		select {
		case <-lowWaterCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}

func sendDCError(dc *webrtc.DataChannel, msg string) {
	encoded, _ := json.Marshal(dcHTTPControlMsg{Error: msg})
	if err := dc.SendText(string(encoded)); err != nil {
		_ = dc.Close()
	}
}

func isSafeRelativePath(path string) bool {
	if !strings.HasPrefix(path, "/") {
		return false
	}
	if strings.HasPrefix(path, "//") {
		return false
	}
	return true
}
