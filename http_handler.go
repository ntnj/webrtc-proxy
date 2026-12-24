package main

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"strings"
)

type ProxyHandler struct {
	cfg          Config
	manager      *WebRTCManager
	reverseProxy *httputil.ReverseProxy
}

func NewProxyHandler(cfg Config, manager *WebRTCManager) *ProxyHandler {
	rp := httputil.NewSingleHostReverseProxy(cfg.UpstreamURL)
	origDirector := rp.Director
	rp.Director = func(req *http.Request) {
		origDirector(req)
		req.Host = cfg.UpstreamURL.Host
	}

	return &ProxyHandler{
		cfg:          cfg,
		manager:      manager,
		reverseProxy: rp,
	}
}

func (h *ProxyHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	setCORSHeaders(w, r)

	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	lowerPath := strings.ToLower(strings.TrimRight(r.URL.Path, "/"))

	switch {
	case strings.HasSuffix(lowerPath, "/webrtc/info") && r.Method == http.MethodGet:
		h.handleWebRTCInfo(w, r)
		return

	case strings.HasSuffix(lowerPath, "/webrtc/offer") && r.Method == http.MethodPost:
		h.handleWebRTCOffer(w, r)
		return
	}

	if h.cfg.AllowHTTPProxy {
		h.reverseProxy.ServeHTTP(w, r)
		return
	}

	log.Printf("[http-reject] %s %s (direct HTTP disabled; use WebRTC)", r.Method, r.URL.EscapedPath())
	writeJSON(w, http.StatusForbidden, map[string]any{
		"error": "Direct HTTP endpoint disabled on proxy; connect via WebRTC (/webrtc/offer)",
		"path":  r.URL.Path,
	})
}

func (h *ProxyHandler) handleWebRTCInfo(w http.ResponseWriter, r *http.Request) {
	iceServers := []map[string]any{}
	if len(h.cfg.STUNServers) > 0 {
		iceServers = append(iceServers, map[string]any{
			"urls": h.cfg.STUNServers,
		})
	}

	log.Printf("[webrtc-info] %s", r.URL.EscapedPath())
	writeJSON(w, http.StatusOK, map[string]any{
		"iceServers": iceServers,
	})
}

func (h *ProxyHandler) handleWebRTCOffer(w http.ResponseWriter, r *http.Request) {
	var offerReq struct {
		SDP  string `json:"sdp"`
		Type string `json:"type"`
	}

	if err := json.NewDecoder(io.LimitReader(r.Body, 1*1024*1024)).Decode(&offerReq); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid offer JSON: " + err.Error()})
		return
	}

	if offerReq.SDP == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing sdp"})
		return
	}
	if offerReq.Type != "offer" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expected an SDP offer"})
		return
	}

	answer, sessionID, err := h.manager.HandleOffer(r.Context(), offerReq.SDP)
	if errors.Is(err, errMaxPeers) {
		w.Header().Set("Retry-After", "2")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "peer limit reached"})
		return
	}
	if err != nil {
		log.Printf("[webrtc] offer failed: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"sdp":       answer.SDP,
		"type":      answer.Type.String(),
		"sessionId": sessionID,
	})
}

func setCORSHeaders(w http.ResponseWriter, r *http.Request) {
	origin := r.Header.Get("Origin")
	if origin != "" {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Credentials", "true")
		w.Header().Add("Vary", "Origin")
	} else {
		w.Header().Set("Access-Control-Allow-Origin", "*")
	}

	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS")

	reqHeaders := r.Header.Get("Access-Control-Request-Headers")
	if reqHeaders != "" {
		w.Header().Set("Access-Control-Allow-Headers", reqHeaders)
	} else {
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Range, Accept")
	}

	w.Header().Set("Access-Control-Expose-Headers", "Content-Length, Content-Range, Accept-Ranges, Content-Type, ETag, Content-Disposition")
	w.Header().Set("Access-Control-Max-Age", "86400")
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	encoded, err := json.Marshal(value)
	if err != nil {
		http.Error(w, "json encode error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(encoded)
}
