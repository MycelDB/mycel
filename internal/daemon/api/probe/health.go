// Package probe serves the local, unauthenticated health endpoints. Keep
// topology and raw diagnostic errors on the authenticated admin API.
package probe

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/myceldb/mycel/internal/clustering/readiness"
)

type result struct {
	Status string `json:"status"`
	Ready  *bool  `json:"ready,omitempty"`
	Reason string `json:"reason,omitempty"`
}

func NewServer(snapshot func() readiness.Snapshot, metrics ...http.Handler) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) {
		respond(w, http.StatusOK, result{Status: "live"})
	})
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, _ *http.Request) {
		s := snapshot()
		code := http.StatusServiceUnavailable
		if s.Ready {
			code = http.StatusOK
		}
		respond(w, code, result{Status: s.Status, Ready: &s.Ready, Reason: s.Reason})
	})
	if len(metrics) > 0 && metrics[0] != nil {
		mux.Handle("GET /metrics", metrics[0])
	}
	return &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second, MaxHeaderBytes: 8 << 10}
}

func respond(w http.ResponseWriter, code int, r result) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(r)
}
