package probe

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/myceldb/mycel/internal/clustering/readiness"
)

func TestMetricsEndpointUsesProvidedBoundedHandler(t *testing.T) {
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte("mycel_daemon_readiness 1\n"))
	})
	handler := NewServer(func() readiness.Snapshot { return readiness.Snapshot{} }, metrics).Handler
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK || response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("metrics response: code=%d headers=%v", response.Code, response.Header())
	}
	if body := response.Body.String(); body != "mycel_daemon_readiness 1\n" {
		t.Fatalf("metrics body = %q", body)
	}
}

func TestHealthProbeOnlyExposesSummary(t *testing.T) {
	snapshot := readiness.Snapshot{
		Status: readiness.StatusDegraded, Reason: readiness.ReasonNoLeader,
		BlockingGroups: []readiness.Blocker{{GroupID: "private-group", KnownLeader: 42}},
	}
	handler := NewServer(func() readiness.Snapshot { return snapshot }).Handler
	check := func(path string, code int, expected map[string]any) {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != code || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s: code=%d, headers=%v", path, w.Code, w.Header())
		}
		var actual map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &actual); err != nil {
			t.Fatal(err)
		}
		if len(actual) != len(expected) {
			t.Fatalf("%s: unexpected fields: %s", path, w.Body.Bytes())
		}
		for k, want := range expected {
			if actual[k] != want {
				t.Errorf("%s: field %q=%v, want %v", path, k, actual[k], want)
			}
		}
	}
	check("/health/live", http.StatusOK, map[string]any{"status": "live"})
	check("/health/ready", http.StatusServiceUnavailable, map[string]any{"status": "degraded", "ready": false, "reason": readiness.ReasonNoLeader})
	snapshot = readiness.Snapshot{Status: readiness.StatusReady, Ready: true}
	check("/health/ready", http.StatusOK, map[string]any{"status": "ready", "ready": true})
}
