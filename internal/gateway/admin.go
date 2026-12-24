package gateway

import (
	"encoding/json"
	"net/http"
)

// NewAdmin returns the handler for the admin listener, which is kept apart from
// the public one and bound to localhost by default:
//
//	GET  /healthz    the gateway process is up
//	GET  /metrics    Prometheus text format
//	GET  /backends   every backend's health, breaker, load and latency estimate
//	POST /reload     re-read the configuration file (reload may be nil)
func NewAdmin(g *Gateway, reload func() error) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = g.Registry().WriteTo(w)
	})
	mux.HandleFunc("GET /backends", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"backends": g.Backends()})
	})
	mux.HandleFunc("POST /reload", func(w http.ResponseWriter, _ *http.Request) {
		if reload == nil {
			writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "reload is not available"})
			return
		}
		if err := reload(); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error(), "note": "the previous configuration is still in force"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"reloaded": true, "backends": g.Backends()})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
