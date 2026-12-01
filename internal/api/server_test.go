package api

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestProbeStatuses(t *testing.T) {
	var ready atomic.Bool
	router := routes(&ready, slog.Default(), "http", nil)
	check := func(path string, status int, body string) {
		t.Helper()
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != status || response.Body.String() != body {
			t.Fatalf("%s returned %d %s, want %d %s", path, response.Code, response.Body.String(), status, body)
		}
	}

	check("/healthz", http.StatusOK, `{"status":"alive"}`)
	check("/readyz", http.StatusServiceUnavailable, `{"scope":"http","status":"not_ready"}`)
	ready.Store(true)
	check("/readyz", http.StatusOK, `{"scope":"http","status":"ready"}`)
}
