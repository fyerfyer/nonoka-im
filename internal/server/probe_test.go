package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-kratos/kratos/v2/log"
)

func TestProbeMetricsRequiresTokenWhenConfigured(t *testing.T) {
	t.Setenv("OBSERVABILITY_METRICS_TOKEN", "secret-token")
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("metrics"))
	})
	probe := NewProbeServer("test", "", metrics, nil, log.DefaultLogger)

	for _, tc := range []struct {
		name   string
		method string
		path   string
		header map[string]string
		status int
		body   string
	}{
		{name: "metrics unauthenticated", path: "/metrics", status: http.StatusUnauthorized},
		{name: "metrics bearer", path: "/metrics", header: map[string]string{"Authorization": "Bearer secret-token"}, status: http.StatusOK, body: "metrics"},
		{name: "metrics observability header", path: "/metrics", header: map[string]string{"X-Observability-Token": "secret-token"}, status: http.StatusOK, body: "metrics"},
		{name: "metrics wrong token", path: "/metrics", header: map[string]string{"Authorization": "Bearer nope"}, status: http.StatusUnauthorized},
		{name: "healthz open", path: "/healthz", status: http.StatusOK, body: "ok"},
		{name: "readyz open", path: "/readyz", status: http.StatusOK, body: "ready"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			for key, value := range tc.header {
				req.Header.Set(key, value)
			}
			rec := httptest.NewRecorder()
			probe.handler.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			if tc.body != "" && rec.Body.String() != tc.body {
				t.Fatalf("body = %q, want %q", rec.Body.String(), tc.body)
			}
			if tc.status == http.StatusUnauthorized && rec.Header().Get("WWW-Authenticate") != `Bearer realm="metrics"` {
				t.Fatalf("WWW-Authenticate = %q", rec.Header().Get("WWW-Authenticate"))
			}
		})
	}
}

func TestProbeMetricsOpenWithoutToken(t *testing.T) {
	t.Setenv("OBSERVABILITY_METRICS_TOKEN", "")
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("metrics"))
	})
	probe := NewProbeServer("test", "", metrics, nil, log.DefaultLogger)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	probe.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if rec.Body.String() != "metrics" {
		t.Fatalf("body = %q, want metrics", rec.Body.String())
	}
}
