package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPprofHandlersRequireTokenWhenConfigured(t *testing.T) {
	t.Setenv("OBSERVABILITY_PPROF_DISABLED", "")
	t.Setenv("OBSERVABILITY_PPROF_TOKEN", "secret-token")
	handlers := pprofHandlers()
	index := handlers["/debug/pprof/"]
	if index == nil {
		t.Fatal("missing pprof index handler")
	}

	req := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	rec := httptest.NewRecorder()
	index(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d want 401", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	index(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("authenticated status=%d want 200", rec.Code)
	}
}

func TestPprofHandlersCanBeDisabled(t *testing.T) {
	t.Setenv("OBSERVABILITY_PPROF_DISABLED", "1")
	if handlers := pprofHandlers(); handlers != nil {
		t.Fatalf("handlers=%v want nil", handlers)
	}
}
