package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestIsJSONBodyLimitedPath(t *testing.T) {
	limited := []string{"/v1/message/send", "/api.im.v1.AuthService/Login", "/v1/bot/messages"}
	for _, path := range limited {
		if !isJSONBodyLimitedPath(path) {
			t.Fatalf("%s should be body limited", path)
		}
	}
	exempt := []string{"/v1/files", "/v1/files/abc", "/v1/files/abc/share", "/v1/media/abc", "/ws", "/metrics", "/debug/pprof/profile"}
	for _, path := range exempt {
		if isJSONBodyLimitedPath(path) {
			t.Fatalf("%s should be exempt from the JSON body limit", path)
		}
	}
}

func TestHTTPJSONBodyLimitRejectsDeclaredLargeBody(t *testing.T) {
	var called atomic.Bool
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called.Store(true)
		w.WriteHeader(http.StatusNoContent)
	})
	handler := httpJSONBodyLimit(1024)(next)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader("small"))
	req.ContentLength = 4096
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
	if called.Load() {
		t.Fatal("handler must not run for an oversized declared body")
	}
}

func TestHTTPJSONBodyLimitRewritesChunkedOverflowTo413(t *testing.T) {
	// Kratos decodes JSON in the handler and maps a read error to 400; the
	// middleware must rewrite that to 413 when MaxBytesReader tripped.
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.ReadAll(r.Body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler := httpJSONBodyLimit(1024)(next)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(strings.Repeat("x", 2048)))
	req.ContentLength = -1 // chunked / unknown length
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
}

func TestHTTPJSONBodyLimitAllowsSmallBodies(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if string(body) != `{"ok":true}` {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler := httpJSONBodyLimit(1024)(next)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"ok":true}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rec.Code)
	}
}

func TestHTTPJSONBodyLimitExemptsUploadAndMediaRoutes(t *testing.T) {
	for _, path := range []string{"/v1/files", "/v1/files/f1", "/v1/media/f1"} {
		var called atomic.Bool
		next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called.Store(true)
			w.WriteHeader(http.StatusNoContent)
		})
		handler := httpJSONBodyLimit(1024)(next)

		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("body"))
		req.ContentLength = 10 << 20
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent || !called.Load() {
			t.Fatalf("%s status = %d called=%v, want exempt", path, rec.Code, called.Load())
		}
	}
}
