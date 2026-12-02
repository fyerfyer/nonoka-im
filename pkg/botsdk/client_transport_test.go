package botsdk

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientReusesHTTPConnections(t *testing.T) {
	var newConns atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"bot":{"id":"1","botUserId":"2","username":"bot","name":"Bot"}}`))
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, Token: "nb_test"})
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := client.http.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport = %T, want *http.Transport", client.http.Transport)
	}
	if transport.MaxIdleConns != 256 || transport.MaxIdleConnsPerHost != 64 {
		t.Fatalf("idle pool = %d/%d, want 256/64", transport.MaxIdleConns, transport.MaxIdleConnsPerHost)
	}
	if transport.IdleConnTimeout != 90*time.Second || transport.TLSHandshakeTimeout != 10*time.Second {
		t.Fatalf("timeouts = %v/%v, want 90s/10s", transport.IdleConnTimeout, transport.TLSHandshakeTimeout)
	}

	for i := 0; i < 5; i++ {
		if _, err := client.Me(context.Background()); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	if got := newConns.Load(); got != 1 {
		t.Fatalf("server saw %d new connections, want 1 reused connection", got)
	}
}

func TestClientPoolConfigOverrides(t *testing.T) {
	client, err := New(Config{
		BaseURL: "http://127.0.0.1:1", Token: "nb_test",
		PoolConfig: PoolConfig{
			MaxIdleConns: 7, MaxIdleConnsPerHost: 3,
			IdleConnTimeout: 5 * time.Second, TLSHandshakeTimeout: 2 * time.Second,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	transport := client.http.Transport.(*http.Transport)
	if transport.MaxIdleConns != 7 || transport.MaxIdleConnsPerHost != 3 {
		t.Fatalf("idle pool = %d/%d, want 7/3", transport.MaxIdleConns, transport.MaxIdleConnsPerHost)
	}
	if transport.IdleConnTimeout != 5*time.Second || transport.TLSHandshakeTimeout != 2*time.Second {
		t.Fatalf("timeouts = %v/%v, want 5s/2s", transport.IdleConnTimeout, transport.TLSHandshakeTimeout)
	}
}

func TestClientPreservesCustomHTTPClient(t *testing.T) {
	custom := &http.Client{}
	client, err := New(Config{BaseURL: "http://127.0.0.1:1", Token: "nb_test", HTTPClient: custom})
	if err != nil {
		t.Fatal(err)
	}
	if client.http != custom {
		t.Fatal("custom HTTPClient was replaced")
	}
}

func TestClientDefaultsToThreeAttempts(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"code":"DELIVERY_UNAVAILABLE","retryable":true}`))
			return
		}
		_, _ = w.Write([]byte(`{"bot":{"id":"1","botUserId":"2","username":"bot","name":"Bot"}}`))
	}))
	defer server.Close()

	client, err := New(Config{
		BaseURL: server.URL, Token: "nb_test",
		RetryBaseDelay: time.Millisecond, RetryMaxDelay: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Me(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("attempts = %d, want 3 (two retries)", got)
	}
}

func TestClientNegativeMaxRetriesDisablesRetry(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"code":"DELIVERY_UNAVAILABLE"}`))
	}))
	defer server.Close()

	client, err := New(Config{
		BaseURL: server.URL, Token: "nb_test", MaxRetries: -1,
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Me(context.Background()); err == nil {
		t.Fatal("expected the request to fail")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
}

func TestClientHonorsRetryAfter(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":"RATE_LIMITED","retryable":true}`))
			return
		}
		_, _ = w.Write([]byte(`{"bot":{"id":"1","botUserId":"2","username":"bot","name":"Bot"}}`))
	}))
	defer server.Close()

	client, err := New(Config{
		BaseURL: server.URL, Token: "nb_test",
		RetryBaseDelay: time.Millisecond, RetryMaxDelay: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if _, err := client.Me(context.Background()); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)
	if got := calls.Load(); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
	if elapsed < 900*time.Millisecond {
		t.Fatalf("retry after %v, want to honor the ~1s Retry-After", elapsed)
	}
}
