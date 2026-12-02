package httpx

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"testing"
	"time"
)

func TestDefaultPoolConfig(t *testing.T) {
	cfg := DefaultPoolConfig()
	if cfg.MaxIdleConns != 512 {
		t.Errorf("MaxIdleConns = %d, want 512", cfg.MaxIdleConns)
	}
	if cfg.MaxIdleConnsPerHost != 128 {
		t.Errorf("MaxIdleConnsPerHost = %d, want 128", cfg.MaxIdleConnsPerHost)
	}
	if cfg.MaxConnsPerHost != 0 {
		t.Errorf("MaxConnsPerHost = %d, want 0 (unlimited)", cfg.MaxConnsPerHost)
	}
	if cfg.IdleConnTimeout != 90*time.Second {
		t.Errorf("IdleConnTimeout = %v, want 90s", cfg.IdleConnTimeout)
	}
	if cfg.TLSHandshakeTimeout != 10*time.Second {
		t.Errorf("TLSHandshakeTimeout = %v, want 10s", cfg.TLSHandshakeTimeout)
	}
	if cfg.ResponseHeaderTimeout != 60*time.Second {
		t.Errorf("ResponseHeaderTimeout = %v, want 60s", cfg.ResponseHeaderTimeout)
	}
	if cfg.ExpectContinueTimeout != time.Second {
		t.Errorf("ExpectContinueTimeout = %v, want 1s", cfg.ExpectContinueTimeout)
	}
	if cfg.DisableCompression {
		t.Error("DisableCompression = true, want false")
	}
}

func TestNewTransportAppliesDefaults(t *testing.T) {
	assertDefaultTransport(t, NewTransport(DefaultPoolConfig()))
}

func TestNewTransportZeroConfigGetsDefaults(t *testing.T) {
	assertDefaultTransport(t, NewTransport(PoolConfig{}))
}

func TestNewTransportNegativeValuesFallBackToDefaults(t *testing.T) {
	tr := NewTransport(PoolConfig{
		MaxIdleConns:          -1,
		MaxIdleConnsPerHost:   -5,
		MaxConnsPerHost:       -2,
		IdleConnTimeout:       -time.Second,
		TLSHandshakeTimeout:   -time.Second,
		ResponseHeaderTimeout: -time.Second,
		ExpectContinueTimeout: -time.Second,
	})

	assertDefaultTransport(t, tr)
	if tr.MaxConnsPerHost != 0 {
		t.Errorf("MaxConnsPerHost = %d, want 0 (unlimited)", tr.MaxConnsPerHost)
	}
}

func TestNewTransportCustomValuesPreserved(t *testing.T) {
	cfg := PoolConfig{
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		MaxConnsPerHost:       16,
		IdleConnTimeout:       45 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 20 * time.Second,
		ExpectContinueTimeout: 2 * time.Second,
		DisableCompression:    true,
	}
	tr := NewTransport(cfg)

	if tr.MaxIdleConns != cfg.MaxIdleConns {
		t.Errorf("MaxIdleConns = %d, want %d", tr.MaxIdleConns, cfg.MaxIdleConns)
	}
	if tr.MaxIdleConnsPerHost != cfg.MaxIdleConnsPerHost {
		t.Errorf("MaxIdleConnsPerHost = %d, want %d", tr.MaxIdleConnsPerHost, cfg.MaxIdleConnsPerHost)
	}
	if tr.MaxConnsPerHost != cfg.MaxConnsPerHost {
		t.Errorf("MaxConnsPerHost = %d, want %d", tr.MaxConnsPerHost, cfg.MaxConnsPerHost)
	}
	if tr.IdleConnTimeout != cfg.IdleConnTimeout {
		t.Errorf("IdleConnTimeout = %v, want %v", tr.IdleConnTimeout, cfg.IdleConnTimeout)
	}
	if tr.TLSHandshakeTimeout != cfg.TLSHandshakeTimeout {
		t.Errorf("TLSHandshakeTimeout = %v, want %v", tr.TLSHandshakeTimeout, cfg.TLSHandshakeTimeout)
	}
	if tr.ResponseHeaderTimeout != cfg.ResponseHeaderTimeout {
		t.Errorf("ResponseHeaderTimeout = %v, want %v", tr.ResponseHeaderTimeout, cfg.ResponseHeaderTimeout)
	}
	if tr.ExpectContinueTimeout != cfg.ExpectContinueTimeout {
		t.Errorf("ExpectContinueTimeout = %v, want %v", tr.ExpectContinueTimeout, cfg.ExpectContinueTimeout)
	}
	if !tr.DisableCompression {
		t.Error("DisableCompression = false, want true")
	}
	assertCommonTransportSettings(t, tr)
}

func TestNewClientUsesTransportAndTimeout(t *testing.T) {
	cfg := PoolConfig{
		MaxIdleConns:        7,
		MaxIdleConnsPerHost: 3,
	}
	timeout := 1500 * time.Millisecond
	client := NewClient(cfg, timeout)

	if client.Timeout != timeout {
		t.Errorf("Timeout = %v, want %v", client.Timeout, timeout)
	}
	tr, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Transport type = %T, want *http.Transport", client.Transport)
	}
	if tr.MaxIdleConns != cfg.MaxIdleConns {
		t.Errorf("MaxIdleConns = %d, want %d", tr.MaxIdleConns, cfg.MaxIdleConns)
	}
	if tr.MaxIdleConnsPerHost != cfg.MaxIdleConnsPerHost {
		t.Errorf("MaxIdleConnsPerHost = %d, want %d", tr.MaxIdleConnsPerHost, cfg.MaxIdleConnsPerHost)
	}
}

func TestRoundTripReusesIdleConnection(t *testing.T) {
	const body = "ok"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()

	client := NewClient(DefaultPoolConfig(), 5*time.Second)
	defer client.CloseIdleConnections()

	firstReused := doRequest(t, client, srv.URL)
	if firstReused {
		t.Fatal("first request unexpectedly reused an existing connection")
	}

	// A second sequential request should pick the connection returned to the
	// idle pool. Allow a couple of attempts so a transient close by the test
	// server does not make the test flaky; a healthy pool reuses from the
	// second request onwards.
	reused := false
	for attempt := 0; attempt < 3 && !reused; attempt++ {
		reused = doRequest(t, client, srv.URL)
	}
	if !reused {
		t.Fatal("connection was not reused after sequential requests; idle pool is not working")
	}
}

func doRequest(t *testing.T, client *http.Client, url string) bool {
	t.Helper()

	var reused bool
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			reused = info.Reused
		},
	}
	ctx := httptrace.WithClientTrace(context.Background(), trace)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		_ = resp.Body.Close()
		t.Fatalf("read body: %v", err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	return reused
}

func assertDefaultTransport(t *testing.T, tr *http.Transport) {
	t.Helper()
	if tr.MaxIdleConns != defaultMaxIdleConns {
		t.Errorf("MaxIdleConns = %d, want %d", tr.MaxIdleConns, defaultMaxIdleConns)
	}
	if tr.MaxIdleConnsPerHost != defaultMaxIdleConnsPerHost {
		t.Errorf("MaxIdleConnsPerHost = %d, want %d", tr.MaxIdleConnsPerHost, defaultMaxIdleConnsPerHost)
	}
	if tr.IdleConnTimeout != defaultIdleConnTimeout {
		t.Errorf("IdleConnTimeout = %v, want %v", tr.IdleConnTimeout, defaultIdleConnTimeout)
	}
	if tr.TLSHandshakeTimeout != defaultTLSHandshakeTimeout {
		t.Errorf("TLSHandshakeTimeout = %v, want %v", tr.TLSHandshakeTimeout, defaultTLSHandshakeTimeout)
	}
	if tr.ResponseHeaderTimeout != defaultResponseHeaderTimeout {
		t.Errorf("ResponseHeaderTimeout = %v, want %v", tr.ResponseHeaderTimeout, defaultResponseHeaderTimeout)
	}
	if tr.ExpectContinueTimeout != defaultExpectContinueTimeout {
		t.Errorf("ExpectContinueTimeout = %v, want %v", tr.ExpectContinueTimeout, defaultExpectContinueTimeout)
	}
	if tr.DisableCompression {
		t.Error("DisableCompression = true, want false")
	}
	assertCommonTransportSettings(t, tr)
}

func assertCommonTransportSettings(t *testing.T, tr *http.Transport) {
	t.Helper()
	if tr.Proxy == nil {
		t.Error("Proxy is nil, want http.ProxyFromEnvironment")
	}
	if tr.DialContext == nil {
		t.Error("DialContext is nil")
	}
	if !tr.ForceAttemptHTTP2 {
		t.Error("ForceAttemptHTTP2 = false, want true")
	}
}
