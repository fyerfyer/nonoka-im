// Package httpx provides tuned HTTP transports and clients for
// high-concurrency outbound calls made by the agent runtime, provider
// adapters, IM reply delivery and MCP clients.
//
// The standard http.DefaultTransport only keeps two idle connections per
// host, which forces frequent TCP/TLS handshakes when many requests fan out to
// the same provider or IM endpoint. NewTransport and NewClient expose a small
// PoolConfig so those callers can share one long-lived connection pool instead
// of hand-rolling transport settings.
//
// Both constructors are cheap, but the returned transport owns the connection
// pool. Callers should build one transport (and normally one client) at
// startup and reuse it for the lifetime of the process.
package httpx

import (
	"net"
	"net/http"
	"time"
)

// High-concurrency defaults. MaxConnsPerHost is intentionally zero: it means
// no per-host cap, leaving concurrency bounded by upstream quotas, request
// timeouts and the caller's own worker pool.
const (
	defaultMaxIdleConns          = 512
	defaultMaxIdleConnsPerHost   = 128
	defaultIdleConnTimeout       = 90 * time.Second
	defaultTLSHandshakeTimeout   = 10 * time.Second
	defaultResponseHeaderTimeout = 60 * time.Second
	defaultExpectContinueTimeout = time.Second

	defaultDialTimeout = 30 * time.Second
	defaultKeepAlive   = 30 * time.Second
)

// PoolConfig controls the connection pool of a transport created by
// NewTransport. Zero values are replaced with the high-concurrency defaults
// from DefaultPoolConfig; negative values also fall back to those defaults.
//
// MaxConnsPerHost is the exception: zero (the default) means unlimited
// connections per host, while a negative value is normalized to zero.
type PoolConfig struct {
	// MaxIdleConns is the total number of idle connections kept across all
	// hosts.
	MaxIdleConns int
	// MaxIdleConnsPerHost is the number of idle connections kept per host.
	// It should be large enough to cover the expected fan-out to one provider
	// or IM endpoint.
	MaxIdleConnsPerHost int
	// MaxConnsPerHost limits total connections (active and idle) per host.
	// Zero means unlimited.
	MaxConnsPerHost int
	// IdleConnTimeout is how long an idle connection is kept before it is
	// closed.
	IdleConnTimeout time.Duration
	// TLSHandshakeTimeout limits the TLS handshake for new connections.
	TLSHandshakeTimeout time.Duration
	// ResponseHeaderTimeout limits the wait for response headers after the
	// request body has been written.
	ResponseHeaderTimeout time.Duration
	// ExpectContinueTimeout limits the wait for a 100-continue response when
	// the request carries an Expect header.
	ExpectContinueTimeout time.Duration
	// DisableCompression disables automatic Accept-Encoding: gzip handling.
	DisableCompression bool
}

// DefaultPoolConfig returns the recommended high-concurrency pool settings.
// They are suitable for LLM provider, IM reply and MCP HTTP clients that issue
// many requests to a small number of hosts.
func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		MaxIdleConns:          defaultMaxIdleConns,
		MaxIdleConnsPerHost:   defaultMaxIdleConnsPerHost,
		MaxConnsPerHost:       0,
		IdleConnTimeout:       defaultIdleConnTimeout,
		TLSHandshakeTimeout:   defaultTLSHandshakeTimeout,
		ResponseHeaderTimeout: defaultResponseHeaderTimeout,
		ExpectContinueTimeout: defaultExpectContinueTimeout,
	}
}

// normalized fills unset or invalid fields with defaults.
func (c PoolConfig) normalized() PoolConfig {
	if c.MaxIdleConns <= 0 {
		c.MaxIdleConns = defaultMaxIdleConns
	}
	if c.MaxIdleConnsPerHost <= 0 {
		c.MaxIdleConnsPerHost = defaultMaxIdleConnsPerHost
	}
	if c.MaxConnsPerHost < 0 {
		c.MaxConnsPerHost = 0
	}
	if c.IdleConnTimeout <= 0 {
		c.IdleConnTimeout = defaultIdleConnTimeout
	}
	if c.TLSHandshakeTimeout <= 0 {
		c.TLSHandshakeTimeout = defaultTLSHandshakeTimeout
	}
	if c.ResponseHeaderTimeout <= 0 {
		c.ResponseHeaderTimeout = defaultResponseHeaderTimeout
	}
	if c.ExpectContinueTimeout <= 0 {
		c.ExpectContinueTimeout = defaultExpectContinueTimeout
	}
	return c
}

// NewTransport returns an *http.Transport configured from cfg. Unset or
// negative fields are replaced with the defaults from DefaultPoolConfig, and
// zero MaxConnsPerHost keeps the per-host connection count unlimited.
//
// The transport uses the environment proxy settings, attempts HTTP/2 and uses
// a 30s dial timeout with a 30s TCP keep-alive.
func NewTransport(cfg PoolConfig) *http.Transport {
	cfg = cfg.normalized()
	dialer := &net.Dialer{
		Timeout:   defaultDialTimeout,
		KeepAlive: defaultKeepAlive,
	}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          cfg.MaxIdleConns,
		MaxIdleConnsPerHost:   cfg.MaxIdleConnsPerHost,
		MaxConnsPerHost:       cfg.MaxConnsPerHost,
		IdleConnTimeout:       cfg.IdleConnTimeout,
		TLSHandshakeTimeout:   cfg.TLSHandshakeTimeout,
		ResponseHeaderTimeout: cfg.ResponseHeaderTimeout,
		ExpectContinueTimeout: cfg.ExpectContinueTimeout,
		DisableCompression:    cfg.DisableCompression,
	}
}

// NewClient returns an *http.Client backed by NewTransport(cfg).
//
// timeout is the client-wide timeout covering the full request, including
// reading the body. A non-positive timeout disables it, which is appropriate
// for streaming responses; such callers should set a per-request context
// deadline instead. Reuse the returned client across requests so its
// connection pool is shared.
func NewClient(cfg PoolConfig, timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: NewTransport(cfg),
		Timeout:   timeout,
	}
}
