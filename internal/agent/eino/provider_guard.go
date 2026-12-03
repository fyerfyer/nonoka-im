package eino

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentmetrics "github.com/fyerfyer/nonoka-im/internal/agent/metrics"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

// maxProviderCircuitCooldown bounds a provider-supplied Retry-After when it is
// folded into the circuit cooldown. A misconfigured header must not park an
// endpoint for hours.
const maxProviderCircuitCooldown = 5 * time.Minute

// minProviderCircuitRetry is the smallest requeue delay used when the circuit
// rejects a request without an explicit (future) open-until time. It keeps a
// half-open probe from causing a tight run-requeue loop.
const minProviderCircuitRetry = time.Second

// ProviderCapacityConfig bounds calls to one provider endpoint and trips a
// circuit breaker after repeated final 429/5xx failures. The zero value (and
// any negative field) disables the corresponding mechanism, preserving the
// transport behavior without capacity control.
type ProviderCapacityConfig struct {
	// MaxConcurrency caps in-flight HTTP requests per provider endpoint
	// (provider + baseURL + model). <=0 means unlimited.
	MaxConcurrency int
	// CircuitFailures is the number of consecutive final 429/5xx failures
	// that opens the circuit. <=0 disables the circuit breaker.
	CircuitFailures int
	// CircuitCooldown is how long an open circuit rejects requests before one
	// half-open probe is allowed. <=0 disables the circuit breaker.
	CircuitCooldown time.Duration
}

func (c ProviderCapacityConfig) normalize() ProviderCapacityConfig {
	if c.MaxConcurrency < 0 {
		c.MaxConcurrency = 0
	}
	if c.CircuitFailures < 0 {
		c.CircuitFailures = 0
	}
	if c.CircuitCooldown < 0 {
		c.CircuitCooldown = 0
	}
	// The breaker only makes sense with both a threshold and a cooldown; a
	// partially configured breaker is treated as disabled.
	if c.CircuitFailures <= 0 || c.CircuitCooldown <= 0 {
		c.CircuitFailures = 0
		c.CircuitCooldown = 0
	}
	return c
}

// providerKey identifies one physical provider endpoint. Model catalog rows
// are finite, so the guard's state map is bounded by configured endpoints.
type providerKey struct {
	provider string
	baseURL  string
	model    string
}

type providerState struct {
	// sem is nil when MaxConcurrency is unlimited. It is created once per key.
	sem chan struct{}

	// Circuit state. openUntil is zero while the circuit is closed. When the
	// cooldown elapses the circuit becomes half-open: exactly one probe is
	// admitted while probeInFlight is true.
	failures               int
	openUntil              time.Time
	probeInFlight          bool
	lastFailureRateLimited bool
	lastFailureStatus      int
}

// providerGuard enforces the optional per-endpoint concurrency cap and circuit
// breaker shared by every provider model in one Engine (and therefore one
// process). It is safe for concurrent use.
type providerGuard struct {
	cfg     ProviderCapacityConfig
	metrics *agentmetrics.Metrics
	now     func() time.Time

	mu      sync.Mutex
	entries map[providerKey]*providerState
}

// newProviderGuard returns nil when both mechanisms are disabled so the
// transport keeps its pre-capacity behavior and allocates nothing.
func newProviderGuard(cfg ProviderCapacityConfig, metrics *agentmetrics.Metrics) *providerGuard {
	cfg = cfg.normalize()
	if cfg.MaxConcurrency <= 0 && cfg.CircuitFailures <= 0 {
		return nil
	}
	return &providerGuard{
		cfg:     cfg,
		metrics: metrics,
		now:     time.Now,
		entries: make(map[providerKey]*providerState),
	}
}

func (g *providerGuard) stateLocked(key providerKey) *providerState {
	st := g.entries[key]
	if st == nil {
		st = &providerState{}
		if g.cfg.MaxConcurrency > 0 {
			st.sem = make(chan struct{}, g.cfg.MaxConcurrency)
		}
		g.entries[key] = st
	}
	return st
}

// acquire admits one provider request. It checks the circuit first, then waits
// for a concurrency slot. The returned release must be called exactly once,
// either after the response body is closed or when the request fails.
func (g *providerGuard) acquire(ctx context.Context, key providerKey) (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	g.mu.Lock()
	st := g.stateLocked(key)
	probe, err := g.admitLocked(st)
	sem := st.sem
	g.mu.Unlock()
	if err != nil {
		return nil, err
	}

	if sem != nil {
		start := time.Now()
		select {
		case sem <- struct{}{}:
			g.metrics.ObserveProviderAcquireWait(key.provider, key.model, time.Since(start).Seconds())
		case <-ctx.Done():
			// Do not leave the half-open probe claimed if we never reached the
			// provider; the next request may probe instead.
			if probe {
				g.abandon(key)
			}
			return nil, ctx.Err()
		}
	}
	g.metrics.IncProviderInflight(key.provider, key.model)

	var once sync.Once
	release := func() {
		once.Do(func() {
			g.metrics.DecProviderInflight(key.provider, key.model)
			if sem != nil {
				<-sem
			}
		})
	}
	return release, nil
}

func (g *providerGuard) admitLocked(st *providerState) (probe bool, err error) {
	if g.cfg.CircuitFailures <= 0 || st.openUntil.IsZero() {
		return false, nil
	}
	now := g.now()
	if now.Before(st.openUntil) {
		return false, circuitOpenError(st, st.openUntil.Sub(now))
	}
	if st.probeInFlight {
		return false, circuitOpenError(st, 0)
	}
	st.probeInFlight = true
	return true, nil
}

func circuitOpenError(st *providerState, remaining time.Duration) error {
	if remaining < 0 {
		remaining = 0
	}
	if st.lastFailureRateLimited {
		retryAfter := remaining
		if retryAfter <= 0 {
			retryAfter = minProviderCircuitRetry
		}
		return &domain.RateLimitError{
			RetryAfter: retryAfter,
			Message:    fmt.Sprintf("provider circuit is open after repeated rate limits; retry in %s", retryAfter.Round(time.Millisecond)),
		}
	}
	return &port.Error{
		Class: port.ClassModel,
		Err:   fmt.Errorf("provider circuit is open after repeated server errors (last status %d); retry in %s", st.lastFailureStatus, remaining.Round(time.Millisecond)),
	}
}

// success closes the circuit and resets the consecutive-failure count. It is
// called for any response that proves the endpoint is reachable, including
// non-retryable 4xx client/config errors.
func (g *providerGuard) success(key providerKey) {
	if g == nil || g.cfg.CircuitFailures <= 0 {
		return
	}
	g.mu.Lock()
	st := g.entries[key]
	if st == nil {
		g.mu.Unlock()
		return
	}
	wasOpen := !st.openUntil.IsZero()
	st.failures = 0
	st.openUntil = time.Time{}
	st.probeInFlight = false
	st.lastFailureRateLimited = false
	st.lastFailureStatus = 0
	g.mu.Unlock()
	if wasOpen {
		g.metrics.SetProviderCircuitOpen(key.provider, key.model, false)
	}
}

// failure records one final 429/5xx failure (after transport retries) and opens
// or re-opens the circuit when the configured threshold is reached. retryAfter
// is the provider's explicit hint, if any; it can extend but never shorten the
// configured cooldown, and is bounded by maxProviderCircuitCooldown.
func (g *providerGuard) failure(key providerKey, status int, retryAfter time.Duration) {
	if g == nil || g.cfg.CircuitFailures <= 0 {
		return
	}
	g.mu.Lock()
	st := g.stateLocked(key)
	st.probeInFlight = false
	st.lastFailureRateLimited = status == http.StatusTooManyRequests
	st.lastFailureStatus = status
	st.failures++
	if st.failures < g.cfg.CircuitFailures {
		g.mu.Unlock()
		return
	}
	cooldown := g.cfg.CircuitCooldown
	if status == http.StatusTooManyRequests && retryAfter > 0 {
		hint := retryAfter
		if hint > maxProviderCircuitCooldown {
			hint = maxProviderCircuitCooldown
		}
		if hint > cooldown {
			cooldown = hint
		}
	}
	st.openUntil = g.now().Add(cooldown)
	g.mu.Unlock()
	g.metrics.SetProviderCircuitOpen(key.provider, key.model, true)
}

// abandon clears a half-open probe that never produced a provider response
// (network error or cancellation) so a later request can probe. It does not
// change the failure count: only final 429/5xx responses feed the breaker.
func (g *providerGuard) abandon(key providerKey) {
	if g == nil || g.cfg.CircuitFailures <= 0 {
		return
	}
	g.mu.Lock()
	if st := g.entries[key]; st != nil {
		st.probeInFlight = false
	}
	g.mu.Unlock()
}

// releaseBody returns the concurrency slot exactly once, when the response
// body is closed or fully consumed. For streaming responses the slot stays
// held until the stream ends, which is the intended concurrency accounting.
type releaseBody struct {
	io.ReadCloser
	once    sync.Once
	release func()
}

func (b *releaseBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		// EOF or a broken stream means the body will not be read again; do not
		// leak the concurrency slot if the caller forgets to Close.
		b.releaseOnce()
	}
	return n, err
}

func (b *releaseBody) Close() error {
	err := b.ReadCloser.Close()
	b.releaseOnce()
	return err
}

func (b *releaseBody) releaseOnce() {
	b.once.Do(b.release)
}
