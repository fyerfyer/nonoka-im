package eino

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

type stubRoundTripper struct {
	mu    sync.Mutex
	calls int
	fn    func(req *http.Request, call int) (*http.Response, error)
}

func (s *stubRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.mu.Unlock()
	return s.fn(req, call)
}

func (s *stubRoundTripper) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func providerTestResponse(status int, retryAfter time.Duration, body string) *http.Response {
	header := make(http.Header)
	if retryAfter > 0 {
		header.Set("Retry-After", fmt.Sprintf("%g", retryAfter.Seconds()))
	}
	return &http.Response{
		StatusCode: status,
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func testRequest(t *testing.T) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://provider.test/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func testProviderTransport(base http.RoundTripper, guard *providerGuard, retry ProviderRetryConfig) *providerTransport {
	return &providerTransport{
		base: base, retry: retry, guard: guard,
		provider: "test-provider", baseURL: "http://provider.test", model: "test-model",
	}
}

func TestProviderGuardZeroConfigDisabled(t *testing.T) {
	if g := newProviderGuard(ProviderCapacityConfig{}, nil); g != nil {
		t.Fatalf("guard = %#v, want nil for zero config", g)
	}
	if g := newProviderGuard(ProviderCapacityConfig{CircuitFailures: 3}, nil); g != nil {
		t.Fatalf("guard = %#v, want nil when cooldown is unset", g)
	}
}

func TestProviderGuardStopsRetryStormAndFailsFast(t *testing.T) {
	fake := &stubRoundTripper{fn: func(_ *http.Request, _ int) (*http.Response, error) {
		return providerTestResponse(http.StatusTooManyRequests, 0, `{"error":{"message":"slow down"}}`), nil
	}}
	guard := newProviderGuard(ProviderCapacityConfig{
		CircuitFailures: 1,
		CircuitCooldown: time.Minute,
	}, nil)
	transport := testProviderTransport(fake, guard, ProviderRetryConfig{
		MaxRetries: 2, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond,
	})

	_, err := transport.RoundTrip(testRequest(t))
	var rateErr *domain.RateLimitError
	if !errors.As(err, &rateErr) {
		t.Fatalf("first error = %T %v, want RateLimitError", err, err)
	}
	if got := fake.Calls(); got != 3 {
		t.Fatalf("provider calls after one retrying RoundTrip = %d, want 3", got)
	}

	_, err = transport.RoundTrip(testRequest(t))
	if !errors.As(err, &rateErr) {
		t.Fatalf("fast-fail error = %T %v, want RateLimitError", err, err)
	}
	if rateErr.RetryAfter <= 0 {
		t.Fatalf("fast-fail RetryAfter = %v, want positive remaining cooldown", rateErr.RetryAfter)
	}
	if got := fake.Calls(); got != 3 {
		t.Fatalf("circuit did not fail fast: provider calls = %d, want 3", got)
	}
}

func TestProviderGuardServerErrorFastFailsAsModelError(t *testing.T) {
	fake := &stubRoundTripper{fn: func(_ *http.Request, _ int) (*http.Response, error) {
		return providerTestResponse(http.StatusServiceUnavailable, 0, `{"error":{"message":"overloaded"}}`), nil
	}}
	guard := newProviderGuard(ProviderCapacityConfig{
		CircuitFailures: 1,
		CircuitCooldown: time.Minute,
	}, nil)
	transport := testProviderTransport(fake, guard, ProviderRetryConfig{MaxRetries: 0})

	_, err := transport.RoundTrip(testRequest(t))
	var classed *port.Error
	if !errors.As(err, &classed) || classed.Class != port.ClassModel {
		t.Fatalf("first error = %T %v, want ClassModel", err, err)
	}

	_, err = transport.RoundTrip(testRequest(t))
	if !errors.As(err, &classed) || classed.Class != port.ClassModel {
		t.Fatalf("fast-fail error = %T %v, want ClassModel", err, err)
	}
	if got := fake.Calls(); got != 1 {
		t.Fatalf("provider calls = %d, want 1 (5xx circuit must fail fast)", got)
	}
}

func TestProviderGuardHonorsRetryAfterAsCooldown(t *testing.T) {
	clock := &testClock{now: time.Unix(1_700_000_000, 0)}
	fake := &stubRoundTripper{fn: func(_ *http.Request, call int) (*http.Response, error) {
		if call == 1 {
			return providerTestResponse(http.StatusTooManyRequests, 2*time.Minute, `{"error":{"message":"rate limited"}}`), nil
		}
		return providerTestResponse(http.StatusOK, 0, completionBody), nil
	}}
	guard := newProviderGuard(ProviderCapacityConfig{
		CircuitFailures: 1,
		CircuitCooldown: 10 * time.Second,
	}, nil)
	guard.now = clock.Now
	transport := testProviderTransport(fake, guard, ProviderRetryConfig{MaxRetries: 0})

	if _, err := transport.RoundTrip(testRequest(t)); err == nil {
		t.Fatal("first RoundTrip succeeded, want 429")
	}

	// The provider asked for 2m; that must win over the 10s configured floor.
	clock.Advance(time.Minute)
	_, err := transport.RoundTrip(testRequest(t))
	var rateErr *domain.RateLimitError
	if !errors.As(err, &rateErr) {
		t.Fatalf("error after 1m = %T %v, want RateLimitError", err, err)
	}
	if got := fake.Calls(); got != 1 {
		t.Fatalf("provider calls after 1m = %d, want 1", got)
	}

	clock.Advance(61 * time.Second)
	resp, err := transport.RoundTrip(testRequest(t))
	if err != nil {
		t.Fatalf("probe after Retry-After cooldown: %v", err)
	}
	_ = resp.Body.Close()
	if got := fake.Calls(); got != 2 {
		t.Fatalf("provider calls after cooldown = %d, want 2", got)
	}
}

func TestProviderGuardCircuitRecoveryAfterCooldown(t *testing.T) {
	clock := &testClock{now: time.Unix(1_700_000_000, 0)}
	fake := &stubRoundTripper{fn: func(_ *http.Request, call int) (*http.Response, error) {
		if call == 1 {
			return providerTestResponse(http.StatusTooManyRequests, 0, `{"error":{"message":"slow down"}}`), nil
		}
		return providerTestResponse(http.StatusOK, 0, completionBody), nil
	}}
	guard := newProviderGuard(ProviderCapacityConfig{
		CircuitFailures: 1,
		CircuitCooldown: 30 * time.Second,
	}, nil)
	guard.now = clock.Now
	transport := testProviderTransport(fake, guard, ProviderRetryConfig{MaxRetries: 0})

	if _, err := transport.RoundTrip(testRequest(t)); err == nil {
		t.Fatal("first RoundTrip succeeded, want 429")
	}

	clock.Advance(29 * time.Second)
	if _, err := transport.RoundTrip(testRequest(t)); err == nil {
		t.Fatal("request during cooldown succeeded, want fast fail")
	}
	if got := fake.Calls(); got != 1 {
		t.Fatalf("provider calls during cooldown = %d, want 1", got)
	}

	// Cooldown elapsed: exactly one probe is allowed and its success closes
	// the circuit.
	clock.Advance(2 * time.Second)
	resp, err := transport.RoundTrip(testRequest(t))
	if err != nil {
		t.Fatalf("half-open probe: %v", err)
	}
	_ = resp.Body.Close()

	resp, err = transport.RoundTrip(testRequest(t))
	if err != nil {
		t.Fatalf("request after circuit recovery: %v", err)
	}
	_ = resp.Body.Close()
	if got := fake.Calls(); got != 3 {
		t.Fatalf("provider calls after recovery = %d, want 3", got)
	}
}

func TestProviderGuardHalfOpenAllowsSingleProbe(t *testing.T) {
	clock := &testClock{now: time.Unix(1_700_000_000, 0)}
	entered := make(chan int, 2)
	unblock := make(chan struct{})
	fake := &stubRoundTripper{fn: func(_ *http.Request, call int) (*http.Response, error) {
		if call == 1 {
			return providerTestResponse(http.StatusTooManyRequests, 0, `{"error":{"message":"slow down"}}`), nil
		}
		entered <- call
		<-unblock
		return providerTestResponse(http.StatusOK, 0, completionBody), nil
	}}
	guard := newProviderGuard(ProviderCapacityConfig{
		CircuitFailures: 1,
		CircuitCooldown: 30 * time.Second,
	}, nil)
	guard.now = clock.Now
	transport := testProviderTransport(fake, guard, ProviderRetryConfig{MaxRetries: 0})

	if _, err := transport.RoundTrip(testRequest(t)); err == nil {
		t.Fatal("first RoundTrip succeeded, want 429")
	}
	clock.Advance(30 * time.Second)

	probeReq := testRequest(t)
	probeDone := make(chan error, 1)
	go func() {
		resp, err := transport.RoundTrip(probeReq)
		if resp != nil {
			_ = resp.Body.Close()
		}
		probeDone <- err
	}()
	select {
	case call := <-entered:
		if call != 2 {
			t.Fatalf("probe provider call = %d, want 2", call)
		}
	case <-time.After(time.Second):
		t.Fatal("half-open probe did not reach the provider")
	}

	// While the probe is in flight, other requests must fail fast instead of
	// piling onto the recovering endpoint.
	_, err := transport.RoundTrip(testRequest(t))
	var rateErr *domain.RateLimitError
	if !errors.As(err, &rateErr) {
		t.Fatalf("request during probe = %T %v, want RateLimitError", err, err)
	}
	if got := fake.Calls(); got != 2 {
		t.Fatalf("provider calls during probe = %d, want 2", got)
	}

	close(unblock)
	if err := <-probeDone; err != nil {
		t.Fatalf("probe: %v", err)
	}
}

func TestProviderGuardConcurrencyCap(t *testing.T) {
	entered := make(chan int, 4)
	unblock := make(chan struct{})
	var closed atomic.Bool
	defer func() {
		if closed.CompareAndSwap(false, true) {
			close(unblock)
		}
	}()
	fake := &stubRoundTripper{fn: func(_ *http.Request, call int) (*http.Response, error) {
		entered <- call
		<-unblock
		return providerTestResponse(http.StatusOK, 0, completionBody), nil
	}}
	guard := newProviderGuard(ProviderCapacityConfig{MaxConcurrency: 1}, nil)
	transport := testProviderTransport(fake, guard, ProviderRetryConfig{MaxRetries: 0})

	type result struct {
		resp *http.Response
		err  error
	}
	firstReq := testRequest(t)
	secondReq := testRequest(t)
	first := make(chan result, 1)
	go func() {
		resp, err := transport.RoundTrip(firstReq)
		first <- result{resp: resp, err: err}
	}()
	select {
	case call := <-entered:
		if call != 1 {
			t.Fatalf("first provider call = %d, want 1", call)
		}
	case <-time.After(time.Second):
		t.Fatal("first request did not reach the provider")
	}

	second := make(chan result, 1)
	go func() {
		resp, err := transport.RoundTrip(secondReq)
		second <- result{resp: resp, err: err}
	}()
	select {
	case call := <-entered:
		t.Fatalf("second request reached the provider while slot was held (call %d)", call)
	case <-time.After(50 * time.Millisecond):
	}

	closed.Store(true)
	close(unblock)
	firstResult := <-first
	if firstResult.err != nil {
		t.Fatalf("first request: %v", firstResult.err)
	}

	// Receiving the response must not release the slot; only closing the body
	// (or draining a stream) does.
	select {
	case call := <-entered:
		t.Fatalf("second request reached the provider before the first body closed (call %d)", call)
	case <-time.After(50 * time.Millisecond):
	}
	if err := firstResult.resp.Body.Close(); err != nil {
		t.Fatalf("close first body: %v", err)
	}

	select {
	case call := <-entered:
		if call != 2 {
			t.Fatalf("second provider call = %d, want 2", call)
		}
	case <-time.After(time.Second):
		t.Fatal("second request did not reach the provider after the first body closed")
	}
	secondResult := <-second
	if secondResult.err != nil {
		t.Fatalf("second request: %v", secondResult.err)
	}
	_ = secondResult.resp.Body.Close()
}

func TestReleaseBodyReleasesOnceOnEOFOrClose(t *testing.T) {
	var releases atomic.Int32
	release := func() { releases.Add(1) }

	streamed := &releaseBody{ReadCloser: io.NopCloser(strings.NewReader("streamed")), release: release}
	if _, err := io.ReadAll(streamed); err != nil {
		t.Fatalf("read stream: %v", err)
	}
	if got := releases.Load(); got != 1 {
		t.Fatalf("releases after EOF = %d, want 1", got)
	}
	if err := streamed.Close(); err != nil {
		t.Fatalf("close stream: %v", err)
	}
	if got := releases.Load(); got != 1 {
		t.Fatalf("releases after EOF+Close = %d, want 1", got)
	}

	closed := &releaseBody{ReadCloser: io.NopCloser(strings.NewReader("closed")), release: release}
	if err := closed.Close(); err != nil {
		t.Fatalf("close unread body: %v", err)
	}
	if got := releases.Load(); got != 2 {
		t.Fatalf("releases after unread Close = %d, want 2", got)
	}
}
