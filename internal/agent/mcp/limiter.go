package mcp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/client/transport"
	mcpgo "github.com/mark3labs/mcp-go/mcp"
	"golang.org/x/sync/semaphore"

	agentmetrics "github.com/fyerfyer/nonoka-im/internal/agent/metrics"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

// defaultMCPCircuitCooldown is used when CircuitFailures enables the breaker
// but no cooldown is configured.
const defaultMCPCircuitCooldown = 30 * time.Second

// callLimiter bounds concurrent MCP tool calls and owns one circuit breaker per
// MCP server. A nil limiter is a no-op so providers with every limit disabled
// keep the pre-limiter behavior.
type callLimiter struct {
	global    *semaphore.Weighted
	perServer int64

	mu         sync.Mutex
	semaphores map[uint64]*semaphore.Weighted
	breakers   map[uint64]*circuitBreaker

	circuitFailures int
	circuitCooldown time.Duration
	metrics         *agentmetrics.Metrics
	now             func() time.Time
}

// newCallLimiter builds the shared limiter. Non-positive concurrency and
// failure thresholds disable that dimension. A non-positive cooldown falls
// back to defaultMCPCircuitCooldown when the breaker is enabled.
func newCallLimiter(maxGlobal, maxPerServer, circuitFailures int, circuitCooldown time.Duration, metrics *agentmetrics.Metrics) *callLimiter {
	l := &callLimiter{
		perServer:       int64(maxPerServer),
		semaphores:      make(map[uint64]*semaphore.Weighted),
		breakers:        make(map[uint64]*circuitBreaker),
		circuitFailures: circuitFailures,
		circuitCooldown: circuitCooldown,
		metrics:         metrics,
		now:             time.Now,
	}
	if maxGlobal > 0 {
		l.global = semaphore.NewWeighted(int64(maxGlobal))
	}
	if maxPerServer <= 0 {
		l.perServer = 0
	}
	if l.circuitCooldown <= 0 {
		l.circuitCooldown = defaultMCPCircuitCooldown
	}
	return l
}

// acquire reserves a global and a per-server slot, then returns a permit whose
// Done method releases them and reports the outcome to the circuit breaker.
// Waiting is bounded by ctx: when the tool-call deadline expires first the call
// fails as transient infrastructure so the run can be retried.
func (l *callLimiter) acquire(ctx context.Context, serverID uint64, serverName string) (*callPermit, error) {
	if l == nil {
		return nil, nil
	}
	breaker := l.breakerFor(serverID)
	probe := false
	if breaker != nil {
		var wait time.Duration
		var ok bool
		probe, wait, ok = breaker.allow()
		if !ok {
			l.observeRejected(serverName, "circuit_open")
			return nil, &port.Error{
				Class: port.ClassTransientInfra,
				Err:   fmt.Errorf("mcp server %s circuit open; %s", serverName, circuitWaitReason(wait)),
			}
		}
	}

	release := func() {}
	if l.perServer > 0 {
		sem := l.serverSemaphore(serverID)
		if err := sem.Acquire(ctx, 1); err != nil {
			breaker.abortProbe(probe)
			l.observeRejected(serverName, "busy")
			return nil, acquireError(ctx, "mcp server concurrency limit", err)
		}
		release = func() { sem.Release(1) }
	}
	if l.global != nil {
		if err := l.global.Acquire(ctx, 1); err != nil {
			release()
			breaker.abortProbe(probe)
			l.observeRejected(serverName, "busy")
			return nil, acquireError(ctx, "mcp global concurrency limit", err)
		}
		perServerRelease := release
		release = func() {
			l.global.Release(1)
			perServerRelease()
		}
	}
	if l.metrics != nil {
		l.metrics.IncMCPInflight(serverName)
	}
	return &callPermit{
		limiter:    l,
		breaker:    breaker,
		probe:      probe,
		serverName: serverName,
		started:    l.now(),
		release:    release,
	}, nil
}

func acquireError(ctx context.Context, limit string, err error) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return &port.Error{Class: port.ClassCanceled, Err: fmt.Errorf("%s: %w", limit, err)}
	}
	return &port.Error{Class: port.ClassTransientInfra, Err: fmt.Errorf("%s: %w", limit, err)}
}

func circuitWaitReason(wait time.Duration) string {
	if wait <= 0 {
		return "probe in flight"
	}
	return "retry after " + wait.Round(time.Millisecond).String()
}

func (l *callLimiter) observeRejected(serverName, reason string) {
	if l == nil || l.metrics == nil {
		return
	}
	l.metrics.ObserveMCPCall(serverName, reason, 0)
}

func (l *callLimiter) serverSemaphore(serverID uint64) *semaphore.Weighted {
	l.mu.Lock()
	defer l.mu.Unlock()
	if sem := l.semaphores[serverID]; sem != nil {
		return sem
	}
	sem := semaphore.NewWeighted(l.perServer)
	l.semaphores[serverID] = sem
	return sem
}

func (l *callLimiter) breakerFor(serverID uint64) *circuitBreaker {
	if l == nil || l.circuitFailures <= 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if breaker := l.breakers[serverID]; breaker != nil {
		return breaker
	}
	now := l.now
	if now == nil {
		now = time.Now
	}
	breaker := newCircuitBreaker(l.circuitFailures, l.circuitCooldown, now)
	l.breakers[serverID] = breaker
	return breaker
}

// mcpServerLabel keeps metric labels bounded to configured server names and
// falls back to the numeric ID when the name is empty.
func mcpServerLabel(serverID uint64, name string) string {
	if name != "" {
		return name
	}
	return strconv.FormatUint(serverID, 10)
}

// callPermit owns the permits for one in-flight MCP tool call.
type callPermit struct {
	limiter    *callLimiter
	breaker    *circuitBreaker
	probe      bool
	serverName string
	started    time.Time
	release    func()
	once       sync.Once
}

// Done releases the call's slots and records the result. It is safe to call
// more than once.
func (p *callPermit) Done(err error) {
	if p == nil {
		return
	}
	p.once.Do(func() {
		opened, closed := false, false
		if p.breaker != nil {
			opened, closed = p.breaker.observe(p.probe, err, mcpFailureIsInfra(err))
		}
		if p.release != nil {
			p.release()
		}
		if p.limiter != nil && p.limiter.metrics != nil {
			status := mcpCallStatus(err)
			p.limiter.metrics.DecMCPInflight(p.serverName)
			p.limiter.metrics.ObserveMCPCall(p.serverName, status, p.limiter.now().Sub(p.started).Seconds())
			if opened {
				p.limiter.metrics.SetMCPCircuitOpen(p.serverName, true)
			}
			if closed {
				p.limiter.metrics.SetMCPCircuitOpen(p.serverName, false)
			}
		}
	})
}

// mcpFailureIsInfra decides whether a tool-call error says something about MCP
// server health. Auth denials, malformed arguments and tool-level errors mean
// the server answered, so they must not open the circuit.
func mcpFailureIsInfra(err error) bool {
	if err == nil {
		return false
	}
	var classed *port.Error
	if errors.As(err, &classed) {
		switch classed.Class {
		case port.ClassTransientInfra, port.ClassTimeout:
			return true
		default:
			return false
		}
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, mcpgo.ErrInvalidParams) {
		return false
	}
	if errors.Is(err, transport.ErrAuthorizationRequired) || errors.Is(err, transport.ErrOAuthAuthorizationRequired) {
		return false
	}
	if isAuthError(err) {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	// mcp-go reports a server-side tool result error with this prefix. The
	// server is reachable; the tool itself failed.
	if strings.Contains(strings.ToLower(err.Error()), "mcp server return error") {
		return false
	}
	return true
}

func mcpCallStatus(err error) string {
	if err == nil {
		return "ok"
	}
	var classed *port.Error
	if errors.As(err, &classed) && classed.Class == port.ClassTimeout {
		return "timeout"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "error"
}

type breakerState int

const (
	breakerClosed breakerState = iota
	breakerOpen
	breakerHalfOpen
)

// circuitBreaker trips after a configured number of consecutive infrastructure
// failures. While open every call fast-fails; after the cooldown exactly one
// half-open probe is allowed to decide whether the server recovered.
type circuitBreaker struct {
	mu sync.Mutex

	threshold int
	cooldown  time.Duration
	now       func() time.Time

	state       breakerState
	failures    int
	openedAt    time.Time
	probeActive bool
}

func newCircuitBreaker(threshold int, cooldown time.Duration, now func() time.Time) *circuitBreaker {
	if cooldown <= 0 {
		cooldown = defaultMCPCircuitCooldown
	}
	return &circuitBreaker{threshold: threshold, cooldown: cooldown, now: now}
}

// allow reports whether a call may proceed and whether it is the half-open
// probe. The wait duration is how long remains before a new probe is allowed.
func (b *circuitBreaker) allow() (probe bool, wait time.Duration, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case breakerOpen:
		remaining := b.cooldown - b.now().Sub(b.openedAt)
		if remaining > 0 {
			return false, remaining, false
		}
		b.state = breakerHalfOpen
		b.probeActive = true
		return true, 0, true
	case breakerHalfOpen:
		if b.probeActive {
			return false, 0, false
		}
		b.probeActive = true
		return true, 0, true
	default:
		return false, 0, true
	}
}

// observe records one finished call. It returns whether the breaker opened or
// closed as part of this observation so callers can update gauges.
func (b *circuitBreaker) observe(probe bool, err error, infra bool) (opened, closed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case breakerHalfOpen:
		if !probe {
			return false, false
		}
		b.probeActive = false
		if infra {
			b.tripLocked()
			return true, false
		}
		// Success, or an answer that proves the server is reachable (auth or
		// argument error). Either way the circuit can close.
		b.state = breakerClosed
		b.failures = 0
		return false, true
	case breakerOpen:
		if !probe {
			return false, false
		}
		b.probeActive = false
		if infra {
			b.tripLocked()
			return true, false
		}
		b.state = breakerClosed
		b.failures = 0
		return false, true
	default:
		if err == nil || !infra {
			// A success, auth denial, malformed argument or tool-level error
			// proves the server answered, so the infra failure streak is over.
			b.failures = 0
			return false, false
		}
		b.failures++
		if b.failures >= b.threshold {
			b.tripLocked()
			return true, false
		}
		return false, false
	}
}

func (b *circuitBreaker) tripLocked() {
	b.state = breakerOpen
	b.failures = 0
	b.openedAt = b.now()
	b.probeActive = false
}

// abortProbe gives the probe slot back when the call could not start (for
// example a local semaphore timed out). The breaker stays open for another
// cooldown so a retry does not spin.
func (b *circuitBreaker) abortProbe(probe bool) {
	if b == nil || !probe {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == breakerHalfOpen && b.probeActive {
		b.state = breakerOpen
		b.probeActive = false
		b.openedAt = b.now()
	}
}
