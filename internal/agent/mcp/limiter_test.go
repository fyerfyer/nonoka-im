package mcp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	mcpgo "github.com/mark3labs/mcp-go/mcp"

	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"

	"github.com/fyerfyer/nonoka-im/internal/agent/port"
	"github.com/fyerfyer/nonoka-im/internal/agent/tools"
)

func TestProviderToolsShareConfiguredLimiter(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	p := &Provider{
		Store: store, Guard: testGuard(), ToolGuard: &guardRecorder{}, Timeout: 5 * time.Second,
		MaxConcurrentCalls: 1, MaxConcurrentPerServer: 1, CircuitFailures: 1, CircuitCooldown: time.Second,
	}
	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9, Topic: "p2p_7_9"})
	bindings := []port.MCPTool{{ServerID: 1, Tool: "echo"}}

	first, err := p.Tools(ctx, bindings)
	if err != nil {
		t.Fatal(err)
	}
	second, err := p.Tools(ctx, bindings)
	if err != nil {
		t.Fatal(err)
	}
	a, ok := first[0].(*guardedTool)
	if !ok {
		t.Fatalf("unexpected tool type %T", first[0])
	}
	b, ok := second[0].(*guardedTool)
	if !ok {
		t.Fatalf("unexpected tool type %T", second[0])
	}
	if a.limiter == nil || a.limiter != b.limiter {
		t.Fatalf("tools do not share the provider limiter")
	}
	if a.serverID != 1 || a.serverName != "fixture" {
		t.Fatalf("tool lacks server identity: id=%d name=%q", a.serverID, a.serverName)
	}
}

type allowToolGuard struct{}

func (allowToolGuard) CanExecuteTool(context.Context, int64, int64, string, string, string, string) error {
	return nil
}

type fakeMCPTool struct {
	mu    sync.Mutex
	calls int
	run   func(context.Context, string) (string, error)
}

func (f *fakeMCPTool) Info(context.Context) (*schema.ToolInfo, error) {
	return &schema.ToolInfo{Name: "fake"}, nil
}

func (f *fakeMCPTool) InvokableRun(ctx context.Context, argumentsInJSON string, _ ...tool.Option) (string, error) {
	f.mu.Lock()
	f.calls++
	run := f.run
	f.mu.Unlock()
	if run != nil {
		return run(ctx, argumentsInJSON)
	}
	return "ok", nil
}

func (f *fakeMCPTool) setRun(run func(context.Context, string) (string, error)) {
	f.mu.Lock()
	f.run = run
	f.mu.Unlock()
}

func (f *fakeMCPTool) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func runContext() context.Context {
	return tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9, Topic: "p2p_7_9"})
}

func newTestGuardedTool(limiter *callLimiter, inner tool.BaseTool) *guardedTool {
	return &guardedTool{
		inner: inner, guard: allowToolGuard{}, exposed: "mcp_1_fake",
		serverID: 1, serverName: "fixture", limiter: limiter,
	}
}

func requireTransient(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error")
	}
	class, retryable := port.Classify(err)
	if class != port.ClassTransientInfra || !retryable {
		t.Fatalf("want transient retryable error, got class=%s retryable=%v err=%v", class, retryable, err)
	}
}

func TestCallLimiterGlobalCap(t *testing.T) {
	limiter := newCallLimiter(2, 0, 0, 0, nil)
	base, cancelBase := context.WithTimeout(context.Background(), time.Second)
	defer cancelBase()

	first, err := limiter.acquire(base, 1, "one")
	if err != nil {
		t.Fatal(err)
	}
	defer first.Done(nil)
	second, err := limiter.acquire(base, 2, "two")
	if err != nil {
		t.Fatal(err)
	}
	defer second.Done(nil)

	waitCtx, cancel := context.WithTimeout(base, 25*time.Millisecond)
	_, err = limiter.acquire(waitCtx, 3, "three")
	cancel()
	requireTransient(t, err)

	first.Done(nil)
	third, err := limiter.acquire(base, 3, "three")
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	third.Done(nil)
}

func TestCallLimiterPerServerCap(t *testing.T) {
	limiter := newCallLimiter(0, 1, 0, 0, nil)
	base, cancelBase := context.WithTimeout(context.Background(), time.Second)
	defer cancelBase()

	first, err := limiter.acquire(base, 1, "one")
	if err != nil {
		t.Fatal(err)
	}
	defer first.Done(nil)

	waitCtx, cancel := context.WithTimeout(base, 25*time.Millisecond)
	_, err = limiter.acquire(waitCtx, 1, "one")
	cancel()
	requireTransient(t, err)

	other, err := limiter.acquire(base, 2, "two")
	if err != nil {
		t.Fatalf("other server blocked by per-server cap: %v", err)
	}
	other.Done(nil)

	first.Done(nil)
	again, err := limiter.acquire(base, 1, "one")
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	again.Done(nil)
}

func TestGuardedToolAcquireTimeoutIsTransient(t *testing.T) {
	limiter := newCallLimiter(1, 0, 0, 0, nil)
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	fake := &fakeMCPTool{run: func(context.Context, string) (string, error) {
		entered <- struct{}{}
		<-release
		return "ok", nil
	}}
	guarded := newTestGuardedTool(limiter, fake)

	first := make(chan error, 1)
	go func() {
		_, err := guarded.InvokableRun(runContext(), "{}")
		first <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("first call did not start")
	}

	ctx, cancel := context.WithTimeout(runContext(), 25*time.Millisecond)
	_, err := guarded.InvokableRun(ctx, "{}")
	cancel()
	requireTransient(t, err)

	close(release)
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("first call: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("first call did not finish")
	}
}

func TestGuardedToolWithoutLimiterStillRuns(t *testing.T) {
	fake := &fakeMCPTool{}
	guarded := newTestGuardedTool(nil, fake)
	out, err := guarded.InvokableRun(runContext(), "{}")
	if err != nil || out != "ok" {
		t.Fatalf("run without limiter: %q, %v", out, err)
	}
}

func TestCircuitOpensFastFailsAndRecovers(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1700000000, 0)}
	limiter := newCallLimiter(0, 0, 2, 10*time.Second, nil)
	limiter.now = clock.Now

	fake := &fakeMCPTool{run: func(context.Context, string) (string, error) {
		return "", errors.New("dial tcp 203.0.113.10:443: connect: connection refused")
	}}
	guarded := newTestGuardedTool(limiter, fake)
	ctx := runContext()

	for i := 0; i < 2; i++ {
		if _, err := guarded.InvokableRun(ctx, "{}"); err == nil {
			t.Fatalf("failure %d unexpectedly succeeded", i+1)
		}
	}
	if fake.count() != 2 {
		t.Fatalf("tool calls = %d, want 2", fake.count())
	}

	_, err := guarded.InvokableRun(ctx, "{}")
	requireTransient(t, err)
	if fake.count() != 2 {
		t.Fatalf("open circuit still invoked the tool: calls=%d", fake.count())
	}

	clock.Advance(11 * time.Second)
	fake.setRun(nil)
	out, err := guarded.InvokableRun(ctx, "{}")
	if err != nil || out != "ok" {
		t.Fatalf("probe after cooldown: %q, %v", out, err)
	}
	if fake.count() != 3 {
		t.Fatalf("probe calls = %d, want 3", fake.count())
	}

	if _, err := guarded.InvokableRun(ctx, "{}"); err != nil {
		t.Fatalf("closed circuit rejected call: %v", err)
	}
	if fake.count() != 4 {
		t.Fatalf("closed circuit calls = %d, want 4", fake.count())
	}
}

func TestCircuitHalfOpenAllowsSingleProbe(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1700000000, 0)}
	limiter := newCallLimiter(0, 0, 1, 10*time.Second, nil)
	limiter.now = clock.Now

	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	fake := &fakeMCPTool{run: func(context.Context, string) (string, error) {
		return "", errors.New("boom")
	}}
	guarded := newTestGuardedTool(limiter, fake)

	if _, err := guarded.InvokableRun(runContext(), "{}"); err == nil {
		t.Fatal("first failure unexpectedly succeeded")
	}
	clock.Advance(11 * time.Second)

	fake.setRun(func(context.Context, string) (string, error) {
		entered <- struct{}{}
		<-release
		return "ok", nil
	})
	probe := make(chan error, 1)
	go func() {
		_, err := guarded.InvokableRun(runContext(), "{}")
		probe <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("probe did not start")
	}

	ctx, cancel := context.WithTimeout(runContext(), 25*time.Millisecond)
	_, err := guarded.InvokableRun(ctx, "{}")
	cancel()
	requireTransient(t, err)
	if fake.count() != 2 {
		t.Fatalf("second call ran during half-open probe: calls=%d", fake.count())
	}

	close(release)
	select {
	case err := <-probe:
		if err != nil {
			t.Fatalf("probe: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("probe did not finish")
	}

	fake.setRun(nil)
	if _, err := guarded.InvokableRun(runContext(), "{}"); err != nil {
		t.Fatalf("closed circuit rejected call: %v", err)
	}
	if fake.count() != 3 {
		t.Fatalf("post-probe calls = %d, want 3", fake.count())
	}
}

func TestCircuitCountsTimeouts(t *testing.T) {
	limiter := newCallLimiter(0, 0, 1, time.Minute, nil)
	fake := &fakeMCPTool{run: func(ctx context.Context, _ string) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}}
	guarded := newTestGuardedTool(limiter, fake)

	ctx, cancel := context.WithTimeout(runContext(), 20*time.Millisecond)
	_, err := guarded.InvokableRun(ctx, "{}")
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got %v", err)
	}
	if fake.count() != 1 {
		t.Fatalf("tool calls = %d, want 1", fake.count())
	}

	_, err = guarded.InvokableRun(runContext(), "{}")
	requireTransient(t, err)
	if fake.count() != 1 {
		t.Fatalf("timeout did not open circuit: calls=%d", fake.count())
	}
}

func TestCircuitIgnoresAuthAndMalformedArguments(t *testing.T) {
	limiter := newCallLimiter(0, 0, 1, time.Minute, nil)
	fake := &fakeMCPTool{run: func(context.Context, string) (string, error) {
		return "", fmt.Errorf("failed to call mcp tool: %w", mcpgo.ErrInvalidParams)
	}}
	guarded := newTestGuardedTool(limiter, fake)
	ctx := runContext()

	for i := 0; i < 3; i++ {
		if _, err := guarded.InvokableRun(ctx, "{}"); err == nil {
			t.Fatalf("invalid arguments %d unexpectedly succeeded", i+1)
		}
	}
	if fake.count() != 3 {
		t.Fatalf("malformed arguments opened the circuit: calls=%d", fake.count())
	}

	fake.setRun(func(context.Context, string) (string, error) {
		return "", errors.New("401 unauthorized")
	})
	for i := 0; i < 2; i++ {
		if _, err := guarded.InvokableRun(ctx, "{}"); err == nil {
			t.Fatalf("auth failure %d unexpectedly succeeded", i+1)
		}
	}
	if fake.count() != 5 {
		t.Fatalf("auth failures opened the circuit: calls=%d", fake.count())
	}

	fake.setRun(nil)
	if _, err := guarded.InvokableRun(ctx, "{}"); err != nil {
		t.Fatalf("healthy call rejected: %v", err)
	}
	if fake.count() != 6 {
		t.Fatalf("healthy calls = %d, want 6", fake.count())
	}
}
