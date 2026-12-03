package tools

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"

	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"
)

type countingTool struct {
	calls  int
	result string
	err    error
}

func (t *countingTool) Info(context.Context) (*schema.ToolInfo, error) {
	return &schema.ToolInfo{Name: "send_message"}, nil
}

func (t *countingTool) InvokableRun(context.Context, string, ...tool.Option) (string, error) {
	t.calls++
	return t.result, t.err
}

type ledgerStoreStub struct {
	rows     map[string]*domain.ToolInvocation
	argsRows map[string]*domain.ToolInvocation
	marked   int
	complete int
	failed   int
}

func newLedgerStoreStub() *ledgerStoreStub {
	return &ledgerStoreStub{rows: map[string]*domain.ToolInvocation{}, argsRows: map[string]*domain.ToolInvocation{}}
}

func ledgerKey(runID uint64, toolCallID string) string {
	return fmt.Sprintf("%d\x00%s", runID, toolCallID)
}

func ledgerArgsKey(runID uint64, tool, argsHash string) string {
	return fmt.Sprintf("%d\x00%s\x00%s", runID, tool, argsHash)
}

func (s *ledgerStoreStub) BeginToolInvocation(_ context.Context, row *domain.ToolInvocation) (*domain.ToolInvocation, bool, error) {
	key := ledgerKey(row.RunID, row.ToolCallID)
	if existing, ok := s.rows[key]; ok {
		if existing.ArgsHash != "" && (existing.Tool != row.Tool || existing.ArgsHash != row.ArgsHash) {
			return nil, false, fmt.Errorf("tool call ID collision with different arguments")
		}
		copied := *existing
		return &copied, false, nil
	}
	argsKey := ledgerArgsKey(row.RunID, row.Tool, row.ArgsHash)
	if existing, ok := s.argsRows[argsKey]; ok {
		copied := *existing
		return &copied, false, nil
	}
	copied := *row
	s.rows[key] = &copied
	s.argsRows[argsKey] = &copied
	return &copied, true, nil
}

func (s *ledgerStoreStub) CompleteToolInvocation(_ context.Context, runID uint64, toolCallID, result string) error {
	row := s.rows[ledgerKey(runID, toolCallID)]
	if row == nil {
		return errors.New("missing")
	}
	row.Status = domain.ToolInvocationCompleted
	row.ResultSummary = result
	s.complete++
	return nil
}

func (s *ledgerStoreStub) FailToolInvocation(_ context.Context, runID uint64, toolCallID, code string) error {
	row := s.rows[ledgerKey(runID, toolCallID)]
	if row == nil {
		return errors.New("missing")
	}
	row.Status = domain.ToolInvocationFailed
	row.ErrorCode = code
	s.failed++
	return nil
}

func TestLedgerToolExecutesOncePerToolCall(t *testing.T) {
	store := newLedgerStoreStub()
	inner := &countingTool{result: `{"accepted":true}`}
	mark := func(context.Context, RunContext) error { store.marked++; return nil }
	wrapped := NewLedgerTool(inner, store, mark)
	ctx := WithRunContext(context.Background(), RunContext{RunID: 9, ToolCallID: "call-1", EventID: "evt-1", Topic: "p2p_1_2"})

	first, err := wrapped.InvokableRun(ctx, `{"content":"hi"}`)
	if err != nil || first != `{"accepted":true}` {
		t.Fatalf("first run: result=%q err=%v", first, err)
	}
	second, err := wrapped.InvokableRun(ctx, `{"content":"hi"}`)
	if err != nil || second != first {
		t.Fatalf("replay: result=%q err=%v", second, err)
	}
	if inner.calls != 1 {
		t.Fatalf("tool executed %d times, want 1", inner.calls)
	}
	if store.marked != 1 || store.complete != 1 {
		t.Fatalf("mark=%d complete=%d", store.marked, store.complete)
	}
}

func TestLedgerToolFailsClosedWhenOutcomeUnknown(t *testing.T) {
	store := newLedgerStoreStub()
	store.rows[ledgerKey(9, "call-1")] = &domain.ToolInvocation{
		RunID: 9, ToolCallID: "call-1", Status: domain.ToolInvocationStarted,
	}
	inner := &countingTool{result: "ok"}
	wrapped := NewLedgerTool(inner, store, nil)
	ctx := WithRunContext(context.Background(), RunContext{RunID: 9, ToolCallID: "call-1"})
	if _, err := wrapped.InvokableRun(ctx, `{}`); err == nil {
		t.Fatal("started call must fail closed")
	}
	if inner.calls != 0 {
		t.Fatalf("tool executed %d times, want 0", inner.calls)
	}
}

// TestLedgerToolMarksIntentBeforeInvocation verifies the run is marked as a
// side-effect risk before the tool can commit anything. A timeout after this
// point therefore cannot be retried automatically.
func TestLedgerToolMarksIntentBeforeInvocation(t *testing.T) {
	store := newLedgerStoreStub()
	markedBeforeCall := false
	// The tool observes whether the marker is already durable when it starts.
	// It must always be true.
	observed := false
	wrapped := NewLedgerTool(&observingTool{onRun: func() { observed = markedBeforeCall }}, store, func(context.Context, RunContext) error {
		markedBeforeCall = true
		return nil
	})
	ctx := WithRunContext(context.Background(), RunContext{RunID: 10, ToolCallID: "call-timeout"})
	if _, err := wrapped.InvokableRun(ctx, `{}`); err == nil {
		t.Fatal("timed-out write must return an error")
	}
	if !observed {
		t.Fatal("side-effect marker must be durable before the tool runs")
	}
	if store.failed != 1 {
		t.Fatalf("failed ledger rows = %d, want 1", store.failed)
	}
}

// TestLedgerToolFailsClosedWhenAttemptIsInactive verifies a canceled run that
// lost its attempt fence cannot reach the wrapped tool.
func TestLedgerToolFailsClosedWhenAttemptIsInactive(t *testing.T) {
	store := newLedgerStoreStub()
	inner := &countingTool{result: "ok"}
	wrapped := NewLedgerTool(inner, store, func(context.Context, RunContext) error {
		return domain.ErrRunState
	})
	ctx := WithRunContext(context.Background(), RunContext{RunID: 11, ToolCallID: "call-canceled", AttemptID: "stale"})
	if _, err := wrapped.InvokableRun(ctx, `{}`); err == nil {
		t.Fatal("inactive attempt must fail closed")
	}
	if inner.calls != 0 {
		t.Fatalf("tool executed %d times, want 0", inner.calls)
	}
}

type observingTool struct {
	onRun func()
}

func (t *observingTool) Info(context.Context) (*schema.ToolInfo, error) {
	return &schema.ToolInfo{Name: "send_message"}, nil
}

func (t *observingTool) InvokableRun(context.Context, string, ...tool.Option) (string, error) {
	if t.onRun != nil {
		t.onRun()
	}
	return "", context.DeadlineExceeded
}

func TestLedgerToolReplaysCachedFailure(t *testing.T) {
	store := newLedgerStoreStub()
	store.rows[ledgerKey(9, "call-1")] = &domain.ToolInvocation{
		RunID: 9, ToolCallID: "call-1", Status: domain.ToolInvocationFailed, ErrorCode: "tool_error",
	}
	inner := &countingTool{result: "ok"}
	wrapped := NewLedgerTool(inner, store, nil)
	ctx := WithRunContext(context.Background(), RunContext{RunID: 9, ToolCallID: "call-1"})
	if _, err := wrapped.InvokableRun(ctx, `{}`); err == nil {
		t.Fatal("failed call must not execute again")
	}
	if inner.calls != 0 {
		t.Fatalf("tool executed %d times, want 0", inner.calls)
	}
}

// TestLedgerToolDedupesSemanticArgsAcrossCallIDs verifies the durable key is
// the semantic call (run, tool, args), so a retry with a new model call ID
// cannot execute the side effect twice.
func TestLedgerToolDedupesSemanticArgsAcrossCallIDs(t *testing.T) {
	store := newLedgerStoreStub()
	inner := &countingTool{result: `{"accepted":true}`}
	wrapped := NewLedgerTool(inner, store, nil)

	firstCtx := WithRunContext(context.Background(), RunContext{RunID: 21, ToolCallID: "call-1"})
	first, err := wrapped.InvokableRun(firstCtx, `{"content":"hello"}`)
	if err != nil || first != `{"accepted":true}` {
		t.Fatalf("first run: result=%q err=%v", first, err)
	}
	secondCtx := WithRunContext(context.Background(), RunContext{RunID: 21, ToolCallID: "call-2"})
	second, err := wrapped.InvokableRun(secondCtx, `{"content":"hello"}`)
	if err != nil || second != first {
		t.Fatalf("semantic replay: result=%q err=%v", second, err)
	}
	if inner.calls != 1 {
		t.Fatalf("tool executed %d times, want 1", inner.calls)
	}
}

func TestLedgerToolFailsClosedWhenCallIDReusedWithDifferentArgs(t *testing.T) {
	store := newLedgerStoreStub()
	inner := &countingTool{result: "ok"}
	wrapped := NewLedgerTool(inner, store, nil)
	ctx := WithRunContext(context.Background(), RunContext{RunID: 22, ToolCallID: "call-1"})
	if _, err := wrapped.InvokableRun(ctx, `{"content":"first"}`); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if _, err := wrapped.InvokableRun(ctx, `{"content":"different"}`); err == nil {
		t.Fatal("reusing a call ID with different arguments must fail closed")
	}
	if inner.calls != 1 {
		t.Fatalf("tool executed %d times, want 1", inner.calls)
	}
}
