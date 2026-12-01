package realtime

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

type batchRecordingTransport struct {
	mu    sync.Mutex
	calls [][]RunEvent
}

func (t *batchRecordingTransport) PushRunEventsToUser(_ context.Context, _ int64, events []RunEvent) (int32, error) {
	copied := append([]RunEvent(nil), events...)
	t.mu.Lock()
	t.calls = append(t.calls, copied)
	t.mu.Unlock()
	return int32(len(events)), nil
}

func (t *batchRecordingTransport) snapshot() [][]RunEvent {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([][]RunEvent, len(t.calls))
	for i, call := range t.calls {
		out[i] = append([]RunEvent(nil), call...)
	}
	return out
}

func (t *batchRecordingTransport) flattened() []RunEvent {
	var out []RunEvent
	for _, call := range t.snapshot() {
		out = append(out, call...)
	}
	return out
}

func TestRunEventBatcherFlushesBufferedDeltasAfterInterval(t *testing.T) {
	transport := &batchRecordingTransport{}
	b := NewRunEventBatcher(transport, RunEventBatcherConfig{FlushInterval: 10 * time.Millisecond, MaxEvents: 64, MaxBytes: 1 << 20}, nil)
	defer b.Close()

	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 1, Seq: uint64(i), Type: RunDelta, Delta: "x"}}); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(transport.snapshot()); got != 0 {
		t.Fatalf("deltas were sent before the flush interval: %d calls", got)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if calls := transport.snapshot(); len(calls) == 1 {
			if len(calls[0]) != 3 {
				t.Fatalf("batch has %d events, want 3", len(calls[0]))
			}
			for i, event := range calls[0] {
				if event.Seq != uint64(i+1) {
					t.Fatalf("event %d seq = %d, want %d", i, event.Seq, i+1)
				}
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for the delta flush: %+v", transport.snapshot())
}

func TestRunEventBatcherTerminalFlushesImmediately(t *testing.T) {
	transport := &batchRecordingTransport{}
	b := NewRunEventBatcher(transport, RunEventBatcherConfig{FlushInterval: time.Hour, MaxEvents: 64, MaxBytes: 1 << 20}, nil)
	defer b.Close()

	ctx := context.Background()
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 2, Seq: 1, Type: RunDelta, Delta: "par"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 2, Seq: 2, Type: RunCompleted}}); err != nil {
		t.Fatal(err)
	}

	calls := transport.snapshot()
	if len(calls) != 1 {
		t.Fatalf("terminal did not flush inline: %d calls", len(calls))
	}
	if len(calls[0]) != 2 || calls[0][0].Type != RunDelta || calls[0][1].Type != RunCompleted {
		t.Fatalf("inline batch = %+v, want delta then completed", calls[0])
	}
}

func TestRunEventBatcherHeartbeatFlushesImmediately(t *testing.T) {
	transport := &batchRecordingTransport{}
	b := NewRunEventBatcher(transport, RunEventBatcherConfig{FlushInterval: time.Hour, MaxEvents: 64, MaxBytes: 1 << 20}, nil)
	defer b.Close()

	if _, err := b.PushRunEventsToUser(context.Background(), 7, []RunEvent{{RunID: 3, Type: RunHeartbeat}}); err != nil {
		t.Fatal(err)
	}
	calls := transport.snapshot()
	if len(calls) != 1 || len(calls[0]) != 1 || calls[0][0].Type != RunHeartbeat {
		t.Fatalf("heartbeat was buffered: %+v", calls)
	}
}

func TestRunEventBatcherSplitsAtMaxEvents(t *testing.T) {
	transport := &batchRecordingTransport{}
	b := NewRunEventBatcher(transport, RunEventBatcherConfig{FlushInterval: time.Hour, MaxEvents: 4, MaxBytes: 1 << 20}, nil)
	defer b.Close()

	events := make([]RunEvent, 10)
	for i := range events {
		events[i] = RunEvent{RunID: 4, Seq: uint64(i + 1), Type: RunToolStarted, Tool: "search_messages"}
	}
	if _, err := b.PushRunEventsToUser(context.Background(), 7, events); err != nil {
		t.Fatal(err)
	}

	calls := transport.snapshot()
	if len(calls) != 3 {
		t.Fatalf("got %d calls, want 3 (4+4+2): %+v", len(calls), calls)
	}
	want := []int{4, 4, 2}
	for i, call := range calls {
		if len(call) != want[i] {
			t.Fatalf("call %d has %d events, want %d", i, len(call), want[i])
		}
	}
	flat := transport.flattened()
	if len(flat) != 10 {
		t.Fatalf("delivered %d events, want 10", len(flat))
	}
	for i, event := range flat {
		if event.Seq != uint64(i+1) {
			t.Fatalf("event %d seq = %d, want %d", i, event.Seq, i+1)
		}
	}
}

func TestRunEventBatcherSplitsAtMaxBytes(t *testing.T) {
	transport := &batchRecordingTransport{}
	b := NewRunEventBatcher(transport, RunEventBatcherConfig{FlushInterval: time.Hour, MaxEvents: 64, MaxBytes: 1024}, nil)
	defer b.Close()

	events := make([]RunEvent, 10)
	for i := range events {
		events[i] = RunEvent{
			RunID: 5, Seq: uint64(i + 1), Type: RunToolStarted,
			Summary: strings.Repeat("x", 300),
		}
	}
	if _, err := b.PushRunEventsToUser(context.Background(), 7, events); err != nil {
		t.Fatal(err)
	}

	calls := transport.snapshot()
	if len(calls) < 2 {
		t.Fatalf("expected byte-based splitting, got %d call(s)", len(calls))
	}
	total := 0
	for _, call := range calls {
		size := 0
		for _, event := range call {
			size += runEventSize(event)
		}
		if size > 1024 {
			t.Fatalf("batch uses %d estimated bytes, limit 1024", size)
		}
		total += len(call)
	}
	if total != len(events) {
		t.Fatalf("delivered %d events, want %d", total, len(events))
	}
}

func TestRunEventBatcherDropsTransientDeltaOverBudget(t *testing.T) {
	transport := &batchRecordingTransport{}
	b := NewRunEventBatcher(transport, RunEventBatcherConfig{FlushInterval: time.Hour, MaxEvents: 2, MaxBytes: 1 << 20}, nil)
	defer b.Close()

	ctx := context.Background()
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 1, Seq: 1, Type: RunDelta, Delta: "a"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 2, Seq: 1, Type: RunDelta, Delta: "b"}}); err != nil {
		t.Fatal(err)
	}
	// The queue is full and the tail belongs to a different run, so the
	// transient delta is dropped instead of breaking per-run order.
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 3, Seq: 1, Type: RunDelta, Delta: "dropped"}}); err != nil {
		t.Fatal(err)
	}
	if got := b.Dropped(); got != 1 {
		t.Fatalf("dropped = %d, want 1", got)
	}
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 3, Seq: 2, Type: RunCompleted}}); err != nil {
		t.Fatal(err)
	}

	flat := transport.flattened()
	if len(flat) != 3 {
		t.Fatalf("delivered %d events, want 2 deltas + terminal: %+v", len(flat), flat)
	}
	if flat[0].RunID != 1 || flat[1].RunID != 2 || flat[2].RunID != 3 || flat[2].Type != RunCompleted {
		t.Fatalf("unexpected batch: %+v", flat)
	}
}

func TestRunEventBatcherCoalescesDeltaOverBudget(t *testing.T) {
	transport := &batchRecordingTransport{}
	b := NewRunEventBatcher(transport, RunEventBatcherConfig{FlushInterval: time.Hour, MaxEvents: 2, MaxBytes: 1 << 20}, nil)
	defer b.Close()

	ctx := context.Background()
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 1, Seq: 1, Type: RunDelta, Delta: "a"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 2, Seq: 1, Type: RunDelta, Delta: "b"}}); err != nil {
		t.Fatal(err)
	}
	// Same-run tail delta: coalesce instead of dropping.
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 2, Seq: 2, Type: RunDelta, Delta: "c"}}); err != nil {
		t.Fatal(err)
	}
	if got := b.Dropped(); got != 0 {
		t.Fatalf("dropped = %d, want 0 after coalescing", got)
	}
	if _, err := b.PushRunEventsToUser(ctx, 7, []RunEvent{{RunID: 2, Seq: 3, Type: RunCompleted}}); err != nil {
		t.Fatal(err)
	}

	flat := transport.flattened()
	if len(flat) != 3 {
		t.Fatalf("delivered %d events: %+v", len(flat), flat)
	}
	if flat[1].RunID != 2 || flat[1].Delta != "bc" {
		t.Fatalf("coalesced delta = %+v, want run 2 delta bc", flat[1])
	}
}

func TestRunEventBatcherCloseFlushesPendingEvents(t *testing.T) {
	transport := &batchRecordingTransport{}
	b := NewRunEventBatcher(transport, RunEventBatcherConfig{FlushInterval: time.Hour, MaxEvents: 64, MaxBytes: 1 << 20}, nil)

	if _, err := b.PushRunEventsToUser(context.Background(), 9, []RunEvent{{RunID: 8, Seq: 1, Type: RunDelta, Delta: "x"}}); err != nil {
		t.Fatal(err)
	}
	b.Close()

	flat := transport.flattened()
	if len(flat) != 1 || flat[0].RunID != 8 {
		t.Fatalf("Close did not flush: %+v", flat)
	}
	if _, err := b.PushRunEventsToUser(context.Background(), 9, []RunEvent{{RunID: 8, Seq: 2, Type: RunCompleted}}); err != ErrRunEventBatcherClosed {
		t.Fatalf("push after Close error = %v, want ErrRunEventBatcherClosed", err)
	}
}
