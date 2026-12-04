package realtime

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type recordingTransport struct {
	mu        sync.Mutex
	delivered map[int64][]RunEvent
}

func (t *recordingTransport) PushRunEventsToUser(_ context.Context, userID int64, events []RunEvent) (int32, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.delivered == nil {
		t.delivered = map[int64][]RunEvent{}
	}
	t.delivered[userID] = append(t.delivered[userID], events...)
	return int32(len(events)), nil
}

func TestRunBroadcasterSequencesAndKeepsDurableSteps(t *testing.T) {
	store := NewMemoryRunEventStore()
	transport := &recordingTransport{}
	var steps []RunEvent
	broadcaster := NewRunBroadcaster(store, transport, func(_ context.Context, event RunEvent) error {
		steps = append(steps, event)
		return nil
	}, nil)

	ctx := context.Background()
	for _, eventType := range []RunEventType{RunStarted, RunDelta, RunToolStarted, RunCompleted} {
		event := RunEvent{RunID: 9, Type: eventType, Topic: "p2p_1_2", Delta: "x"}
		if err := broadcaster.Publish(ctx, event, []int64{1, 2, 2}); err != nil {
			t.Fatal(err)
		}
	}
	events, err := store.Since(ctx, 9, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 4 {
		t.Fatalf("expected four buffered events, got %d", len(events))
	}
	for i, event := range events {
		if event.Seq != uint64(i+1) {
			t.Fatalf("sequence not monotonic: %+v", events)
		}
	}
	if len(steps) != 3 {
		t.Fatalf("delta should not be durable, got steps=%+v", steps)
	}
	if len(transport.delivered[1]) != 4 || len(transport.delivered[2]) != 4 {
		t.Fatalf("recipients not fanned out: %+v", transport.delivered)
	}
}

func TestRunBroadcasterFallsBackWhenStoreFails(t *testing.T) {
	transport := &recordingTransport{}
	broadcaster := NewRunBroadcaster(nil, transport, nil, nil)
	if err := broadcaster.Publish(context.Background(), RunEvent{RunID: 3, Type: RunStarted}, []int64{7}); err != nil {
		t.Fatal(err)
	}
	if got := transport.delivered[7][0].Seq; got == 0 {
		t.Fatalf("expected local fallback sequence, got %d", got)
	}
}

func TestRunBroadcasterFallbackContinuesStoreSequence(t *testing.T) {
	store := NewMemoryRunEventStore()
	transport := &recordingTransport{}
	broadcaster := NewRunBroadcaster(store, transport, nil, nil)
	ctx := context.Background()
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 4, Type: RunStarted}, []int64{7}); err != nil {
		t.Fatal(err)
	}
	// Simulate Redis going away after the run already used seq 1.
	broadcaster.Store = nil
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 4, Type: RunDelta, Delta: "x"}, []int64{7}); err != nil {
		t.Fatal(err)
	}
	if got := transport.delivered[7][1].Seq; got != 2 {
		t.Fatalf("fallback seq = %d, want 2 (must not reuse seq 1)", got)
	}
}

// TestRunBroadcasterHeartbeatDoesNotConsumeSequence locks down that heartbeats
// are liveness only: they are delivered without touching the replay store and
// do not advance the sequence used by the next durable event.
func TestRunBroadcasterHeartbeatDoesNotConsumeSequence(t *testing.T) {
	store := NewMemoryRunEventStore()
	transport := &recordingTransport{}
	broadcaster := NewRunBroadcaster(store, transport, nil, nil)
	ctx := context.Background()
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 5, Type: RunStarted}, []int64{7}); err != nil {
		t.Fatal(err)
	}
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 5, Type: RunHeartbeat}, []int64{7}); err != nil {
		t.Fatal(err)
	}
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 5, Type: RunCompleted}, []int64{7}); err != nil {
		t.Fatal(err)
	}

	events, err := store.Since(ctx, 5, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("heartbeat was persisted: %+v", events)
	}
	if events[0].Seq != 1 || events[1].Seq != 2 {
		t.Fatalf("durable seqs = %d,%d, want 1,2", events[0].Seq, events[1].Seq)
	}
	delivered := transport.delivered[7]
	if len(delivered) != 3 {
		t.Fatalf("delivered %d events, want started+heartbeat+completed", len(delivered))
	}
	if delivered[1].Type != RunHeartbeat || delivered[1].Seq != 0 {
		t.Fatalf("heartbeat seq = %d, want 0", delivered[1].Seq)
	}
	if delivered[2].Seq != 2 {
		t.Fatalf("completed seq = %d, want 2 (heartbeat must not consume a seq)", delivered[2].Seq)
	}
}

func TestRunBroadcasterFanout100Recipients(t *testing.T) {
	store := NewMemoryRunEventStore()
	transport := &recordingTransport{}
	broadcaster := NewRunBroadcaster(store, transport, nil, nil)
	recipients := make([]int64, 0, 100)
	for i := int64(1); i <= 100; i++ {
		recipients = append(recipients, i)
	}
	ctx := context.Background()
	const events = 100
	for i := 0; i < events; i++ {
		if err := broadcaster.Publish(ctx, RunEvent{RunID: 42, Type: RunDelta, Topic: "grp_fanout", Delta: "x"}, recipients); err != nil {
			t.Fatal(err)
		}
	}
	for _, userID := range recipients {
		if got := len(transport.delivered[userID]); got != events {
			t.Fatalf("user %d received %d events, want %d", userID, got, events)
		}
		last := transport.delivered[userID][events-1]
		if last.Seq != events {
			t.Fatalf("user %d last seq = %d, want %d", userID, last.Seq, events)
		}
	}
}

func TestRunBroadcasterDropsDeltaAfterTerminal(t *testing.T) {
	store := NewMemoryRunEventStore()
	transport := &recordingTransport{}
	broadcaster := NewRunBroadcaster(store, transport, nil, nil)
	broadcaster.DeltaFlushInterval = 20 * time.Millisecond
	defer broadcaster.Close()
	ctx := context.Background()

	if err := broadcaster.Publish(ctx, RunEvent{RunID: 21, Type: RunStarted, Topic: "p2p_1_2"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 21, Type: RunCompleted, Topic: "p2p_1_2"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 21, Type: RunDelta, Topic: "p2p_1_2", Delta: "late"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	transport.mu.Lock()
	events := append([]RunEvent(nil), transport.delivered[1]...)
	transport.mu.Unlock()
	if len(events) != 2 {
		t.Fatalf("late delta leaked after terminal: %+v", events)
	}
	if events[len(events)-1].Type != RunCompleted {
		t.Fatalf("last event = %+v, want completed", events[len(events)-1])
	}
}

type flakyTransport struct {
	mu        sync.Mutex
	failNext  bool
	delivered []RunEvent
}

func (t *flakyTransport) PushRunEventsToUser(_ context.Context, _ int64, events []RunEvent) (int32, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failNext {
		t.failNext = false
		return 0, errors.New("transport unavailable")
	}
	t.delivered = append(t.delivered, events...)
	return int32(len(events)), nil
}

func TestRunBroadcasterRetriesTerminalAfterPublishFailure(t *testing.T) {
	store := NewMemoryRunEventStore()
	transport := &flakyTransport{}
	broadcaster := NewRunBroadcaster(store, transport, nil, nil)
	defer broadcaster.Close()
	ctx := context.Background()

	if err := broadcaster.Publish(ctx, RunEvent{RunID: 41, Type: RunStarted, Topic: "p2p_1_2"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	transport.mu.Lock()
	transport.failNext = true
	transport.mu.Unlock()
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 41, Type: RunFailed, Topic: "p2p_1_2"}, []int64{1}); err == nil {
		t.Fatal("failed transport must return an error for a terminal event")
	}
	// The failed terminal must not close the stream; the claim-lease retry has
	// to be able to publish it.
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 41, Type: RunFailed, Topic: "p2p_1_2"}, []int64{1}); err != nil {
		t.Fatalf("retry terminal: %v", err)
	}
	transport.mu.Lock()
	delivered := append([]RunEvent(nil), transport.delivered...)
	transport.mu.Unlock()
	if len(delivered) == 0 || delivered[len(delivered)-1].Type != RunFailed {
		t.Fatalf("terminal retry was not delivered: %+v", delivered)
	}
}

type blockingTransport struct {
	started chan struct{}
	release chan struct{}
}

func (t *blockingTransport) PushRunEventsToUser(ctx context.Context, _ int64, _ []RunEvent) (int32, error) {
	close(t.started)
	select {
	case <-t.release:
		return 1, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestRunBroadcasterCloseWaitsForTerminalPublish(t *testing.T) {
	transport := &blockingTransport{started: make(chan struct{}), release: make(chan struct{})}
	broadcaster := NewRunBroadcaster(NewMemoryRunEventStore(), transport, nil, nil)
	publishDone := make(chan error, 1)
	go func() {
		publishDone <- broadcaster.Publish(context.Background(), RunEvent{RunID: 61, Type: RunCompleted}, []int64{1})
	}()
	select {
	case <-transport.started:
	case <-time.After(2 * time.Second):
		t.Fatal("terminal publish never reached the transport")
	}
	closeDone := make(chan struct{})
	go func() {
		broadcaster.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close returned while a terminal publish was in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(transport.release)
	if err := <-publishDone; err != nil {
		t.Fatalf("terminal publish: %v", err)
	}
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not finish after the terminal publish")
	}
}

func TestRunBroadcasterTerminalAfterCloseReturnsError(t *testing.T) {
	broadcaster := NewRunBroadcaster(NewMemoryRunEventStore(), &recordingTransport{}, nil, nil)
	broadcaster.Close()
	if err := broadcaster.Publish(context.Background(), RunEvent{RunID: 51, Type: RunCompleted}, []int64{1}); !errors.Is(err, ErrBroadcasterClosed) {
		t.Fatalf("terminal after close err=%v, want ErrBroadcasterClosed", err)
	}
}

func TestRunBroadcasterReopensForManualRetry(t *testing.T) {
	store := NewMemoryRunEventStore()
	transport := &recordingTransport{}
	broadcaster := NewRunBroadcaster(store, transport, nil, nil)
	defer broadcaster.Close()
	ctx := context.Background()

	if err := broadcaster.Publish(ctx, RunEvent{RunID: 31, Type: RunStarted, Topic: "p2p_1_2"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 31, Type: RunFailed, Topic: "p2p_1_2"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	// A manual retry starts the same run ID again.
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 31, Type: RunStarted, Topic: "p2p_1_2"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 31, Type: RunCompleted, Topic: "p2p_1_2"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	events, err := store.Since(ctx, 31, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 4 || events[3].Type != RunCompleted {
		t.Fatalf("retry events = %+v, want started/failed/started/completed", events)
	}
}

func TestRunBroadcasterCoalescesDeltasAndFlushesBeforeTerminal(t *testing.T) {
	store := NewMemoryRunEventStore()
	transport := &recordingTransport{}
	broadcaster := NewRunBroadcaster(store, transport, nil, nil)
	broadcaster.DeltaFlushInterval = 20 * time.Millisecond
	defer broadcaster.Close()
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		if err := broadcaster.Publish(ctx, RunEvent{RunID: 11, Type: RunDelta, Topic: "p2p_1_2", Delta: "x"}, []int64{1}); err != nil {
			t.Fatal(err)
		}
	}
	// A terminal event must flush the pending delta first, not lose or reorder it.
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 11, Type: RunCompleted, Topic: "p2p_1_2"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	transport.mu.Lock()
	events := append([]RunEvent(nil), transport.delivered[1]...)
	transport.mu.Unlock()
	if len(events) != 2 {
		t.Fatalf("delivered %d events, want coalesced delta + completed: %+v", len(events), events)
	}
	if events[0].Type != RunDelta || events[0].Delta != "xxxxxxxxxx" || events[0].Seq != 1 {
		t.Fatalf("coalesced delta = %+v", events[0])
	}
	if events[1].Type != RunCompleted || events[1].Seq != 2 {
		t.Fatalf("terminal event = %+v", events[1])
	}

	// A lone delta is flushed by the timer.
	if err := broadcaster.Publish(ctx, RunEvent{RunID: 12, Type: RunDelta, Topic: "p2p_1_2", Delta: "y"}, []int64{1}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	transport.mu.Lock()
	late := transport.delivered[1]
	transport.mu.Unlock()
	if len(late) != 3 || late[2].Delta != "y" {
		t.Fatalf("timer flush = %+v", late)
	}
}
