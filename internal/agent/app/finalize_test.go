package app

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/realtime"
)

type recordingEventSink struct {
	events []realtime.RunEvent
}

func (s *recordingEventSink) Publish(_ context.Context, event realtime.RunEvent, _ []int64) error {
	s.events = append(s.events, event)
	return nil
}

type claimingFakeRunStore struct {
	fakeRunStore
	claimed atomic.Bool
}

func (s *claimingFakeRunStore) ClaimTerminalEvent(context.Context, uint64) (bool, error) {
	return s.claimed.CompareAndSwap(false, true), nil
}

func TestFinalizerTerminalEventIsClaimedOnce(t *testing.T) {
	store := &claimingFakeRunStore{fakeRunStore: fakeRunStore{failStatus: domain.RunFailed}}
	sink := &recordingEventSink{}
	run := &domain.AgentRun{ID: 1, AttemptID: "attempt-1", ActorUserID: 7, Topic: "p2p_1_2"}
	failure := domain.Failure{Class: "model_error", Code: "model_error"}

	first := &RunFinalizer{Store: store, Stream: sink}
	if err := first.Fail(context.Background(), run, failure, nil); err != nil {
		t.Fatalf("first fail: %v", err)
	}
	second := &RunFinalizer{Store: store, Stream: sink}
	if err := second.Fail(context.Background(), run, failure, nil); err != nil {
		t.Fatalf("second fail: %v", err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("terminal events=%d want 1 across finalizers", len(sink.events))
	}
}

func TestFinalizerFailEmitsOnlyForTerminalStatus(t *testing.T) {
	failure := domain.Failure{Class: "transient_infra", Code: "infra_unavailable", Retryable: true}

	queuedStore := &fakeRunStore{failStatus: domain.RunQueued}
	queuedSink := &recordingEventSink{}
	finalizer := &RunFinalizer{Store: queuedStore, Stream: queuedSink, MaxAttempts: 5}
	run := &domain.AgentRun{ID: 1, AttemptID: "attempt-1", ActorUserID: 7, Topic: "p2p_1_2"}
	if err := finalizer.Fail(context.Background(), run, failure, nil); err != nil {
		t.Fatalf("fail queued: %v", err)
	}
	if len(queuedSink.events) != 0 {
		t.Fatalf("queued failure emitted %d terminal events, want 0", len(queuedSink.events))
	}

	failedStore := &fakeRunStore{failStatus: domain.RunFailed}
	failedSink := &recordingEventSink{}
	finalizer = &RunFinalizer{Store: failedStore, Stream: failedSink, MaxAttempts: 5}
	if err := finalizer.Fail(context.Background(), run, failure, nil); err != nil {
		t.Fatalf("fail terminal: %v", err)
	}
	if len(failedSink.events) != 1 || failedSink.events[0].Type != realtime.RunFailed {
		t.Fatalf("terminal failure events=%+v, want one RunFailed", failedSink.events)
	}
}
