package audit

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type fakeStore struct {
	recordErr   error
	enqueueErr  error
	recordCalls int
	lastAttempt Event
	recorded    []Event
	enqueued    []Event
	items       []AuditOutboxItem
}

func (f *fakeStore) RecordAuditEvent(_ context.Context, event Event) error {
	f.recordCalls++
	f.lastAttempt = event
	if f.recordErr != nil {
		return f.recordErr
	}
	f.recorded = append(f.recorded, event)
	return nil
}

func (f *fakeStore) ListAuditEvents(context.Context, Filter, int, int) ([]Event, int64, error) {
	return nil, 0, nil
}

func (f *fakeStore) GetAuditEvent(context.Context, uint64) (*Event, error) {
	return nil, nil
}

func (f *fakeStore) EnqueueAuditOutbox(_ context.Context, event Event) error {
	if f.enqueueErr != nil {
		return f.enqueueErr
	}
	f.enqueued = append(f.enqueued, event)
	return nil
}

func (f *fakeStore) ClaimAuditOutbox(context.Context, int) ([]AuditOutboxItem, error) {
	return f.items, nil
}

func (f *fakeStore) CompleteAuditOutbox(context.Context, int64) error { return nil }

func (f *fakeStore) FailAuditOutbox(context.Context, int64, error, time.Time) error { return nil }

func (f *fakeStore) AuditOutboxStats(context.Context) (int64, int64, time.Duration, error) {
	return 0, 0, 0, nil
}

func TestRecordOrEnqueueFallsBackToPreparedEvent(t *testing.T) {
	store := &fakeStore{recordErr: errors.New("audit insert failed")}
	svc := NewService(store)
	if svc.Outbox == nil {
		t.Fatal("NewService did not detect the outbox implementation")
	}
	ctx := WithRequestMeta(context.Background(), RequestMeta{
		RequestID: "req-1", TraceID: "trace-1", IP: "127.0.0.1", UserAgent: "test-agent",
	})
	event := Event{
		ActorUserID: 7, Action: "agent.publish", ResourceType: "agent",
		ResourceID: strings.Repeat("x", 200),
		After:      map[string]any{"instructionSha256": "abc"},
	}
	if err := svc.RecordOrEnqueue(ctx, event); err != nil {
		t.Fatalf("RecordOrEnqueue: %v", err)
	}
	if store.recordCalls != 3 {
		t.Fatalf("expected 3 synchronous attempts, got %d", store.recordCalls)
	}
	if len(store.enqueued) != 1 {
		t.Fatalf("expected one outbox row, got %d", len(store.enqueued))
	}
	got := store.enqueued[0]
	if got.RequestID != "req-1" || got.TraceID != "trace-1" || got.IP != "127.0.0.1" || got.UserAgent != "test-agent" {
		t.Fatalf("request metadata not enriched: %+v", got)
	}
	if got.Outcome != "success" {
		t.Fatalf("outcome not defaulted: %q", got.Outcome)
	}
	if len(got.ResourceID) != 160 {
		t.Fatalf("resource id not truncated: len=%d", len(got.ResourceID))
	}
	if got.CreatedAt.IsZero() || got.CreatedAt.Nanosecond()%1000 != 0 {
		t.Fatalf("created_at not normalized to microseconds: %v", got.CreatedAt)
	}
	if !got.CreatedAt.Equal(store.lastAttempt.CreatedAt) {
		t.Fatalf("outbox payload lost the direct attempt identity: direct=%v outbox=%v",
			store.lastAttempt.CreatedAt, got.CreatedAt)
	}
	if got.After["instructionSha256"] != "abc" {
		t.Fatalf("redacted details not preserved: %+v", got.After)
	}
}

func TestRecordOrEnqueueCombinesBothFailures(t *testing.T) {
	recordErr := errors.New("record failed")
	enqueueErr := errors.New("enqueue failed")
	store := &fakeStore{recordErr: recordErr, enqueueErr: enqueueErr}
	svc := NewService(store)
	err := svc.RecordOrEnqueue(context.Background(), Event{Action: "agent.delete"})
	if err == nil {
		t.Fatal("expected an error when both paths fail")
	}
	if !errors.Is(err, recordErr) || !errors.Is(err, enqueueErr) {
		t.Fatalf("combined error does not wrap both causes: %v", err)
	}
}

func TestRecordStillReturnsSynchronousFailure(t *testing.T) {
	recordErr := errors.New("record failed")
	store := &fakeStore{recordErr: recordErr}
	svc := NewService(store)
	if err := svc.Record(context.Background(), Event{Action: "agent.create"}); !errors.Is(err, recordErr) {
		t.Fatalf("Record error = %v, want %v", err, recordErr)
	}
	if len(store.enqueued) != 0 {
		t.Fatalf("Record must not write the outbox, got %d rows", len(store.enqueued))
	}
}

func TestRecordBestEffortSwallowsFailures(t *testing.T) {
	store := &fakeStore{
		recordErr:  errors.New("record failed"),
		enqueueErr: errors.New("enqueue failed"),
	}
	svc := NewService(store)
	svc.RecordBestEffort(context.Background(), Event{Action: "agent.share"})
	if store.recordCalls != 3 {
		t.Fatalf("expected synchronous attempts, got %d", store.recordCalls)
	}
}

func TestRecordOrEnqueueNilServiceIsNoop(t *testing.T) {
	var svc *Service
	if err := svc.RecordOrEnqueue(context.Background(), Event{Action: "x"}); err != nil {
		t.Fatalf("nil service: %v", err)
	}
	svc.RecordBestEffort(context.Background(), Event{Action: "x"})
}

func TestOutboxBackoffIsBounded(t *testing.T) {
	if got := outboxBackoff(0); got != time.Second {
		t.Fatalf("attempt 0 backoff = %v", got)
	}
	if got := outboxBackoff(1); got != time.Second {
		t.Fatalf("attempt 1 backoff = %v", got)
	}
	if got := outboxBackoff(3); got != 4*time.Second {
		t.Fatalf("attempt 3 backoff = %v", got)
	}
	if got := outboxBackoff(100); got != relayBackoffMax {
		t.Fatalf("attempt 100 backoff = %v, want %v", got, relayBackoffMax)
	}
}
