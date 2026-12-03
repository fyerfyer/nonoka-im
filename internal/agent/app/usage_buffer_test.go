package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

type usageBufferStoreStub struct {
	mu      sync.Mutex
	batches [][]domain.UsageDelta
	err     error
}

func (s *usageBufferStoreStub) AddUsageDeltas(_ context.Context, deltas []domain.UsageDelta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	copied := append([]domain.UsageDelta(nil), deltas...)
	s.batches = append(s.batches, copied)
	return nil
}

func (s *usageBufferStoreStub) snapshot() [][]domain.UsageDelta {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]domain.UsageDelta, len(s.batches))
	copy(out, s.batches)
	return out
}

func TestUsageBufferAggregatesAndFlushes(t *testing.T) {
	store := &usageBufferStoreStub{}
	buffer := NewUsageBuffer(store, UsageBufferConfig{FlushInterval: time.Hour})
	day := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		if err := buffer.Add(context.Background(), domain.UsageDelta{
			Day: day, Scope: domain.QuotaScopeAgent, ScopeKey: "7", InputTokens: 10, OutputTokens: 2, CostUSD: 0.1,
		}); err != nil {
			t.Fatalf("add: %v", err)
		}
	}
	if got := buffer.Pending(day, domain.QuotaScopeAgent, "7"); got.InputTokens != 30 || got.OutputTokens != 6 {
		t.Fatalf("pending = %+v, want 30/6", got)
	}
	if err := buffer.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	batches := store.snapshot()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("batches = %+v", batches)
	}
	if batches[0][0].InputTokens != 30 || batches[0][0].OutputTokens != 6 {
		t.Fatalf("delta = %+v", batches[0][0])
	}
	if got := buffer.Pending(day, domain.QuotaScopeAgent, "7"); got.InputTokens != 0 {
		t.Fatalf("pending after flush = %+v", got)
	}
}

func TestUsageBufferRestoresFailedBatch(t *testing.T) {
	store := &usageBufferStoreStub{err: errors.New("db down")}
	buffer := NewUsageBuffer(store, UsageBufferConfig{FlushInterval: time.Hour})
	day := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	if err := buffer.Add(context.Background(), domain.UsageDelta{
		Day: day, Scope: domain.QuotaScopeUser, ScopeKey: "1", InputTokens: 5,
	}); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := buffer.Flush(context.Background()); err == nil {
		t.Fatal("flush error = nil, want failure")
	}
	if got := buffer.Pending(day, domain.QuotaScopeUser, "1"); got.InputTokens != 5 {
		t.Fatalf("pending after failure = %+v", got)
	}
	store.mu.Lock()
	store.err = nil
	store.mu.Unlock()
	if err := buffer.Flush(context.Background()); err != nil {
		t.Fatalf("retry flush: %v", err)
	}
	if got := buffer.Pending(day, domain.QuotaScopeUser, "1"); got.InputTokens != 0 {
		t.Fatalf("pending after retry = %+v", got)
	}
}

func TestUsageBufferStartAndCloseFlushes(t *testing.T) {
	store := &usageBufferStoreStub{}
	buffer := NewUsageBuffer(store, UsageBufferConfig{FlushInterval: time.Hour})
	ctx, cancel := context.WithCancel(context.Background())
	buffer.Start(ctx)
	day := time.Now()
	if err := buffer.Add(ctx, domain.UsageDelta{
		Day: day, Scope: domain.QuotaScopeAgent, ScopeKey: "9", InputTokens: 1,
	}); err != nil {
		t.Fatalf("add: %v", err)
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer closeCancel()
	if err := buffer.Close(closeCtx); err != nil {
		t.Fatalf("close: %v", err)
	}
	cancel()
	if len(store.snapshot()) != 1 {
		t.Fatalf("batches = %+v", store.snapshot())
	}
}

func TestUsageBufferCloseWithoutStart(t *testing.T) {
	store := &usageBufferStoreStub{}
	buffer := NewUsageBuffer(store, UsageBufferConfig{FlushInterval: time.Hour})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}
