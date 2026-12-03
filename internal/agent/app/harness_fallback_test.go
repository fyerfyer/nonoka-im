package app

import (
	"context"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
	"github.com/fyerfyer/nonoka-im/internal/messaging"
)

type fallbackUsageStore struct {
	QuotaStore
	events []domain.UsageEvent
}

func (s *fallbackUsageStore) GetQuota(context.Context, string, string) (*domain.Quota, error) {
	return nil, nil
}

func (s *fallbackUsageStore) GetUsage(context.Context, time.Time, string, string) (domain.Usage, error) {
	return domain.Usage{}, nil
}

func (s *fallbackUsageStore) GetMonthlyUsage(context.Context, time.Time, string, string) (domain.Usage, error) {
	return domain.Usage{}, nil
}

func (s *fallbackUsageStore) RecordUsageEvent(_ context.Context, _ time.Time, ev domain.UsageEvent) (bool, error) {
	s.events = append(s.events, ev)
	return true, nil
}

// fallbackRuntime simulates Eino: the first execution records partial usage
// and fails summarization; the fallback execution starts a new cumulative
// counter at zero.
type fallbackRuntime struct {
	calls int
}

func (r *fallbackRuntime) Run(ctx context.Context, in port.Input) (port.Result, error) {
	r.calls++
	if r.calls == 1 {
		if err := in.Guard.AfterModel(ctx, port.Usage{InputTokens: 100, OutputTokens: 40, TotalTokens: 140}); err != nil {
			return port.Result{}, err
		}
		return port.Result{}, port.ErrSummary
	}
	if err := in.Guard.AfterModel(ctx, port.Usage{InputTokens: 30, OutputTokens: 10, TotalTokens: 40}); err != nil {
		return port.Result{}, err
	}
	return port.Result{Text: "fallback answer", Usage: port.Usage{InputTokens: 30, OutputTokens: 10, TotalTokens: 40}}, nil
}

func (r *fallbackRuntime) Resume(context.Context, port.ResumeInput) (port.Result, error) {
	return port.Result{}, nil
}

// TestHandleResolvedFallbackDoesNotUnderCountUsage guards the guard reset
// before the second runtime execution. Reusing the first execution's last
// cumulative sample would make the fallback delta negative and silently drop
// its tokens.
func TestHandleResolvedFallbackDoesNotUnderCountUsage(t *testing.T) {
	store := &fallbackUsageStore{}
	quota := NewQuotaService(store, QuotaConfig{
		Timezone: "UTC",
		User:     domain.QuotaLimits{DailyTokens: 1_000_000, MaxToolTurns: 8},
		Agent:    domain.QuotaLimits{DailyTokens: 1_000_000, MaxToolTurns: 8},
	})
	runtime := &fallbackRuntime{}
	h := &Harness{
		Store:       &fakeRunStore{},
		Runtime:     runtime,
		Authorizer:  &authorizerStub{},
		Sender:      &recordingSender{receiptID: 1},
		Quota:       quota,
		MaxAttempts: 1,
	}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-fallback", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	run := &domain.AgentRun{ID: 11, AttemptID: "attempt-1", SessionID: 22, EventID: ev.EventID, ActorUserID: 1, Topic: ev.Topic, MsgID: ev.MsgID}
	agent := ResolvedAgent{ID: 7, BotID: 2, Version: 1, Model: port.ModelEndpoint{}}
	if err := h.HandleResolved(context.Background(), ev, agent, run, &domain.AgentSession{ID: 22}, nil, nil); err != nil {
		t.Fatalf("HandleResolved: %v", err)
	}
	if runtime.calls != 2 {
		t.Fatalf("runtime calls = %d, want 2", runtime.calls)
	}
	var input, output int
	for _, e := range store.events {
		input += e.InputTokens
		output += e.OutputTokens
	}
	if input != 130 || output != 50 {
		t.Fatalf("recorded usage input=%d output=%d, want 130/50 (events=%+v)", input, output, store.events)
	}
}
