package app

import (
	"context"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

// usageOnlyStore embeds the interface so only the methods used by RunGuard
// need a real implementation.
type usageOnlyStore struct {
	QuotaStore
	usageCalls int
}

func (s *usageOnlyStore) GetQuota(context.Context, string, string) (*domain.Quota, error) {
	return nil, nil
}

func (s *usageOnlyStore) GetUsage(context.Context, time.Time, string, string) (domain.Usage, error) {
	s.usageCalls++
	return domain.Usage{}, nil
}

func (s *usageOnlyStore) GetMonthlyUsage(context.Context, time.Time, string, string) (domain.Usage, error) {
	return domain.Usage{}, nil
}

func (s *usageOnlyStore) RecordUsageEvent(context.Context, time.Time, domain.UsageEvent) (bool, error) {
	return true, nil
}

func TestRunGuardCachesUsageReadsWithinTTL(t *testing.T) {
	store := &usageOnlyStore{}
	svc := NewQuotaService(store, QuotaConfig{
		Timezone:      "UTC",
		UsageCacheTTL: time.Hour,
		User:          domain.QuotaLimits{DailyTokens: 1_000_000, DailyCostUSD: 10, MaxToolTurns: 8},
		Agent:         domain.QuotaLimits{DailyTokens: 2_000_000, DailyCostUSD: 20, MaxToolTurns: 8},
	})
	run := &domain.AgentRun{ID: 1, AgentID: 2, ActorUserID: 3, AttemptID: "attempt"}
	guard, _, err := svc.BeginRun(context.Background(), run, port.ModelEndpoint{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if store.usageCalls != 2 {
		t.Fatalf("initial usage calls=%d want 2", store.usageCalls)
	}
	if err := guard.BeforeModel(context.Background(), 1); err != nil {
		t.Fatalf("before model 1: %v", err)
	}
	if err := guard.BeforeTool(context.Background(), "search_messages"); err != nil {
		t.Fatalf("before tool: %v", err)
	}
	if store.usageCalls != 2 {
		t.Fatalf("usage calls after cached steps=%d want 2", store.usageCalls)
	}
	// Recording usage must also stay local while the cache is warm.
	if err := guard.AfterModel(context.Background(), port.Usage{InputTokens: 10, OutputTokens: 5}); err != nil {
		t.Fatalf("after model: %v", err)
	}
	if store.usageCalls != 2 {
		t.Fatalf("usage calls after after-model=%d want 2", store.usageCalls)
	}
}
