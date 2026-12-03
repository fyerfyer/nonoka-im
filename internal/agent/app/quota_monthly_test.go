package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

type quotaTestStore struct {
	QuotaStore
	userMonthly  domain.Usage
	agentMonthly domain.Usage
	events       []domain.UsageEvent
}

func (s *quotaTestStore) GetQuota(context.Context, string, string) (*domain.Quota, error) {
	return nil, nil
}

func (s *quotaTestStore) GetUsage(context.Context, time.Time, string, string) (domain.Usage, error) {
	return domain.Usage{}, nil
}

func (s *quotaTestStore) GetMonthlyUsage(_ context.Context, _ time.Time, scope, _ string) (domain.Usage, error) {
	if scope == domain.QuotaScopeUser {
		return s.userMonthly, nil
	}
	return s.agentMonthly, nil
}

func (s *quotaTestStore) RecordUsageEvent(_ context.Context, _ time.Time, ev domain.UsageEvent) (bool, error) {
	s.events = append(s.events, ev)
	return true, nil
}

func TestRunGuardBlocksMonthlyBudget(t *testing.T) {
	store := &quotaTestStore{
		userMonthly: domain.Usage{InputTokens: 90, OutputTokens: 0},
	}
	svc := NewQuotaService(store, QuotaConfig{
		Timezone: "UTC",
		User: domain.QuotaLimits{
			MonthlyTokens: 100, MaxToolTurns: 8,
		},
		Agent: domain.QuotaLimits{
			MonthlyTokens: 1000, MaxToolTurns: 8,
		},
		UsageCacheTTL:        time.Hour,
		MonthlyUsageCacheTTL: time.Hour,
	})
	run := &domain.AgentRun{ID: 1, AgentID: 2, ActorUserID: 3, AttemptID: "attempt"}
	guard, _, err := svc.BeginRun(context.Background(), run, port.ModelEndpoint{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := guard.BeforeModel(context.Background(), 1); err != nil {
		t.Fatalf("before model under monthly limit: %v", err)
	}
	err = guard.AfterModel(context.Background(), port.Usage{InputTokens: 60, OutputTokens: 50})
	var budgetErr *domain.BudgetError
	if !errors.As(err, &budgetErr) || budgetErr.Scope != domain.QuotaScopeUser || budgetErr.Metric != "tokens" {
		t.Fatalf("after model error = %T %v", err, err)
	}
	if budgetErr.RetryAfter <= 0 {
		t.Fatalf("monthly retry after = %v", budgetErr.RetryAfter)
	}
}

type denyLimiter struct {
	allowCalls int
	tokenCalls int
}

func (d *denyLimiter) Allow(context.Context, int64) (bool, time.Duration, error) {
	d.allowCalls++
	return false, 7 * time.Second, nil
}

func (d *denyLimiter) AddTokens(context.Context, int64, int) error {
	d.tokenCalls++
	return nil
}

func TestRunGuardEnforcesLocalRateLimit(t *testing.T) {
	limiter := &denyLimiter{}
	svc := NewQuotaService(&quotaTestStore{}, QuotaConfig{
		Timezone:    "UTC",
		User:        domain.QuotaLimits{DailyTokens: 1000, MaxToolTurns: 8},
		Agent:       domain.QuotaLimits{DailyTokens: 1000, MaxToolTurns: 8},
		RateLimiter: limiter,
	})
	run := &domain.AgentRun{ID: 1, AgentID: 2, ActorUserID: 3, AttemptID: "attempt"}
	guard, _, err := svc.BeginRun(context.Background(), run, port.ModelEndpoint{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	err = guard.BeforeModel(context.Background(), 1)
	var rateErr *domain.RateLimitError
	if !errors.As(err, &rateErr) || rateErr.RetryAfter != 7*time.Second {
		t.Fatalf("rate limit error = %T %v", err, err)
	}
	if limiter.allowCalls != 1 {
		t.Fatalf("allow calls = %d", limiter.allowCalls)
	}
}
