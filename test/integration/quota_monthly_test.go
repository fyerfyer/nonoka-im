package integration

import (
	"fmt"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentdata "github.com/fyerfyer/nonoka-im/internal/data/agent"
)

func TestQuota_MonthlyUsageAggregates(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()

	store := agentdata.NewStore(ts.data.DB())
	ctx := t.Context()
	now := time.Now().UTC()
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	userID := int64(990501)
	agentID := int64(990502)

	monthlyTokens := int64(1_000_000)
	monthlyCost := 12.5
	quota, err := store.UpsertQuota(ctx, domain.Quota{
		Scope: domain.QuotaScopeUser, ScopeKey: fmt.Sprintf("%d", userID),
		MonthlyTokens: &monthlyTokens, MonthlyCostUSD: &monthlyCost,
	})
	if err != nil || quota == nil || quota.MonthlyTokens == nil || *quota.MonthlyTokens != monthlyTokens {
		t.Fatalf("monthly quota round trip: %+v %v", quota, err)
	}

	// Two days in the current month plus one previous-month event that must
	// not be included.
	events := []struct {
		runID   uint64
		day     time.Time
		in, out int
		cost    float64
	}{
		{runID: 700001, day: monthStart, in: 100, out: 20, cost: 0.1},
		{runID: 700002, day: now, in: 200, out: 40, cost: 0.2},
		{runID: 700003, day: monthStart.AddDate(0, 0, -1), in: 999, out: 999, cost: 9.9},
	}
	for _, ev := range events {
		_, err := store.RecordUsageEvent(ctx, ev.day, domain.UsageEvent{
			RunID: ev.runID, AttemptID: "attempt", Step: 1,
			AgentID: agentID, ActorUserID: userID, Topic: "p2p_monthly",
			ModelID: 1, ModelKey: "fixture-model", Provider: "fixture",
			InputTokens: ev.in, OutputTokens: ev.out, CostUSD: ev.cost,
		})
		if err != nil {
			t.Fatalf("record usage: %v", err)
		}
	}
	userUsage, err := store.GetMonthlyUsage(ctx, monthStart, domain.QuotaScopeUser, fmt.Sprintf("%d", userID))
	if err != nil {
		t.Fatalf("monthly usage: %v", err)
	}
	if userUsage.InputTokens != 300 || userUsage.OutputTokens != 60 {
		t.Fatalf("monthly usage = %+v", userUsage)
	}
	if userUsage.CostUSD < 0.29 || userUsage.CostUSD > 0.31 {
		t.Fatalf("monthly cost = %v", userUsage.CostUSD)
	}

	agentUsage, err := store.GetMonthlyUsage(ctx, monthStart, domain.QuotaScopeAgent, fmt.Sprintf("%d", agentID))
	if err != nil || agentUsage.InputTokens != 300 {
		t.Fatalf("agent monthly usage = %+v %v", agentUsage, err)
	}
}
