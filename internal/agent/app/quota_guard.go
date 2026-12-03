package app

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

// RunGuard settles model usage and aborts a run before the next model/tool
// call when a daily budget or tool-turn cap is exhausted.
type RunGuard struct {
	quota   *QuotaService
	run     *domain.AgentRun
	model   port.ModelEndpoint
	day     time.Time
	retryAt time.Time

	userLimits    domain.QuotaLimits
	agentLimits   domain.QuotaLimits
	dbUserTokens  int64
	dbUserCost    float64
	dbAgentTokens int64
	dbAgentCost   float64
	maxTurns      int
	refreshEvery  time.Duration
	lastRefresh   time.Time
	refreshDay    time.Time

	monthStart         time.Time
	monthRetryAt       time.Time
	monthUserTokens    int64
	monthUserCost      float64
	monthAgentTokens   int64
	monthAgentCost     float64
	monthlyRefresh     time.Duration
	lastMonthlyRefresh time.Time
	refreshMonth       time.Time

	mu              sync.Mutex
	step            int
	last            port.Usage
	usedTokens      int64
	usedCost        float64
	monthUsedTokens int64
	monthUsedCost   float64
}

func (s *QuotaService) BeginRun(ctx context.Context, run *domain.AgentRun, model port.ModelEndpoint) (*RunGuard, int, error) {
	if run == nil {
		return nil, 0, fmt.Errorf("%w: run is required", ErrInvalidInput)
	}
	userLimits, agentLimits, err := s.Effective(ctx, run.ActorUserID, run.AgentID)
	if err != nil {
		return nil, 0, err
	}
	now := time.Now()
	day := s.Day(now)
	userUsage, err := s.currentUsage(ctx, day, domain.QuotaScopeUser, key(run.ActorUserID))
	if err != nil {
		return nil, 0, err
	}
	agentUsage, err := s.currentUsage(ctx, day, domain.QuotaScopeAgent, key(run.AgentID))
	if err != nil {
		return nil, 0, err
	}
	month := s.Month(now)
	var userMonth, agentMonth domain.Usage
	if userLimits.MonthlyTokens > 0 || userLimits.MonthlyCostUSD > 0 {
		userMonth, err = s.monthlyUsageCached(ctx, month, domain.QuotaScopeUser, key(run.ActorUserID))
		if err != nil {
			return nil, 0, err
		}
	}
	if agentLimits.MonthlyTokens > 0 || agentLimits.MonthlyCostUSD > 0 {
		agentMonth, err = s.monthlyUsageCached(ctx, month, domain.QuotaScopeAgent, key(run.AgentID))
		if err != nil {
			return nil, 0, err
		}
	}
	startUserTokens := userUsage.InputTokens + userUsage.OutputTokens
	startAgentTokens := agentUsage.InputTokens + agentUsage.OutputTokens
	startUserCost := userUsage.CostUSD
	startAgentCost := agentUsage.CostUSD
	maxTurns := agentLimits.MaxToolTurns
	if maxTurns <= 0 || (userLimits.MaxToolTurns > 0 && userLimits.MaxToolTurns < maxTurns) {
		maxTurns = userLimits.MaxToolTurns
	}
	refreshEvery := s.Cfg.UsageCacheTTL
	if refreshEvery <= 0 {
		refreshEvery = 2 * time.Second
	}
	monthlyRefresh := s.Cfg.MonthlyUsageCacheTTL
	if monthlyRefresh <= 0 {
		monthlyRefresh = defaultMonthlyCache
	}
	guard := &RunGuard{
		quota: s, run: run, model: model, day: day,
		retryAt: s.NextReset(now), userLimits: userLimits, agentLimits: agentLimits,
		dbUserTokens: startUserTokens, dbUserCost: startUserCost,
		dbAgentTokens: startAgentTokens, dbAgentCost: startAgentCost,
		maxTurns: maxTurns, refreshEvery: refreshEvery, lastRefresh: now, refreshDay: day,
		monthStart: month, monthRetryAt: s.NextMonthReset(now),
		monthUserTokens:  userMonth.InputTokens + userMonth.OutputTokens,
		monthUserCost:    userMonth.CostUSD,
		monthAgentTokens: agentMonth.InputTokens + agentMonth.OutputTokens,
		monthAgentCost:   agentMonth.CostUSD,
		monthlyRefresh:   monthlyRefresh, lastMonthlyRefresh: now, refreshMonth: month,
	}
	return guard, maxTurns, nil
}

func (g *RunGuard) BeforeModel(ctx context.Context, turn int) error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.maxTurns > 0 && turn > g.maxTurns {
		return &domain.QuotaError{
			Scope: domain.QuotaScopeAgent, Metric: "tool_turns", Limit: float64(g.maxTurns), Used: float64(turn),
			RetryAfter: 0, RetryAt: time.Time{},
			Message: fmt.Sprintf("This run reached its maximum of %d model turns.", g.maxTurns),
		}
	}
	now := time.Now()
	g.day = g.quota.Day(now)
	g.retryAt = g.quota.NextReset(now)
	g.monthStart = g.quota.Month(now)
	g.monthRetryAt = g.quota.NextMonthReset(now)
	if err := g.refreshAndCheckLocked(ctx); err != nil {
		return err
	}
	return g.allowProviderRequestLocked(ctx)
}

// ResetUsage clears the cumulative sample used for delta accounting. The
// harness calls it before a summarization fallback because the second runtime
// execution starts its cumulative usage counter at zero; keeping the old
// sample would turn its deltas negative and silently undercount tokens. The
// step counter intentionally keeps increasing so (run, attempt, step) usage
// ledger rows remain unique.
func (g *RunGuard) ResetUsage() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.last = port.Usage{}
	g.mu.Unlock()
}

func (g *RunGuard) AfterModel(ctx context.Context, cumulative port.Usage) error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	deltaIn := cumulative.InputTokens - g.last.InputTokens
	deltaOut := cumulative.OutputTokens - g.last.OutputTokens
	if deltaIn < 0 {
		deltaIn = 0
	}
	if deltaOut < 0 {
		deltaOut = 0
	}
	if deltaIn == 0 && deltaOut == 0 {
		return nil
	}
	g.last = cumulative
	g.step++
	cost := (float64(deltaIn)*g.model.InputPricePerMTok + float64(deltaOut)*g.model.OutputPricePerMTok) / 1_000_000
	ev := domain.UsageEvent{
		RunID: g.run.ID, AttemptID: g.run.AttemptID, Step: g.step,
		AgentID: g.run.AgentID, ActorUserID: g.run.ActorUserID, Topic: g.run.Topic,
		ModelID: g.model.ModelID, ModelKey: g.model.ModelKey, Provider: g.model.Provider,
		InputTokens: deltaIn, OutputTokens: deltaOut, CostUSD: cost,
	}
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if _, err := g.quota.RecordUsage(settleCtx, ev); err != nil {
		return fmt.Errorf("record usage: %w", err)
	}
	g.usedTokens += int64(deltaIn + deltaOut)
	g.usedCost += cost
	g.monthUsedTokens += int64(deltaIn + deltaOut)
	g.monthUsedCost += cost
	if limiter := g.quota.Cfg.RateLimiter; limiter != nil {
		if err := limiter.AddTokens(settleCtx, g.run.AgentID, deltaIn+deltaOut); err != nil {
			if g.quota.Cfg.Metrics != nil {
				g.quota.Cfg.Metrics.ObserveRateLimitDenied("counter_error")
			}
		}
	}
	now := time.Now()
	g.day = g.quota.Day(now)
	g.retryAt = g.quota.NextReset(now)
	g.monthStart = g.quota.Month(now)
	g.monthRetryAt = g.quota.NextMonthReset(now)
	return g.refreshAndCheckLocked(settleCtx)
}

func (g *RunGuard) refreshAndCheckLocked(ctx context.Context) error {
	if g.lastRefresh.IsZero() || !g.refreshDay.Equal(g.day) || time.Since(g.lastRefresh) >= g.refreshEvery {
		userUsage, err := g.quota.currentUsage(ctx, g.day, domain.QuotaScopeUser, key(g.run.ActorUserID))
		if err != nil {
			return fmt.Errorf("refresh user usage: %w", err)
		}
		agentUsage, err := g.quota.currentUsage(ctx, g.day, domain.QuotaScopeAgent, key(g.run.AgentID))
		if err != nil {
			return fmt.Errorf("refresh agent usage: %w", err)
		}
		g.dbUserTokens = userUsage.InputTokens + userUsage.OutputTokens
		g.dbUserCost = userUsage.CostUSD
		g.dbAgentTokens = agentUsage.InputTokens + agentUsage.OutputTokens
		g.dbAgentCost = agentUsage.CostUSD
		// The DB snapshot now includes every usage event recorded so far in
		// this run; reset the local delta to avoid double counting.
		g.usedTokens = 0
		g.usedCost = 0
		g.lastRefresh = time.Now()
		g.refreshDay = g.day
	}
	needUserMonth := g.userLimits.MonthlyTokens > 0 || g.userLimits.MonthlyCostUSD > 0
	needAgentMonth := g.agentLimits.MonthlyTokens > 0 || g.agentLimits.MonthlyCostUSD > 0
	if (needUserMonth || needAgentMonth) &&
		(g.lastMonthlyRefresh.IsZero() || !g.refreshMonth.Equal(g.monthStart) || time.Since(g.lastMonthlyRefresh) >= g.monthlyRefresh) {
		if needUserMonth {
			userUsage, err := g.quota.monthlyUsageCached(ctx, g.monthStart, domain.QuotaScopeUser, key(g.run.ActorUserID))
			if err != nil {
				return fmt.Errorf("refresh user monthly usage: %w", err)
			}
			g.monthUserTokens = userUsage.InputTokens + userUsage.OutputTokens
			g.monthUserCost = userUsage.CostUSD
		}
		if needAgentMonth {
			agentUsage, err := g.quota.monthlyUsageCached(ctx, g.monthStart, domain.QuotaScopeAgent, key(g.run.AgentID))
			if err != nil {
				return fmt.Errorf("refresh agent monthly usage: %w", err)
			}
			g.monthAgentTokens = agentUsage.InputTokens + agentUsage.OutputTokens
			g.monthAgentCost = agentUsage.CostUSD
		}
		g.monthUsedTokens = 0
		g.monthUsedCost = 0
		g.lastMonthlyRefresh = time.Now()
		g.refreshMonth = g.monthStart
	}
	return g.checkLocked()
}

func (g *RunGuard) BeforeTool(ctx context.Context, _ string) error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	g.day = g.quota.Day(now)
	g.retryAt = g.quota.NextReset(now)
	g.monthStart = g.quota.Month(now)
	g.monthRetryAt = g.quota.NextMonthReset(now)
	return g.refreshAndCheckLocked(ctx)
}

func (g *RunGuard) checkLocked() error {
	userTokens := g.dbUserTokens + g.usedTokens
	userCost := g.dbUserCost + g.usedCost
	agentTokens := g.dbAgentTokens + g.usedTokens
	agentCost := g.dbAgentCost + g.usedCost
	if g.userLimits.DailyTokens > 0 && userTokens >= g.userLimits.DailyTokens {
		return g.budgetError("daily", g.retryAt, domain.QuotaScopeUser, "tokens", float64(g.userLimits.DailyTokens), float64(userTokens))
	}
	if g.userLimits.DailyCostUSD > 0 && userCost >= g.userLimits.DailyCostUSD {
		return g.budgetError("daily", g.retryAt, domain.QuotaScopeUser, "cost", g.userLimits.DailyCostUSD, userCost)
	}
	if g.agentLimits.DailyTokens > 0 && agentTokens >= g.agentLimits.DailyTokens {
		return g.budgetError("daily", g.retryAt, domain.QuotaScopeAgent, "tokens", float64(g.agentLimits.DailyTokens), float64(agentTokens))
	}
	if g.agentLimits.DailyCostUSD > 0 && agentCost >= g.agentLimits.DailyCostUSD {
		return g.budgetError("daily", g.retryAt, domain.QuotaScopeAgent, "cost", g.agentLimits.DailyCostUSD, agentCost)
	}

	monthUserTokens := g.monthUserTokens + g.monthUsedTokens
	monthUserCost := g.monthUserCost + g.monthUsedCost
	monthAgentTokens := g.monthAgentTokens + g.monthUsedTokens
	monthAgentCost := g.monthAgentCost + g.monthUsedCost
	if g.userLimits.MonthlyTokens > 0 && monthUserTokens >= g.userLimits.MonthlyTokens {
		return g.budgetError("monthly", g.monthRetryAt, domain.QuotaScopeUser, "tokens", float64(g.userLimits.MonthlyTokens), float64(monthUserTokens))
	}
	if g.userLimits.MonthlyCostUSD > 0 && monthUserCost >= g.userLimits.MonthlyCostUSD {
		return g.budgetError("monthly", g.monthRetryAt, domain.QuotaScopeUser, "cost", g.userLimits.MonthlyCostUSD, monthUserCost)
	}
	if g.agentLimits.MonthlyTokens > 0 && monthAgentTokens >= g.agentLimits.MonthlyTokens {
		return g.budgetError("monthly", g.monthRetryAt, domain.QuotaScopeAgent, "tokens", float64(g.agentLimits.MonthlyTokens), float64(monthAgentTokens))
	}
	if g.agentLimits.MonthlyCostUSD > 0 && monthAgentCost >= g.agentLimits.MonthlyCostUSD {
		return g.budgetError("monthly", g.monthRetryAt, domain.QuotaScopeAgent, "cost", g.agentLimits.MonthlyCostUSD, monthAgentCost)
	}
	return nil
}

func (g *RunGuard) allowProviderRequestLocked(ctx context.Context) error {
	limiter := g.quota.Cfg.RateLimiter
	if limiter == nil {
		return nil
	}
	ok, retryAfter, err := limiter.Allow(ctx, g.run.AgentID)
	if err != nil {
		if g.quota.Cfg.Metrics != nil {
			g.quota.Cfg.Metrics.ObserveRateLimitDenied("error")
		}
		if !g.quota.Cfg.RateLimitFailClosed {
			return nil
		}
		return &domain.RateLimitError{RetryAfter: time.Second, Message: "The platform rate limiter is unavailable; try again shortly."}
	}
	if ok {
		return nil
	}
	if g.quota.Cfg.Metrics != nil {
		g.quota.Cfg.Metrics.ObserveRateLimitDenied("limit")
	}
	if retryAfter <= 0 {
		retryAfter = 10 * time.Second
	}
	return &domain.RateLimitError{
		RetryAfter: retryAfter,
		Message:    fmt.Sprintf("This agent is temporarily rate limited; retry after %s.", retryAfter.Round(time.Second)),
	}
}

func (g *RunGuard) budgetError(period string, retryAt time.Time, scope, metric string, limit, used float64) error {
	return &domain.BudgetError{
		Scope: scope, Metric: metric, Limit: limit, Used: used,
		RetryAt: retryAt, RetryAfter: time.Until(retryAt),
		Message: fmt.Sprintf("%s %s %s budget exhausted (%s/%s). Try again after %s.",
			scope, period, metric, formatAmount(used), formatAmount(limit), retryAt.Format("2006-01-02 15:04 MST")),
	}
}

func formatAmount(v float64) string {
	if v < 0.01 {
		return fmt.Sprintf("%.6f", v)
	}
	return fmt.Sprintf("%.2f", v)
}
