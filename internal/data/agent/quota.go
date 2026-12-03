package agentdata

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type QuotaRow struct {
	ID                uint64    `gorm:"column:id;primaryKey;autoIncrement"`
	Scope             string    `gorm:"column:scope;size:16;not null"`
	ScopeKey          string    `gorm:"column:scope_key;size:160;not null"`
	MaxConcurrentRuns *int      `gorm:"column:max_concurrent_runs"`
	DailyRuns         *int      `gorm:"column:daily_runs"`
	DailyTokens       *int64    `gorm:"column:daily_tokens"`
	DailyCostUSD      *float64  `gorm:"column:daily_cost_usd"`
	MonthlyTokens     *int64    `gorm:"column:monthly_tokens"`
	MonthlyCostUSD    *float64  `gorm:"column:monthly_cost_usd"`
	MaxToolTurns      *int      `gorm:"column:max_tool_turns"`
	UpdatedBy         int64     `gorm:"column:updated_by"`
	CreatedAt         time.Time `gorm:"column:created_at"`
	UpdatedAt         time.Time `gorm:"column:updated_at"`
}

func (QuotaRow) TableName() string { return "agent_quotas" }

func (r QuotaRow) toDomain() domain.Quota {
	return domain.Quota{
		ID: r.ID, Scope: r.Scope, ScopeKey: r.ScopeKey,
		MaxConcurrentRuns: r.MaxConcurrentRuns, DailyRuns: r.DailyRuns,
		DailyTokens: r.DailyTokens, DailyCostUSD: r.DailyCostUSD,
		MonthlyTokens: r.MonthlyTokens, MonthlyCostUSD: r.MonthlyCostUSD,
		MaxToolTurns: r.MaxToolTurns, UpdatedBy: r.UpdatedBy,
		CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
	}
}

type UsageRow struct {
	Day          time.Time `gorm:"column:day;type:date"`
	Scope        string    `gorm:"column:scope;size:16"`
	ScopeKey     string    `gorm:"column:scope_key;size:160"`
	Runs         int64     `gorm:"column:runs"`
	InputTokens  int64     `gorm:"column:input_tokens"`
	OutputTokens int64     `gorm:"column:output_tokens"`
	CostUSD      float64   `gorm:"column:cost_usd"`
}

func (UsageRow) TableName() string { return "agent_usage_daily" }

func (r UsageRow) toDomain() domain.Usage {
	return domain.Usage{
		Day: r.Day, Scope: r.Scope, ScopeKey: r.ScopeKey, Runs: r.Runs,
		InputTokens: r.InputTokens, OutputTokens: r.OutputTokens, CostUSD: r.CostUSD,
	}
}

func (s *Store) GetQuota(ctx context.Context, scope, key string) (*domain.Quota, error) {
	var row QuotaRow
	err := s.db.WithContext(ctx).Where("scope = ? AND scope_key = ?", scope, key).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, transientOrDomain(err)
	}
	q := row.toDomain()
	return &q, nil
}

func (s *Store) ListQuotas(ctx context.Context, scope string, limit, offset int) ([]domain.Quota, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var rows []QuotaRow
	q := s.db.WithContext(ctx).Order("updated_at desc").Limit(limit).Offset(offset)
	if scope != "" {
		q = q.Where("scope = ?", scope)
	}
	if err := q.Find(&rows).Error; err != nil {
		return nil, transientOrDomain(err)
	}
	out := make([]domain.Quota, 0, len(rows))
	for i := range rows {
		out = append(out, rows[i].toDomain())
	}
	return out, nil
}

func (s *Store) UpsertQuota(ctx context.Context, q domain.Quota) (*domain.Quota, error) {
	row := QuotaRow{
		Scope: q.Scope, ScopeKey: q.ScopeKey,
		MaxConcurrentRuns: q.MaxConcurrentRuns, DailyRuns: q.DailyRuns,
		DailyTokens: q.DailyTokens, DailyCostUSD: q.DailyCostUSD,
		MonthlyTokens: q.MonthlyTokens, MonthlyCostUSD: q.MonthlyCostUSD,
		MaxToolTurns: q.MaxToolTurns, UpdatedBy: q.UpdatedBy,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	err := s.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "scope"}, {Name: "scope_key"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"max_concurrent_runs", "daily_runs", "daily_tokens", "daily_cost_usd",
			"monthly_tokens", "monthly_cost_usd", "max_tool_turns", "updated_by", "updated_at",
		}),
	}).Create(&row).Error
	if err != nil {
		return nil, transientOrDomain(err)
	}
	return s.GetQuota(ctx, q.Scope, q.ScopeKey)
}

func (s *Store) DeleteQuota(ctx context.Context, scope, key string) error {
	return transientOrDomain(s.db.WithContext(ctx).
		Where("scope = ? AND scope_key = ?", scope, key).Delete(&QuotaRow{}).Error)
}

func (s *Store) GetUsage(ctx context.Context, day time.Time, scope, key string) (domain.Usage, error) {
	var row UsageRow
	err := s.db.WithContext(ctx).Where("day = ? AND scope = ? AND scope_key = ?", dayKey(day), scope, key).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.Usage{Day: day, Scope: scope, ScopeKey: key}, nil
	}
	if err != nil {
		return domain.Usage{}, transientOrDomain(err)
	}
	return row.toDomain(), nil
}

// GetMonthlyUsage aggregates the current month's daily ledger rows for one
// scope. It uses idx_agent_usage_daily_scope_key_day and scans at most one
// month of rows per key.
func (s *Store) GetMonthlyUsage(ctx context.Context, monthStart time.Time, scope, key string) (domain.Usage, error) {
	var row struct {
		Runs         int64
		InputTokens  int64
		OutputTokens int64
		CostUSD      float64
	}
	next := monthStart.AddDate(0, 1, 0)
	err := s.db.WithContext(ctx).Raw(`
		SELECT COALESCE(SUM(runs), 0) AS runs,
		       COALESCE(SUM(input_tokens), 0) AS input_tokens,
		       COALESCE(SUM(output_tokens), 0) AS output_tokens,
		       COALESCE(SUM(cost_usd), 0) AS cost_usd
		FROM agent_usage_daily
		WHERE scope = ? AND scope_key = ? AND day >= ? AND day < ?`,
		scope, key, dayKey(monthStart), dayKey(next)).Scan(&row).Error
	if err != nil {
		return domain.Usage{}, transientOrDomain(err)
	}
	return domain.Usage{
		Day: monthStart, Scope: scope, ScopeKey: key,
		Runs: row.Runs, InputTokens: row.InputTokens, OutputTokens: row.OutputTokens, CostUSD: row.CostUSD,
	}, nil
}

func (s *Store) UsageSeries(ctx context.Context, scope, key string, from, to time.Time) ([]domain.Usage, error) {
	var rows []UsageRow
	err := s.db.WithContext(ctx).
		Where("scope = ? AND scope_key = ? AND day >= ? AND day <= ?", scope, key, dayKey(from), dayKey(to)).
		Order("day asc").Find(&rows).Error
	if err != nil {
		return nil, transientOrDomain(err)
	}
	out := make([]domain.Usage, 0, len(rows))
	for i := range rows {
		out = append(out, rows[i].toDomain())
	}
	return out, nil
}

func (s *Store) TopUsage(ctx context.Context, day time.Time, scope, metric string, limit int) ([]domain.Usage, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	order := "cost_usd desc"
	switch metric {
	case "runs":
		order = "runs desc"
	case "tokens":
		order = "(input_tokens + output_tokens) desc"
	}
	var rows []UsageRow
	err := s.db.WithContext(ctx).
		Where("day = ? AND scope = ?", dayKey(day), scope).
		Order(order).Limit(limit).Find(&rows).Error
	if err != nil {
		return nil, transientOrDomain(err)
	}
	out := make([]domain.Usage, 0, len(rows))
	for i := range rows {
		out = append(out, rows[i].toDomain())
	}
	return out, nil
}

func (s *Store) incrementDailyRuns(ctx context.Context, tx *gorm.DB, day time.Time, userID, agentID int64) error {
	rows := []struct {
		scope string
		key   string
	}{
		{domain.QuotaScopeUser, intKey(userID)},
		{domain.QuotaScopeAgent, intKey(agentID)},
	}
	for _, row := range rows {
		err := tx.WithContext(ctx).Exec(`
			INSERT INTO agent_usage_daily (day, scope, scope_key, runs, input_tokens, output_tokens, cost_usd, updated_at)
			VALUES (?, ?, ?, 1, 0, 0, 0, now())
			ON CONFLICT (day, scope, scope_key) DO UPDATE SET
				runs = agent_usage_daily.runs + EXCLUDED.runs,
				updated_at = now()
		`, dayKey(day), row.scope, row.key).Error
		if err != nil {
			return err
		}
	}
	return nil
}

// RecordUsageEvent persists one model call's usage exactly once and updates the
// user/agent daily aggregates plus the run totals. It is the synchronous path
// used by tests, the benchmark and deployments that disable usage buffering.
func (s *Store) RecordUsageEvent(ctx context.Context, day time.Time, ev domain.UsageEvent) (bool, error) {
	return s.recordUsage(ctx, day, ev, true)
}

// RecordUsageLedger persists the idempotent usage ledger entry and the run
// totals without touching the hot agent_usage_daily rows. The caller is
// responsible for flushing the daily aggregate through AddUsageDeltas.
func (s *Store) RecordUsageLedger(ctx context.Context, day time.Time, ev domain.UsageEvent) (bool, error) {
	return s.recordUsage(ctx, day, ev, false)
}

func (s *Store) recordUsage(ctx context.Context, day time.Time, ev domain.UsageEvent, aggregate bool) (bool, error) {
	inserted := false
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.WithContext(ctx).Exec(`
			INSERT INTO agent_usage_events (
				run_id, attempt_id, step, agent_id, actor_user_id, topic,
				model_id, model_key, provider, input_tokens, output_tokens, cost_usd, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now())
			ON CONFLICT (run_id, attempt_id, step) DO NOTHING
		`, ev.RunID, ev.AttemptID, ev.Step, ev.AgentID, ev.ActorUserID, ev.Topic,
			ev.ModelID, ev.ModelKey, ev.Provider, ev.InputTokens, ev.OutputTokens, ev.CostUSD)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return nil
		}
		inserted = true
		if aggregate {
			scopes := []struct{ scope, key string }{
				{domain.QuotaScopeUser, intKey(ev.ActorUserID)},
				{domain.QuotaScopeAgent, intKey(ev.AgentID)},
			}
			for _, sc := range scopes {
				if err := tx.WithContext(ctx).Exec(`
					INSERT INTO agent_usage_daily (day, scope, scope_key, runs, input_tokens, output_tokens, cost_usd, updated_at)
					VALUES (?, ?, ?, 0, ?, ?, ?, now())
					ON CONFLICT (day, scope, scope_key) DO UPDATE SET
						input_tokens = agent_usage_daily.input_tokens + EXCLUDED.input_tokens,
						output_tokens = agent_usage_daily.output_tokens + EXCLUDED.output_tokens,
						cost_usd = agent_usage_daily.cost_usd + EXCLUDED.cost_usd,
						updated_at = now()
				`, dayKey(day), sc.scope, sc.key, ev.InputTokens, ev.OutputTokens, ev.CostUSD).Error; err != nil {
					return err
				}
			}
		}
		err := tx.WithContext(ctx).Exec(`
			UPDATE agent_runs
			SET input_tokens = input_tokens + ?,
			    output_tokens = output_tokens + ?,
			    total_tokens = total_tokens + ?,
			    estimated_cost_usd = estimated_cost_usd + ?,
			    model_key = CASE WHEN model_key = '' THEN ? ELSE model_key END
			WHERE id = ?
		`, ev.InputTokens, ev.OutputTokens, ev.InputTokens+ev.OutputTokens, ev.CostUSD, ev.ModelKey, ev.RunID).Error
		return err
	})
	return inserted, transientOrDomain(err)
}

// AddUsageDeltas applies one buffered batch of daily usage in a single
// multi-row upsert. Rows are sorted by the conflict key so concurrent flushes
// acquire row locks in the same order and cannot deadlock.
func (s *Store) AddUsageDeltas(ctx context.Context, deltas []domain.UsageDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	folded := make(map[string]domain.UsageDelta, len(deltas))
	keys := make([]string, 0, len(deltas))
	for _, delta := range deltas {
		if delta.Scope == "" || delta.ScopeKey == "" {
			continue
		}
		key := dayKey(delta.Day) + "\x00" + delta.Scope + "\x00" + delta.ScopeKey
		current, ok := folded[key]
		if !ok {
			current = domain.UsageDelta{
				Day: delta.Day, Scope: delta.Scope, ScopeKey: delta.ScopeKey,
			}
			keys = append(keys, key)
		}
		current.InputTokens += delta.InputTokens
		current.OutputTokens += delta.OutputTokens
		current.CostUSD += delta.CostUSD
		folded[key] = current
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	var query strings.Builder
	query.WriteString(`INSERT INTO agent_usage_daily (day, scope, scope_key, runs, input_tokens, output_tokens, cost_usd, updated_at) VALUES `)
	args := make([]any, 0, len(keys)*6)
	for i, key := range keys {
		if i > 0 {
			query.WriteString(",")
		}
		delta := folded[key]
		query.WriteString("(?, ?, ?, 0, ?, ?, ?, now())")
		args = append(args, dayKey(delta.Day), delta.Scope, delta.ScopeKey,
			delta.InputTokens, delta.OutputTokens, delta.CostUSD)
	}
	query.WriteString(` ON CONFLICT (day, scope, scope_key) DO UPDATE SET
		input_tokens = agent_usage_daily.input_tokens + EXCLUDED.input_tokens,
		output_tokens = agent_usage_daily.output_tokens + EXCLUDED.output_tokens,
		cost_usd = agent_usage_daily.cost_usd + EXCLUDED.cost_usd,
		updated_at = now()`)
	return transientOrDomain(s.db.WithContext(ctx).Exec(query.String(), args...).Error)
}

func dayKey(t time.Time) string {
	return t.Format("2006-01-02")
}

func intKey(v int64) string {
	return strconv.FormatInt(v, 10)
}

// ClaimRunWithQuota is the only path a worker may use to start an execution. It
// serializes per-user and per-agent admission with transaction-scoped advisory
// locks, checks live concurrency (not a drift-prone counter), and rejects a run
// whose daily budget is already exhausted. A concurrency-limit hit leaves the
// run queued for a later replay.
func (s *Store) ClaimRunWithQuota(ctx context.Context, runID uint64, lease time.Duration, day time.Time, retryAt time.Time, userLimits, agentLimits domain.QuotaLimits) (*domain.AgentRun, bool, error) {
	if runID == 0 {
		return nil, false, nil
	}
	if lease <= 0 {
		lease = 3 * time.Minute
	}
	var claimed *domain.AgentRun
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row AgentRunRow
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&row, runID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		if row.Status != domain.RunQueued {
			return nil
		}
		if row.NextAttemptAt != nil && row.NextAttemptAt.After(time.Now()) {
			return nil
		}
		locks := []string{
			"nonoka:quota:user:" + intKey(row.ActorUserID),
			"nonoka:quota:agent:" + intKey(row.AgentID),
		}
		for _, key := range locks {
			if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", key).Error; err != nil {
				return err
			}
		}
		if userLimits.MaxConcurrentRuns > 0 || agentLimits.MaxConcurrentRuns > 0 {
			userRunning, err := countRunningTx(ctx, tx, "actor_user_id", row.ActorUserID, runID)
			if err != nil {
				return err
			}
			agentRunning, err := countRunningTx(ctx, tx, "agent_id", row.AgentID, runID)
			if err != nil {
				return err
			}
			if (userLimits.MaxConcurrentRuns > 0 && userRunning >= userLimits.MaxConcurrentRuns) ||
				(agentLimits.MaxConcurrentRuns > 0 && agentRunning >= agentLimits.MaxConcurrentRuns) {
				return nil
			}
		}
		userUsage, err := usageTx(ctx, tx, day, domain.QuotaScopeUser, intKey(row.ActorUserID))
		if err != nil {
			return err
		}
		agentUsage, err := usageTx(ctx, tx, day, domain.QuotaScopeAgent, intKey(row.AgentID))
		if err != nil {
			return err
		}
		if over, metric, limit, used := budgetExceeded(userLimits, userUsage); over {
			claimed = &domain.AgentRun{ID: row.ID, EventID: row.EventID, AgentID: row.AgentID, ActorUserID: row.ActorUserID, Topic: row.Topic}
			return &domain.BudgetError{
				Scope: domain.QuotaScopeUser, Metric: metric, Limit: limit, Used: used,
				RetryAt: retryAt, RetryAfter: time.Until(retryAt),
				Message: "You reached your daily " + metric + " budget. Try again after " + retryAt.Format("2006-01-02 15:04 MST") + ".",
			}
		}
		if over, metric, limit, used := budgetExceeded(agentLimits, agentUsage); over {
			claimed = &domain.AgentRun{ID: row.ID, EventID: row.EventID, AgentID: row.AgentID, ActorUserID: row.ActorUserID, Topic: row.Topic}
			return &domain.BudgetError{
				Scope: domain.QuotaScopeAgent, Metric: metric, Limit: limit, Used: used,
				RetryAt: retryAt, RetryAfter: time.Until(retryAt),
				Message: "This agent reached its daily " + metric + " budget. Try again after " + retryAt.Format("2006-01-02 15:04 MST") + ".",
			}
		}
		attemptID := uuid.NewString()
		var rows []AgentRunRow
		err = tx.Raw(`
			UPDATE agent_runs
			SET status = ?,
			    attempts = attempts + 1,
			    attempt_id = ?,
			    started_at = now(),
			    lease_until = now() + (? * interval '1 millisecond'),
			    error_code = '',
			    error_class = '',
			    last_error = '',
			    retry_after_at = NULL,
			    next_attempt_at = NULL
			WHERE id = ?
			  AND status = ?
			  AND (next_attempt_at IS NULL OR next_attempt_at <= now())
			  AND NOT EXISTS (
			    SELECT 1 FROM agent_runs p
			    WHERE p.session_id = agent_runs.session_id
			      AND p.id <> agent_runs.id
			      AND (p.topic_seq < agent_runs.topic_seq
			           OR (p.topic_seq = agent_runs.topic_seq AND p.id < agent_runs.id))
			      AND p.status IN (?, ?, ?)
			  )
			RETURNING *`,
			domain.RunRunning, attemptID, lease.Milliseconds(), runID, domain.RunQueued,
			domain.RunQueued, domain.RunRunning, domain.RunWaitingApproval,
		).Scan(&rows).Error
		if err != nil {
			return err
		}
		if len(rows) == 1 {
			run := rows[0].toDomain()
			claimed = &run
			if err := removeQueueHeadTx(ctx, tx, run.RunClass, run.AgentID, true); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		var budgetErr *domain.BudgetError
		if errors.As(err, &budgetErr) {
			return claimed, false, budgetErr
		}
		return nil, false, transientOrDomain(err)
	}
	if claimed == nil {
		return nil, false, nil
	}
	return claimed, true, nil
}

// ClaimRunsWithQuota claims a batch of candidates in one transaction. It
// acquires the same user/agent/session advisory locks as the single-run path,
// but counts running runs and reads daily usage once per unique key instead of
// once per run. Candidates that hit a concurrency limit or are blocked by an
// earlier run in their session stay queued.
func (s *Store) ClaimRunsWithQuota(ctx context.Context, claims []domain.RunClaim, lease time.Duration, day, retryAt time.Time, maxClaims int) (domain.ClaimBatchResult, error) {
	var result domain.ClaimBatchResult
	if len(claims) == 0 {
		return result, nil
	}
	if lease <= 0 {
		lease = 3 * time.Minute
	}
	ids := make([]uint64, 0, len(claims))
	byID := make(map[uint64]domain.RunClaim, len(claims))
	for _, c := range claims {
		if c.RunID == 0 {
			continue
		}
		ids = append(ids, c.RunID)
		byID[c.RunID] = c
	}
	if len(ids) == 0 {
		return result, nil
	}

	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []AgentRunRow
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("id IN ?", ids).Find(&rows).Error; err != nil {
			return err
		}
		rowByID := make(map[uint64]AgentRunRow, len(rows))
		userSet := make(map[int64]struct{})
		agentSet := make(map[int64]struct{})
		keySet := make(map[string]struct{})
		now := time.Now()
		for _, row := range rows {
			rowByID[row.ID] = row
			if row.Status != domain.RunQueued {
				continue
			}
			if row.NextAttemptAt != nil && row.NextAttemptAt.After(now) {
				continue
			}
			userSet[row.ActorUserID] = struct{}{}
			agentSet[row.AgentID] = struct{}{}
			keySet["nonoka:quota:user:"+intKey(row.ActorUserID)] = struct{}{}
			keySet["nonoka:quota:agent:"+intKey(row.AgentID)] = struct{}{}
			if row.SessionID != 0 {
				keySet["nonoka:queue:session:"+strconv.FormatUint(row.SessionID, 10)] = struct{}{}
			}
		}
		keys := make([]string, 0, len(keySet))
		for key := range keySet {
			keys = append(keys, key)
		}
		if err := lockAdvisoryKeysTx(ctx, tx, keys); err != nil {
			return err
		}

		userIDs := int64Set(userSet)
		agentIDs := int64Set(agentSet)
		runningUsers, err := runningCountsTx(ctx, tx, "actor_user_id", userIDs)
		if err != nil {
			return err
		}
		runningAgents, err := runningCountsTx(ctx, tx, "agent_id", agentIDs)
		if err != nil {
			return err
		}
		userUsage, err := usageByKeysTx(ctx, tx, day, domain.QuotaScopeUser, int64Keys(userIDs))
		if err != nil {
			return err
		}
		agentUsage, err := usageByKeysTx(ctx, tx, day, domain.QuotaScopeAgent, int64Keys(agentIDs))
		if err != nil {
			return err
		}

		claimedCount := 0
		allowed := make([]AgentRunRow, 0, len(claims))
		for _, claim := range claims {
			if maxClaims > 0 && claimedCount >= maxClaims {
				break
			}
			row, ok := rowByID[claim.RunID]
			if !ok || row.Status != domain.RunQueued {
				continue
			}
			if claim.RunClass != "" && row.RunClass != domain.NormalizeRunClass(claim.RunClass) {
				continue
			}
			if row.NextAttemptAt != nil && row.NextAttemptAt.After(now) {
				continue
			}
			blocked, err := earlierActiveRunTx(ctx, tx, row.SessionID, row.TopicSeq, row.ID)
			if err != nil {
				return err
			}
			if blocked {
				continue
			}
			user := userUsage[intKey(row.ActorUserID)]
			agent := agentUsage[intKey(row.AgentID)]
			if over, metric, limit, used := budgetExceeded(claim.UserLimits, user); over {
				denial := claimDenial(row, domain.QuotaScopeUser, metric, limit, used, retryAt)
				if err := failQueuedTx(ctx, tx, row, denial.Err, retryAt); err != nil {
					return err
				}
				result.Denied = append(result.Denied, denial)
				continue
			}
			if over, metric, limit, used := budgetExceeded(claim.AgentLimits, agent); over {
				denial := claimDenial(row, domain.QuotaScopeAgent, metric, limit, used, retryAt)
				if err := failQueuedTx(ctx, tx, row, denial.Err, retryAt); err != nil {
					return err
				}
				result.Denied = append(result.Denied, denial)
				continue
			}
			if claim.UserLimits.MaxConcurrentRuns > 0 && runningUsers[row.ActorUserID] >= claim.UserLimits.MaxConcurrentRuns {
				continue
			}
			if claim.AgentLimits.MaxConcurrentRuns > 0 && runningAgents[row.AgentID] >= claim.AgentLimits.MaxConcurrentRuns {
				continue
			}

			runningUsers[row.ActorUserID]++
			runningAgents[row.AgentID]++
			claimedCount++
			allowed = append(allowed, row)
		}
		if len(allowed) == 0 {
			return nil
		}
		updated, err := updateClaimedRowsTx(ctx, tx, allowed, lease)
		if err != nil {
			return err
		}
		updatedByID := make(map[uint64]AgentRunRow, len(updated))
		for _, row := range updated {
			updatedByID[row.ID] = row
		}
		for _, candidate := range allowed {
			row, ok := updatedByID[candidate.ID]
			if !ok {
				continue
			}
			result.Claimed = append(result.Claimed, row.toDomain())
		}
		if err := removeClaimedQueueHeadsTx(ctx, tx, result.Claimed); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return domain.ClaimBatchResult{}, transientOrDomain(err)
	}
	return result, nil
}

// updateClaimedRowsTx moves all allowed rows to running in one statement. Each
// row receives its own generated attempt token; the returned rows are the
// fence-bearing snapshots the executor uses.
func updateClaimedRowsTx(ctx context.Context, tx *gorm.DB, rows []AgentRunRow, lease time.Duration) ([]AgentRunRow, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	placeholders := make([]string, 0, len(rows))
	args := make([]any, 0, len(rows)+2)
	for _, row := range rows {
		placeholders = append(placeholders, "?")
		args = append(args, row.ID)
	}
	query := `UPDATE agent_runs
		SET status = ?, attempts = attempts + 1, attempt_id = gen_random_uuid()::text,
		    started_at = now(), lease_until = now() + (? * interval '1 millisecond'),
		    error_code = '', error_class = '', last_error = '',
		    retry_after_at = NULL, next_attempt_at = NULL
		WHERE id IN (` + strings.Join(placeholders, ",") + `) AND status = ?
		RETURNING *`
	args = append([]any{domain.RunRunning, lease.Milliseconds()}, args...)
	args = append(args, domain.RunQueued)
	var updated []AgentRunRow
	if err := tx.WithContext(ctx).Raw(query, args...).Scan(&updated).Error; err != nil {
		return nil, err
	}
	return updated, nil
}

// lockAdvisoryKeysTx acquires all transaction-scoped quota/session locks in
// one round trip. The keys are sorted before the VALUES list, so every batch
// uses the same lock order and cannot deadlock with another batch.
func lockAdvisoryKeysTx(ctx context.Context, tx *gorm.DB, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	sort.Strings(keys)
	placeholders := make([]string, len(keys))
	args := make([]any, len(keys))
	for i, key := range keys {
		placeholders[i] = "(?)"
		args[i] = key
	}
	query := "SELECT pg_advisory_xact_lock(hashtextextended(k, 0)) FROM (VALUES " +
		strings.Join(placeholders, ",") + ") AS v(k) ORDER BY k"
	return tx.WithContext(ctx).Exec(query, args...).Error
}

func claimDenial(row AgentRunRow, scope, metric string, limit, used float64, retryAt time.Time) domain.ClaimDenial {
	message := "You reached your daily " + metric + " budget. Try again after " + retryAt.Format("2006-01-02 15:04 MST") + "."
	if scope == domain.QuotaScopeAgent {
		message = "This agent reached its daily " + metric + " budget. Try again after " + retryAt.Format("2006-01-02 15:04 MST") + "."
	}
	return domain.ClaimDenial{
		Run: row.toDomain(),
		Err: &domain.BudgetError{
			Scope: scope, Metric: metric, Limit: limit, Used: used,
			RetryAt: retryAt, RetryAfter: time.Until(retryAt), Message: message,
		},
	}
}

func failQueuedTx(ctx context.Context, tx *gorm.DB, row AgentRunRow, budgetErr *domain.BudgetError, retryAt time.Time) error {
	if err := tx.WithContext(ctx).Model(&AgentRunRow{}).
		Where("id = ? AND status = ?", row.ID, domain.RunQueued).
		Updates(map[string]interface{}{
			"status": domain.RunFailed, "error_code": "budget_exceeded", "error_class": "budget",
			"last_error": truncateError(budgetErr.Error()), "finished_at": time.Now(),
			"retry_after_at": retryAt, "next_attempt_at": nil, "attempt_id": "", "lease_until": nil,
		}).Error; err != nil {
		return err
	}
	// The run left queued; rotate the head without changing its position.
	return removeQueueHeadTx(ctx, tx, row.RunClass, row.AgentID, false)
}

func int64Set(set map[int64]struct{}) []int64 {
	out := make([]int64, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	return out
}

func int64Keys(ids []int64) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		out = append(out, intKey(id))
	}
	return out
}

func runningCountsTx(ctx context.Context, tx *gorm.DB, column string, ids []int64) (map[int64]int, error) {
	out := make(map[int64]int, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	var rows []struct {
		ID int64
		N  int64
	}
	if err := tx.WithContext(ctx).Model(&AgentRunRow{}).
		Select(column+" AS id, count(*) AS n").
		Where(column+" IN ? AND status = ? AND (lease_until IS NULL OR lease_until > now())", ids, domain.RunRunning).
		Group(column).Scan(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		out[row.ID] = int(row.N)
	}
	return out, nil
}

func usageByKeysTx(ctx context.Context, tx *gorm.DB, day time.Time, scope string, keys []string) (map[string]domain.Usage, error) {
	out := make(map[string]domain.Usage, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	var rows []UsageRow
	if err := tx.WithContext(ctx).Where("day = ? AND scope = ? AND scope_key IN ?", dayKey(day), scope, keys).Find(&rows).Error; err != nil {
		return nil, err
	}
	for i := range rows {
		out[rows[i].ScopeKey] = rows[i].toDomain()
	}
	return out, nil
}

func earlierActiveRunTx(ctx context.Context, tx *gorm.DB, sessionID, topicSeq, runID uint64) (bool, error) {
	if sessionID == 0 {
		return false, nil
	}
	var row AgentRunRow
	err := tx.WithContext(ctx).Select("id").
		Where(`session_id = ? AND id <> ? AND (topic_seq < ? OR (topic_seq = ? AND id < ?))
		  AND status IN ?`, sessionID, runID, topicSeq, topicSeq, runID,
			[]string{domain.RunQueued, domain.RunRunning, domain.RunWaitingApproval}).
		Limit(1).Find(&row).Error
	if err != nil {
		return false, err
	}
	return row.ID != 0, nil
}

// EnqueueRunsWithQuota admits all targets of one trigger event in a single
// transaction. Sessions are upserted first, then user/agent/session locks are
// taken once in sorted order, daily usage and queue counts are read once per
// unique key, and the runs are inserted with the existing idempotency key.
// The global queue cap is a soft admission check: it no longer serializes every
// dispatcher on a single advisory lock.
func (s *Store) EnqueueRunsWithQuota(ctx context.Context, candidates []domain.EnqueueCandidate, day, retryAt time.Time, maxSessionQueued, maxGlobalQueued int) ([]domain.AdmissionResult, error) {
	results := make([]domain.AdmissionResult, len(candidates))
	if len(candidates) == 0 {
		return results, nil
	}
	now := time.Now()
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for i := range candidates {
			run := candidates[i].Run
			if run == nil {
				continue
			}
			if run.Status == "" {
				run.Status = domain.RunQueued
			}
			if run.CreatedAt.IsZero() {
				run.CreatedAt = now
			}
			session, err := getOrCreateSessionTx(ctx, tx, run.AgentID, run.ActorUserID, run.Topic)
			if err != nil {
				return err
			}
			run.SessionID = session.ID
		}

		keySet := make(map[string]struct{})
		userSet := make(map[int64]struct{})
		agentSet := make(map[int64]struct{})
		sessionSet := make(map[uint64]struct{})
		for _, candidate := range candidates {
			run := candidate.Run
			if run == nil {
				continue
			}
			userSet[run.ActorUserID] = struct{}{}
			agentSet[run.AgentID] = struct{}{}
			sessionSet[run.SessionID] = struct{}{}
			keySet["nonoka:quota:user:"+intKey(run.ActorUserID)] = struct{}{}
			keySet["nonoka:quota:agent:"+intKey(run.AgentID)] = struct{}{}
			if run.SessionID != 0 {
				keySet["nonoka:queue:session:"+strconv.FormatUint(run.SessionID, 10)] = struct{}{}
			}
		}
		keys := make([]string, 0, len(keySet))
		for key := range keySet {
			keys = append(keys, key)
		}
		if err := lockAdvisoryKeysTx(ctx, tx, keys); err != nil {
			return err
		}

		userIDs := int64Set(userSet)
		agentIDs := int64Set(agentSet)
		sessionIDs := make([]uint64, 0, len(sessionSet))
		for id := range sessionSet {
			sessionIDs = append(sessionIDs, id)
		}
		sort.Slice(sessionIDs, func(i, j int) bool { return sessionIDs[i] < sessionIDs[j] })

		userUsage, err := usageByKeysTx(ctx, tx, day, domain.QuotaScopeUser, int64Keys(userIDs))
		if err != nil {
			return err
		}
		agentUsage, err := usageByKeysTx(ctx, tx, day, domain.QuotaScopeAgent, int64Keys(agentIDs))
		if err != nil {
			return err
		}
		sessionQueued, err := activeSessionCountsTx(ctx, tx, sessionIDs)
		if err != nil {
			return err
		}
		globalQueued := int64(0)
		if maxGlobalQueued > 0 {
			if err := tx.Model(&AgentRunRow{}).
				Where("status IN ?", []string{domain.RunQueued, domain.RunRunning, domain.RunWaitingApproval}).
				Count(&globalQueued).Error; err != nil {
				return err
			}
		}

		for i, candidate := range candidates {
			run := candidate.Run
			if run == nil {
				continue
			}
			results[i].Run = run
			user := userUsage[intKey(run.ActorUserID)]
			agent := agentUsage[intKey(run.AgentID)]
			if over, metric, limit, used := runsExceeded(candidate.UserLimits, user); over {
				results[i].QuotaErr = newRunsQuotaError(domain.QuotaScopeUser, metric, limit, used, retryAt)
				continue
			}
			if over, metric, limit, used := runsExceeded(candidate.AgentLimits, agent); over {
				results[i].QuotaErr = newRunsQuotaError(domain.QuotaScopeAgent, metric, limit, used, retryAt)
				continue
			}
			if maxSessionQueued > 0 && sessionQueued[run.SessionID] >= int64(maxSessionQueued) {
				results[i].QuotaErr = &domain.QuotaError{
					Scope: "session", Metric: "queued_runs", Limit: float64(maxSessionQueued), Used: float64(sessionQueued[run.SessionID]),
					RetryAfter: 5 * time.Second, RetryAt: now.Add(5 * time.Second),
					Message: "This conversation already has too many queued agent runs. Please wait for the current run to finish.",
				}
				continue
			}
			if maxGlobalQueued > 0 && globalQueued >= int64(maxGlobalQueued) {
				results[i].QuotaErr = &domain.QuotaError{
					Scope: "global", Metric: "queued_runs", Limit: float64(maxGlobalQueued), Used: float64(globalQueued),
					RetryAfter: 10 * time.Second, RetryAt: now.Add(10 * time.Second),
					Message: "The agent queue is full. Please try again shortly.",
				}
				continue
			}

			row := agentRunRowFromDomain(*run)
			res := tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "event_id"}, {Name: "agent_id"}},
				DoNothing: true,
			}).Create(&row)
			if res.Error != nil {
				return res.Error
			}
			created := res.RowsAffected == 1
			results[i].Created = created
			if !created {
				continue
			}
			run.ID = row.ID
			sessionQueued[run.SessionID]++
			globalQueued++
			userUsage[intKey(run.ActorUserID)] = addRunUsage(user, 1)
			agentUsage[intKey(run.AgentID)] = addRunUsage(agent, 1)
		}

		userRuns := make(map[int64]int64)
		agentRuns := make(map[int64]int64)
		queueHeads := make(map[string]map[int64]int)
		for _, result := range results {
			if !result.Created || result.Run == nil {
				continue
			}
			userRuns[result.Run.ActorUserID]++
			agentRuns[result.Run.AgentID]++
			class := domain.NormalizeRunClass(result.Run.RunClass)
			if queueHeads[class] == nil {
				queueHeads[class] = make(map[int64]int)
			}
			queueHeads[class][result.Run.AgentID]++
		}
		for class, counts := range queueHeads {
			if err := addQueueHeadsTx(ctx, tx, class, counts); err != nil {
				return err
			}
		}
		if err := incrementDailyRunsBatchTx(ctx, tx, day, userRuns, agentRuns); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, transientOrDomain(err)
	}
	return results, nil
}

func getOrCreateSessionTx(ctx context.Context, tx *gorm.DB, agentID, actorID int64, topic string) (*domain.AgentSession, error) {
	now := time.Now()
	row := AgentSessionRow{AgentID: agentID, ActorUserID: actorID, Topic: topic, CreatedAt: now, UpdatedAt: now}
	err := tx.WithContext(ctx).Raw(`
		INSERT INTO agent_sessions (agent_id, actor_user_id, topic, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (agent_id, actor_user_id, topic)
		DO UPDATE SET updated_at = EXCLUDED.updated_at
		RETURNING id, agent_id, actor_user_id, topic, updated_at, created_at
	`, agentID, actorID, topic, now, now).Scan(&row).Error
	if err != nil {
		return nil, transientOrDomain(err)
	}
	session := row.toDomain()
	return &session, nil
}

func activeSessionCountsTx(ctx context.Context, tx *gorm.DB, sessionIDs []uint64) (map[uint64]int64, error) {
	out := make(map[uint64]int64, len(sessionIDs))
	if len(sessionIDs) == 0 {
		return out, nil
	}
	var rows []struct {
		SessionID uint64
		N         int64
	}
	if err := tx.WithContext(ctx).Model(&AgentRunRow{}).
		Select("session_id, count(*) AS n").
		Where("session_id IN ? AND status IN ?", sessionIDs,
			[]string{domain.RunQueued, domain.RunRunning, domain.RunWaitingApproval}).
		Group("session_id").Scan(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		out[row.SessionID] = row.N
	}
	return out, nil
}

func incrementDailyRunsBatchTx(ctx context.Context, tx *gorm.DB, day time.Time, userRuns, agentRuns map[int64]int64) error {
	userIDs := make([]int64, 0, len(userRuns))
	for id := range userRuns {
		userIDs = append(userIDs, id)
	}
	sort.Slice(userIDs, func(i, j int) bool { return userIDs[i] < userIDs[j] })
	agentIDs := make([]int64, 0, len(agentRuns))
	for id := range agentRuns {
		agentIDs = append(agentIDs, id)
	}
	sort.Slice(agentIDs, func(i, j int) bool { return agentIDs[i] < agentIDs[j] })
	for _, id := range userIDs {
		if err := incrementDailyRunsTx(ctx, tx, day, domain.QuotaScopeUser, intKey(id), userRuns[id]); err != nil {
			return err
		}
	}
	for _, id := range agentIDs {
		if err := incrementDailyRunsTx(ctx, tx, day, domain.QuotaScopeAgent, intKey(id), agentRuns[id]); err != nil {
			return err
		}
	}
	return nil
}

func incrementDailyRunsTx(ctx context.Context, tx *gorm.DB, day time.Time, scope, key string, runs int64) error {
	if runs <= 0 {
		return nil
	}
	return tx.WithContext(ctx).Exec(`
		INSERT INTO agent_usage_daily (day, scope, scope_key, runs, input_tokens, output_tokens, cost_usd, updated_at)
		VALUES (?, ?, ?, ?, 0, 0, 0, now())
		ON CONFLICT (day, scope, scope_key) DO UPDATE SET
			runs = agent_usage_daily.runs + EXCLUDED.runs,
			updated_at = now()
	`, dayKey(day), scope, key, runs).Error
}

func addRunUsage(usage domain.Usage, runs int64) domain.Usage {
	usage.Runs += runs
	return usage
}

func newRunsQuotaError(scope, metric string, limit, used float64, retryAt time.Time) *domain.QuotaError {
	message := "You reached your daily agent run limit. Try again tomorrow."
	if scope == domain.QuotaScopeAgent {
		message = "This agent reached its daily run limit. Try again tomorrow."
	}
	return &domain.QuotaError{
		Scope: scope, Metric: metric, Limit: limit, Used: used,
		RetryAfter: time.Until(retryAt), RetryAt: retryAt, Message: message,
	}
}

// EnqueueRunWithQuota admits a run at dispatch time. Daily run quotas and the
// per-session queue cap are checked under the same user/agent locks used by
// execution, so concurrent dispatchers cannot oversell them.
func (s *Store) EnqueueRunWithQuota(ctx context.Context, candidate *domain.AgentRun, day time.Time, retryAt time.Time, userLimits, agentLimits domain.QuotaLimits, maxSessionQueued, maxGlobalQueued int) (bool, *domain.QuotaError, error) {
	if candidate.Status == "" {
		candidate.Status = domain.RunQueued
	}
	if candidate.CreatedAt.IsZero() {
		candidate.CreatedAt = time.Now()
	}
	created := false
	var quotaErr *domain.QuotaError
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		locked := &Store{db: tx}
		session, err := locked.GetSession(ctx, candidate.AgentID, candidate.ActorUserID, candidate.Topic)
		if err != nil {
			return err
		}
		candidate.SessionID = session.ID
		locks := []string{
			"nonoka:quota:user:" + intKey(candidate.ActorUserID),
			"nonoka:quota:agent:" + intKey(candidate.AgentID),
			"nonoka:queue:session:" + strconv.FormatUint(session.ID, 10),
		}
		for _, key := range locks {
			if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", key).Error; err != nil {
				return err
			}
		}
		userUsage, err := usageTx(ctx, tx, day, domain.QuotaScopeUser, intKey(candidate.ActorUserID))
		if err != nil {
			return err
		}
		agentUsage, err := usageTx(ctx, tx, day, domain.QuotaScopeAgent, intKey(candidate.AgentID))
		if err != nil {
			return err
		}
		if over, metric, limit, used := runsExceeded(userLimits, userUsage); over {
			quotaErr = &domain.QuotaError{
				Scope: domain.QuotaScopeUser, Metric: metric, Limit: limit, Used: used,
				RetryAfter: time.Until(retryAt), RetryAt: retryAt,
				Message: "You reached your daily agent run limit. Try again tomorrow.",
			}
			return nil
		}
		if over, metric, limit, used := runsExceeded(agentLimits, agentUsage); over {
			quotaErr = &domain.QuotaError{
				Scope: domain.QuotaScopeAgent, Metric: metric, Limit: limit, Used: used,
				RetryAfter: time.Until(retryAt), RetryAt: retryAt,
				Message: "This agent reached its daily run limit. Try again tomorrow.",
			}
			return nil
		}
		if maxSessionQueued > 0 {
			var queued int64
			if err := tx.Model(&AgentRunRow{}).
				Where("session_id = ? AND status IN ?", session.ID, []string{domain.RunQueued, domain.RunRunning, domain.RunWaitingApproval}).
				Count(&queued).Error; err != nil {
				return err
			}
			if queued >= int64(maxSessionQueued) {
				quotaErr = &domain.QuotaError{
					Scope: "session", Metric: "queued_runs", Limit: float64(maxSessionQueued), Used: float64(queued),
					RetryAfter: 5 * time.Second, RetryAt: time.Now().Add(5 * time.Second),
					Message: "This conversation already has too many queued agent runs. Please wait for the current run to finish.",
				}
				return nil
			}
		}
		if maxGlobalQueued > 0 {
			if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", "nonoka:queue:global").Error; err != nil {
				return err
			}
			var queued int64
			if err := tx.Model(&AgentRunRow{}).
				Where("status IN ?", []string{domain.RunQueued, domain.RunRunning, domain.RunWaitingApproval}).
				Count(&queued).Error; err != nil {
				return err
			}
			if queued >= int64(maxGlobalQueued) {
				quotaErr = &domain.QuotaError{
					Scope: "global", Metric: "queued_runs", Limit: float64(maxGlobalQueued), Used: float64(queued),
					RetryAfter: 10 * time.Second, RetryAt: time.Now().Add(10 * time.Second),
					Message: "The agent queue is full. Please try again shortly.",
				}
				return nil
			}
		}
		row := agentRunRowFromDomain(*candidate)
		res := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "event_id"}, {Name: "agent_id"}},
			DoNothing: true,
		}).Create(&row)
		if res.Error != nil {
			return res.Error
		}
		created = res.RowsAffected == 1
		if created {
			candidate.ID = row.ID
			if err := addQueueHeadTx(ctx, tx, row.RunClass, candidate.AgentID); err != nil {
				return err
			}
			if err := locked.incrementDailyRuns(ctx, tx, day, candidate.ActorUserID, candidate.AgentID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, nil, transientOrDomain(err)
	}
	return created, quotaErr, nil
}

// EnqueueDeferredRun records a transiently deferred run and spends the daily
// run quota once, like any other accepted run. The replay loop picks it up
// after retryAt, so a queue-full admission is not permanently dropped.
func (s *Store) EnqueueDeferredRun(ctx context.Context, candidate *domain.AgentRun, day time.Time, retryAt time.Time, maxQueued int) error {
	if candidate.Status == "" {
		candidate.Status = domain.RunQueued
	}
	if candidate.CreatedAt.IsZero() {
		candidate.CreatedAt = time.Now()
	}
	candidate.NextAttemptAt = &retryAt
	return transientOrDomain(s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// A deferred row still occupies a queued slot. Allow at most 2x the
		// configured capacity so queue-full events are not dropped, while a
		// sustained flood applies backpressure through Kafka redelivery.
		if maxQueued > 0 {
			if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", "nonoka:queue:global").Error; err != nil {
				return err
			}
			var queued int64
			if err := tx.Model(&AgentRunRow{}).
				Where("status IN ?", []string{domain.RunQueued, domain.RunRunning, domain.RunWaitingApproval}).
				Count(&queued).Error; err != nil {
				return err
			}
			if queued > int64(maxQueued*2) {
				return &domain.QuotaError{
					Scope: "global", Metric: "queued_runs", Limit: float64(maxQueued * 2), Used: float64(queued),
					RetryAfter: 10 * time.Second, RetryAt: time.Now().Add(10 * time.Second),
					Message: "The agent queue is full. Please try again shortly.",
				}
			}
		}
		locked := &Store{db: tx}
		session, err := locked.GetSession(ctx, candidate.AgentID, candidate.ActorUserID, candidate.Topic)
		if err != nil {
			return err
		}
		candidate.SessionID = session.ID
		row := agentRunRowFromDomain(*candidate)
		res := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "event_id"}, {Name: "agent_id"}},
			DoNothing: true,
		}).Create(&row)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return nil
		}
		candidate.ID = row.ID
		if err := addQueueHeadTx(ctx, tx, row.RunClass, candidate.AgentID); err != nil {
			return err
		}
		return locked.incrementDailyRuns(ctx, tx, day, candidate.ActorUserID, candidate.AgentID)
	}))
}

// EnqueueRejectedRun records a terminal, non-executed run for visibility. It
// deliberately does not increment the daily run counters.
func (s *Store) EnqueueRejectedRun(ctx context.Context, candidate *domain.AgentRun, code, class, message string, retryAt *time.Time) error {
	candidate.Status = domain.RunFailed
	candidate.ErrorCode = code
	candidate.ErrorClass = class
	candidate.LastError = message
	candidate.RetryAfterAt = retryAt
	candidate.FinishedAt = ptrTimeValue(time.Now())
	if candidate.CreatedAt.IsZero() {
		candidate.CreatedAt = time.Now()
	}
	return transientOrDomain(s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		locked := &Store{db: tx}
		session, err := locked.GetSession(ctx, candidate.AgentID, candidate.ActorUserID, candidate.Topic)
		if err != nil {
			return err
		}
		candidate.SessionID = session.ID
		row := agentRunRowFromDomain(*candidate)
		res := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "event_id"}, {Name: "agent_id"}},
			DoNothing: true,
		}).Create(&row)
		if res.Error != nil {
			return res.Error
		}
		return nil
	}))
}

func countRunningTx(ctx context.Context, tx *gorm.DB, column string, id int64, excludeRunID uint64) (int, error) {
	var n int64
	err := tx.WithContext(ctx).Model(&AgentRunRow{}).
		Where(column+" = ? AND status = ? AND id <> ? AND (lease_until IS NULL OR lease_until > now())", id, domain.RunRunning, excludeRunID).
		Count(&n).Error
	return int(n), err
}

func usageTx(ctx context.Context, tx *gorm.DB, day time.Time, scope, key string) (domain.Usage, error) {
	var row UsageRow
	err := tx.WithContext(ctx).Where("day = ? AND scope = ? AND scope_key = ?", dayKey(day), scope, key).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.Usage{Day: day, Scope: scope, ScopeKey: key}, nil
	}
	if err != nil {
		return domain.Usage{}, err
	}
	return row.toDomain(), nil
}

func budgetExceeded(limits domain.QuotaLimits, usage domain.Usage) (bool, string, float64, float64) {
	tokens := usage.InputTokens + usage.OutputTokens
	if limits.DailyTokens > 0 && tokens >= limits.DailyTokens {
		return true, "tokens", float64(limits.DailyTokens), float64(tokens)
	}
	if limits.DailyCostUSD > 0 && usage.CostUSD >= limits.DailyCostUSD {
		return true, "cost", limits.DailyCostUSD, usage.CostUSD
	}
	return false, "", 0, 0
}

func runsExceeded(limits domain.QuotaLimits, usage domain.Usage) (bool, string, float64, float64) {
	if limits.DailyRuns > 0 && usage.Runs >= int64(limits.DailyRuns) {
		return true, "runs", float64(limits.DailyRuns), float64(usage.Runs)
	}
	return false, "", 0, 0
}

func nextDayRetry(day time.Time, loc *time.Location) time.Duration {
	next := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, loc).AddDate(0, 0, 1)
	return time.Until(next)
}

func nextDayRetryAt(day time.Time, loc *time.Location) time.Time {
	return time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, loc).AddDate(0, 0, 1)
}

func ptrTimeValue(t time.Time) *time.Time { return &t }

// FailQueuedRun terminal-fails a run that has not been claimed (for example a
// daily budget denial). It never touches a running attempt.
func (s *Store) FailQueuedRun(ctx context.Context, runID uint64, code, class, message string, retryAt *time.Time) error {
	var rows []AgentRunRow
	res := s.db.WithContext(ctx).Raw(`
		UPDATE agent_runs
		SET status = ?, error_code = ?, error_class = ?, last_error = ?, finished_at = now(),
		    next_attempt_at = NULL, attempt_id = '', lease_until = NULL, retry_after_at = ?
		WHERE id = ? AND status = ?
		RETURNING *`,
		domain.RunFailed, code, class, truncateError(message), retryAt, runID, domain.RunQueued,
	).Scan(&rows)
	if res.Error != nil {
		return transientOrDomain(res.Error)
	}
	if len(rows) > 0 {
		_ = removeQueueHeadTx(ctx, s.db, rows[0].RunClass, rows[0].AgentID, false)
	}
	return nil
}

// ClaimQuotaNotice returns true when a (agent, topic, code) notice should be
// sent. The upsert is atomic across workers and survives Redis restarts.
func (s *Store) ClaimQuotaNotice(ctx context.Context, agentID int64, topic, code string, window time.Duration) (bool, error) {
	if window <= 0 {
		window = 10 * time.Minute
	}
	res := s.db.WithContext(ctx).Exec(`
		INSERT INTO agent_quota_notices (agent_id, topic, error_code, last_sent_at)
		VALUES (?, ?, ?, now())
		ON CONFLICT (agent_id, topic, error_code) DO UPDATE
		SET last_sent_at = now()
		WHERE agent_quota_notices.last_sent_at < now() - (? * interval '1 millisecond')
	`, agentID, topic, code, window.Milliseconds())
	if res.Error != nil {
		return false, transientOrDomain(res.Error)
	}
	return res.RowsAffected > 0, nil
}
