package agentdata

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"

	"gorm.io/gorm"
)

// terminalRunStatusSQL is inlined (instead of bound parameters) so the planner
// can prove the partial-index predicate on idx_agent_runs_terminal_retention.
// TestRetentionTerminalStatusSQL keeps it in sync with the domain constants.
const terminalRunStatusSQL = "status IN ('completed', 'failed', 'cancelled')"

const retentionRunLockClause = " FOR UPDATE SKIP LOCKED"

// DeleteExpiredTerminalRuns deletes at most one bounded batch of terminal runs
// whose COALESCE(finished_at, created_at) is older than the cutoff. Runs are
// selected with FOR UPDATE SKIP LOCKED so concurrent maintenance workers make
// progress on disjoint batches. Child rows are removed in the same transaction
// as the run row; usage events are deliberately left untouched.
//
// When archive is non-nil it is called inside the transaction before any row is
// deleted. Returning an error aborts the whole batch, so a durable archiver
// must either succeed or leave no partially visible archive. A commit failure
// after a successful archive can produce a duplicate archive file on retry;
// archive consumers should deduplicate by run ID.
func (s *Store) DeleteExpiredTerminalRuns(ctx context.Context, opts domain.RunRetentionOptions, archive func(context.Context, domain.RetentionArchiveBatch) error) (domain.RunRetentionResult, error) {
	opts, err := normalizeRunRetention(opts)
	if err != nil {
		return domain.RunRetentionResult{}, err
	}
	result := domain.RunRetentionResult{
		DryRun: opts.DryRun, Cutoff: opts.Cutoff, BatchSize: opts.BatchSize,
	}
	if opts.DryRun {
		ids, err := expiredTerminalRunIDs(ctx, s.db, opts.Cutoff, opts.BatchSize, false)
		if err != nil {
			return result, transientOrDomain(err)
		}
		counts, err := countRunChildren(ctx, s.db, ids, opts.IncludeTurns)
		if err != nil {
			return result, transientOrDomain(err)
		}
		counts.Runs = int64(len(ids))
		result.Counts = counts
		return result, nil
	}

	var counts domain.RunRetentionCounts
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		ids, err := expiredTerminalRunIDs(ctx, tx, opts.Cutoff, opts.BatchSize, true)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		if archive != nil {
			batch, err := loadRetentionArchive(ctx, tx, ids, opts.IncludeTurns)
			if err != nil {
				return err
			}
			if err := archive(ctx, batch); err != nil {
				return fmt.Errorf("archive retention batch: %w", err)
			}
		}
		counts, err = deleteRunChildrenTx(ctx, tx, ids, opts.IncludeTurns)
		if err != nil {
			return err
		}
		counts.Runs, err = deleteTerminalRunsTx(ctx, tx, ids, opts.Cutoff)
		return err
	})
	if err != nil {
		return domain.RunRetentionResult{}, transientOrDomain(err)
	}
	result.Counts = counts
	return result, nil
}

// DeleteUsageEventsBefore deletes at most one bounded batch of usage events
// older than cutoff. It is independent of run retention so cost accounting
// outlives deleted runs. Call ReconcileUsageDaily for every closed day before
// its events are purged; deleting events first makes that day's tokens and
// cost unrecoverable.
func (s *Store) DeleteUsageEventsBefore(ctx context.Context, cutoff time.Time, batch int, dryRun bool) (domain.UsageEventRetentionResult, error) {
	if cutoff.IsZero() {
		return domain.UsageEventRetentionResult{}, errors.New("usage retention cutoff is required")
	}
	batch = clampRetentionBatch(batch)
	result := domain.UsageEventRetentionResult{DryRun: dryRun, Cutoff: cutoff, BatchSize: batch}
	if dryRun {
		var n int64
		err := s.db.WithContext(ctx).Raw(`
			SELECT COUNT(*) FROM (
				SELECT id FROM agent_usage_events
				WHERE created_at < ?
				ORDER BY created_at, id
				LIMIT ?
			) AS candidates`, cutoff, batch).Scan(&n).Error
		if err != nil {
			return result, transientOrDomain(err)
		}
		result.Events = n
		return result, nil
	}
	var deleted int64
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Exec(`
			WITH doomed AS (
				SELECT id FROM agent_usage_events
				WHERE created_at < ?
				ORDER BY created_at, id
				LIMIT ?
				FOR UPDATE SKIP LOCKED
			)
			DELETE FROM agent_usage_events e
			USING doomed
			WHERE e.id = doomed.id`, cutoff, batch)
		if res.Error != nil {
			return res.Error
		}
		deleted = res.RowsAffected
		return nil
	})
	if err != nil {
		return domain.UsageEventRetentionResult{}, transientOrDomain(err)
	}
	result.Events = deleted
	return result, nil
}

// ReconcileUsageDaily recomputes input_tokens, output_tokens and cost_usd for
// one closed day from agent_usage_events. dayStart must be local midnight in
// the quota timezone; [dayStart, dayStart+24h) is the event window and
// dayStart's calendar date is the agent_usage_daily key. The runs column is
// never modified. Calling it repeatedly is idempotent.
func (s *Store) ReconcileUsageDaily(ctx context.Context, dayStart time.Time) (domain.UsageReconciliation, error) {
	if dayStart.IsZero() {
		return domain.UsageReconciliation{}, errors.New("reconciliation day is required")
	}
	dayEnd := dayStart.AddDate(0, 0, 1)
	result := domain.UsageReconciliation{Day: dayStart}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Serialize concurrent reconciliations of the same day. Two jobs
		// interleaving the zero-then-upsert sequence could otherwise deadlock
		// on the shared daily rows.
		if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))",
			"agent:usage:reconcile:"+dayKey(dayStart)).Error; err != nil {
			return err
		}
		var totals struct {
			Events       int64   `gorm:"column:events"`
			InputTokens  int64   `gorm:"column:input_tokens"`
			OutputTokens int64   `gorm:"column:output_tokens"`
			CostUSD      float64 `gorm:"column:cost_usd"`
		}
		if err := tx.Raw(`
			SELECT COUNT(*) AS events,
			       COALESCE(SUM(input_tokens), 0) AS input_tokens,
			       COALESCE(SUM(output_tokens), 0) AS output_tokens,
			       COALESCE(SUM(cost_usd), 0) AS cost_usd
			FROM agent_usage_events
			WHERE created_at >= ? AND created_at < ?`, dayStart, dayEnd).Scan(&totals).Error; err != nil {
			return err
		}
		result.Events = totals.Events
		result.InputTokens = totals.InputTokens
		result.OutputTokens = totals.OutputTokens
		result.CostUSD = totals.CostUSD

		// Clear only the mutable metrics; runs represents admission and must
		// survive a recomputation.
		if err := tx.Exec(`
			UPDATE agent_usage_daily
			SET input_tokens = 0, output_tokens = 0, cost_usd = 0, updated_at = now()
			WHERE day = ?`, dayKey(dayStart)).Error; err != nil {
			return err
		}
		res := tx.Exec(`
			INSERT INTO agent_usage_daily (day, scope, scope_key, runs, input_tokens, output_tokens, cost_usd, updated_at)
			SELECT ?, scope, scope_key, 0,
			       SUM(input_tokens), SUM(output_tokens), SUM(cost_usd), now()
			FROM (
				SELECT 'user' AS scope, actor_user_id::text AS scope_key,
				       input_tokens, output_tokens, cost_usd
				FROM agent_usage_events
				WHERE created_at >= ? AND created_at < ?
				UNION ALL
				SELECT 'agent' AS scope, agent_id::text AS scope_key,
				       input_tokens, output_tokens, cost_usd
				FROM agent_usage_events
				WHERE created_at >= ? AND created_at < ?
			) AS events
			GROUP BY scope, scope_key
			ON CONFLICT (day, scope, scope_key) DO UPDATE SET
				input_tokens = EXCLUDED.input_tokens,
				output_tokens = EXCLUDED.output_tokens,
				cost_usd = EXCLUDED.cost_usd,
				updated_at = now()`,
			dayKey(dayStart), dayStart, dayEnd, dayStart, dayEnd)
		if res.Error != nil {
			return res.Error
		}
		result.Rows = res.RowsAffected
		return nil
	})
	if err != nil {
		return domain.UsageReconciliation{}, transientOrDomain(err)
	}
	return result, nil
}

// RetentionStats reports table sizes, planner row estimates and the oldest
// retained timestamp for the agent tables touched by retention. Counts are
// estimates (pg_class.reltuples); sizes use pg_total_relation_size.
func (s *Store) RetentionStats(ctx context.Context) (domain.RetentionStats, error) {
	type tableSpec struct {
		name    string
		oldestQ string
	}
	specs := []tableSpec{
		{"agent_runs", "SELECT MIN(COALESCE(finished_at, created_at)) AS oldest_at FROM agent_runs WHERE " + terminalRunStatusSQL},
		{"agent_run_steps", "SELECT MIN(created_at) AS oldest_at FROM agent_run_steps"},
		{"agent_run_citations", "SELECT MIN(created_at) AS oldest_at FROM agent_run_citations"},
		{"agent_tool_invocations", "SELECT MIN(created_at) AS oldest_at FROM agent_tool_invocations"},
		{"agent_approvals", "SELECT MIN(created_at) AS oldest_at FROM agent_approvals"},
		{"agent_checkpoints", "SELECT MIN(created_at) AS oldest_at FROM agent_checkpoints"},
		{"agent_turns", "SELECT MIN(created_at) AS oldest_at FROM agent_turns"},
		{"agent_usage_events", "SELECT MIN(created_at) AS oldest_at FROM agent_usage_events"},
		{"agent_usage_daily", "SELECT MIN(day)::timestamp AS oldest_at FROM agent_usage_daily"},
	}
	names := make([]string, 0, len(specs))
	for _, spec := range specs {
		names = append(names, spec.name)
	}

	var stats domain.RetentionStats
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var sizes []struct {
			TableName     string `gorm:"column:table_name"`
			TotalBytes    int64  `gorm:"column:total_bytes"`
			EstimatedRows int64  `gorm:"column:estimated_rows"`
		}
		if err := tx.Raw(`
			SELECT c.relname AS table_name,
			       pg_total_relation_size(c.oid) AS total_bytes,
			       GREATEST(c.reltuples, 0)::bigint AS estimated_rows
			FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = current_schema()
			  AND c.relname IN ?`, names).Scan(&sizes).Error; err != nil {
			return err
		}
		byName := make(map[string]domain.RetentionTableStats, len(sizes))
		for _, row := range sizes {
			byName[row.TableName] = domain.RetentionTableStats{
				Table: row.TableName, TotalBytes: row.TotalBytes, EstimatedRows: row.EstimatedRows,
			}
		}
		stats.Tables = make([]domain.RetentionTableStats, 0, len(specs))
		for _, spec := range specs {
			entry := byName[spec.name]
			entry.Table = spec.name
			var oldest struct {
				OldestAt *time.Time `gorm:"column:oldest_at"`
			}
			if err := tx.Raw(spec.oldestQ).Scan(&oldest).Error; err != nil {
				return err
			}
			entry.OldestAt = oldest.OldestAt
			stats.Tables = append(stats.Tables, entry)
		}
		return nil
	})
	if err != nil {
		return domain.RetentionStats{}, transientOrDomain(err)
	}
	return stats, nil
}

func normalizeRunRetention(opts domain.RunRetentionOptions) (domain.RunRetentionOptions, error) {
	if opts.Cutoff.IsZero() {
		return opts, errors.New("run retention cutoff is required")
	}
	opts.BatchSize = clampRetentionBatch(opts.BatchSize)
	return opts, nil
}

func clampRetentionBatch(batch int) int {
	if batch <= 0 {
		return domain.DefaultRetentionBatchSize
	}
	if batch > domain.MaxRetentionBatchSize {
		return domain.MaxRetentionBatchSize
	}
	return batch
}

func expiredTerminalRunIDs(ctx context.Context, db *gorm.DB, cutoff time.Time, batch int, lock bool) ([]uint64, error) {
	query := `
		SELECT id FROM agent_runs
		WHERE ` + terminalRunStatusSQL + `
		  AND COALESCE(finished_at, created_at) < ?
		ORDER BY COALESCE(finished_at, created_at), id
		LIMIT ?`
	if lock {
		query += retentionRunLockClause
	}
	var rows []struct {
		ID uint64 `gorm:"column:id"`
	}
	if err := db.WithContext(ctx).Raw(query, cutoff, batch).Scan(&rows).Error; err != nil {
		return nil, err
	}
	ids := make([]uint64, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	return ids, nil
}

func countRunChildren(ctx context.Context, db *gorm.DB, ids []uint64, includeTurns bool) (domain.RunRetentionCounts, error) {
	var counts domain.RunRetentionCounts
	if len(ids) == 0 {
		return counts, nil
	}
	tables := []struct {
		name string
		dest *int64
	}{
		{"agent_run_steps", &counts.RunSteps},
		{"agent_run_citations", &counts.RunCitations},
		{"agent_tool_invocations", &counts.ToolInvocations},
		{"agent_approvals", &counts.Approvals},
		{"agent_checkpoints", &counts.Checkpoints},
	}
	if includeTurns {
		tables = append(tables, struct {
			name string
			dest *int64
		}{"agent_turns", &counts.Turns})
	}
	for _, table := range tables {
		var n int64
		if err := db.WithContext(ctx).Table(table.name).Where("run_id IN ?", ids).Count(&n).Error; err != nil {
			return domain.RunRetentionCounts{}, fmt.Errorf("count %s: %w", table.name, err)
		}
		*table.dest = n
	}
	return counts, nil
}

func deleteRunChildrenTx(ctx context.Context, tx *gorm.DB, ids []uint64, includeTurns bool) (domain.RunRetentionCounts, error) {
	var counts domain.RunRetentionCounts
	deletes := []struct {
		name string
		dest *int64
		row  interface{}
	}{
		{"agent_run_citations", &counts.RunCitations, &AgentRunCitationRow{}},
		{"agent_run_steps", &counts.RunSteps, &AgentRunStepRow{}},
		{"agent_tool_invocations", &counts.ToolInvocations, &ToolInvocationRow{}},
		{"agent_approvals", &counts.Approvals, &AgentApprovalRow{}},
		{"agent_checkpoints", &counts.Checkpoints, &AgentCheckpointRow{}},
	}
	if includeTurns {
		deletes = append(deletes, struct {
			name string
			dest *int64
			row  interface{}
		}{"agent_turns", &counts.Turns, &AgentTurnRow{}})
	}
	for _, del := range deletes {
		res := tx.WithContext(ctx).Where("run_id IN ?", ids).Delete(del.row)
		if res.Error != nil {
			return domain.RunRetentionCounts{}, fmt.Errorf("delete %s: %w", del.name, res.Error)
		}
		*del.dest = res.RowsAffected
	}
	return counts, nil
}

func deleteTerminalRunsTx(ctx context.Context, tx *gorm.DB, ids []uint64, cutoff time.Time) (int64, error) {
	// Recheck status and cutoff under the row locks. This is redundant with the
	// candidate selection but keeps the delete safe if the predicate changes.
	res := tx.WithContext(ctx).Exec(`
		DELETE FROM agent_runs
		WHERE id IN ?
		  AND `+terminalRunStatusSQL+`
		  AND COALESCE(finished_at, created_at) < ?`, ids, cutoff)
	if res.Error != nil {
		return 0, res.Error
	}
	return res.RowsAffected, nil
}

func loadRetentionArchive(ctx context.Context, tx *gorm.DB, ids []uint64, includeTurns bool) (domain.RetentionArchiveBatch, error) {
	batch := domain.RetentionArchiveBatch{}
	var runRows []AgentRunRow
	if err := tx.WithContext(ctx).Where("id IN ?", ids).Order("id asc").Find(&runRows).Error; err != nil {
		return batch, fmt.Errorf("load runs: %w", err)
	}
	batch.Runs = make([]domain.AgentRun, 0, len(runRows))
	for i := range runRows {
		batch.Runs = append(batch.Runs, runRows[i].toDomain())
	}

	var stepRows []AgentRunStepRow
	if err := tx.WithContext(ctx).Where("run_id IN ?", ids).Order("run_id asc, id asc").Find(&stepRows).Error; err != nil {
		return batch, fmt.Errorf("load run steps: %w", err)
	}
	batch.Steps = make([]domain.AgentRunStep, 0, len(stepRows))
	for i := range stepRows {
		batch.Steps = append(batch.Steps, stepRows[i].toDomain())
	}

	var citationRows []AgentRunCitationRow
	if err := tx.WithContext(ctx).Where("run_id IN ?", ids).Order("run_id asc, id asc").Find(&citationRows).Error; err != nil {
		return batch, fmt.Errorf("load run citations: %w", err)
	}
	batch.Citations = make([]domain.AgentRunCitation, 0, len(citationRows))
	for i := range citationRows {
		batch.Citations = append(batch.Citations, citationRows[i].toDomain())
	}

	var invocationRows []ToolInvocationRow
	if err := tx.WithContext(ctx).Where("run_id IN ?", ids).Order("run_id asc, id asc").Find(&invocationRows).Error; err != nil {
		return batch, fmt.Errorf("load tool invocations: %w", err)
	}
	batch.ToolInvocations = make([]domain.ToolInvocation, 0, len(invocationRows))
	for i := range invocationRows {
		batch.ToolInvocations = append(batch.ToolInvocations, invocationRows[i].toDomain())
	}

	var approvalRows []AgentApprovalRow
	if err := tx.WithContext(ctx).Where("run_id IN ?", ids).Order("run_id asc, id asc").Find(&approvalRows).Error; err != nil {
		return batch, fmt.Errorf("load approvals: %w", err)
	}
	batch.Approvals = make([]domain.AgentApproval, 0, len(approvalRows))
	for i := range approvalRows {
		batch.Approvals = append(batch.Approvals, approvalRows[i].toDomain())
	}

	var checkpointRows []struct {
		ID           uint64    `gorm:"column:id"`
		RunID        uint64    `gorm:"column:run_id"`
		CheckpointID string    `gorm:"column:checkpoint_id"`
		StateBytes   int       `gorm:"column:state_bytes"`
		CreatedAt    time.Time `gorm:"column:created_at"`
		ExpiresAt    time.Time `gorm:"column:expires_at"`
	}
	if err := tx.WithContext(ctx).Table("agent_checkpoints").
		Select("id, run_id, checkpoint_id, COALESCE(octet_length(state), 0) AS state_bytes, COALESCE(created_at, expires_at) AS created_at, expires_at").
		Where("run_id IN ?", ids).Order("run_id asc, id asc").Scan(&checkpointRows).Error; err != nil {
		return batch, fmt.Errorf("load checkpoints: %w", err)
	}
	batch.Checkpoints = make([]domain.RetentionCheckpoint, 0, len(checkpointRows))
	for _, row := range checkpointRows {
		batch.Checkpoints = append(batch.Checkpoints, domain.RetentionCheckpoint{
			ID: row.ID, RunID: row.RunID, CheckpointID: row.CheckpointID,
			StateBytes: row.StateBytes, CreatedAt: row.CreatedAt, ExpiresAt: row.ExpiresAt,
		})
	}

	if includeTurns {
		var turnRows []AgentTurnRow
		if err := tx.WithContext(ctx).Where("run_id IN ?", ids).Order("run_id asc, id asc").Find(&turnRows).Error; err != nil {
			return batch, fmt.Errorf("load turns: %w", err)
		}
		batch.Turns = make([]domain.AgentTurn, 0, len(turnRows))
		for i := range turnRows {
			batch.Turns = append(batch.Turns, turnRows[i].toDomain())
		}
	}
	return batch, nil
}
