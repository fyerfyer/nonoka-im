package agentdata

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"

	"gorm.io/gorm"
)

// QueueHeadKey identifies one virtual per-agent queue.
type QueueHeadKey struct {
	AgentID  int64
	RunClass string
}

type queueHeadRow struct {
	AgentID       int64      `gorm:"column:agent_id"`
	RunClass      string     `gorm:"column:run_class"`
	QueuedCount   int        `gorm:"column:queued_count"`
	LastClaimedAt *time.Time `gorm:"column:last_claimed_at"`
}

// addQueueHeadsTx increments the virtual queue count for each agent. The
// caller must already hold the relevant run enrollment lock or run claims; the
// head count is reconciled by RepairQueueHeads if a crash drops a write.
func addQueueHeadsTx(ctx context.Context, tx *gorm.DB, class string, counts map[int64]int) error {
	if len(counts) == 0 {
		return nil
	}
	class = domain.NormalizeRunClass(class)
	ids := make([]int64, 0, len(counts))
	for id, n := range counts {
		if id > 0 && n > 0 {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	placeholders := make([]string, 0, len(ids))
	args := make([]any, 0, len(ids)*2)
	for _, id := range ids {
		placeholders = append(placeholders, "(?, ?, ?)")
		args = append(args, id, class, counts[id])
	}
	query := `INSERT INTO agent_queue_heads (agent_id, run_class, queued_count)
		VALUES ` + strings.Join(placeholders, ",") + `
		ON CONFLICT (agent_id, run_class) DO UPDATE
		SET queued_count = agent_queue_heads.queued_count + EXCLUDED.queued_count,
		    updated_at = now()`
	return tx.WithContext(ctx).Exec(query, args...).Error
}

// removeQueueHeadsTx decrements counts and rotates the selected agents to the
// back of the fair queue. Decrementing below zero is clamped so a repair can
// recover from a missed transition without making a run unschedulable.
func removeQueueHeadsTx(ctx context.Context, tx *gorm.DB, class string, counts map[int64]int, touch bool) error {
	if len(counts) == 0 {
		return nil
	}
	class = domain.NormalizeRunClass(class)
	ids := make([]int64, 0, len(counts))
	for id, n := range counts {
		if id > 0 && n > 0 {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	placeholders := make([]string, 0, len(ids))
	args := make([]any, 0, len(ids)*3)
	for _, id := range ids {
		placeholders = append(placeholders, "(?::bigint, ?::text, ?::integer)")
		args = append(args, id, class, counts[id])
	}
	touchSQL := ""
	if touch {
		touchSQL = ", last_claimed_at = now()"
	}
	query := `UPDATE agent_queue_heads AS h
		SET queued_count = GREATEST(h.queued_count - v.n, 0),
		    updated_at = now()` + touchSQL + `
		FROM (VALUES ` + strings.Join(placeholders, ",") + `) AS v(agent_id, run_class, n)
		WHERE h.agent_id = v.agent_id AND h.run_class = v.run_class`
	return tx.WithContext(ctx).Exec(query, args...).Error
}

func addQueueHeadTx(ctx context.Context, tx *gorm.DB, class string, agentID int64) error {
	return addQueueHeadsTx(ctx, tx, class, map[int64]int{agentID: 1})
}

func removeQueueHeadTx(ctx context.Context, tx *gorm.DB, class string, agentID int64, touch bool) error {
	return removeQueueHeadsTx(ctx, tx, class, map[int64]int{agentID: 1}, touch)
}

func removeClaimedQueueHeadsTx(ctx context.Context, tx *gorm.DB, runs []domain.AgentRun) error {
	if len(runs) == 0 {
		return nil
	}
	byClass := make(map[string]map[int64]int)
	for _, run := range runs {
		class := domain.NormalizeRunClass(run.RunClass)
		if byClass[class] == nil {
			byClass[class] = make(map[int64]int)
		}
		byClass[class][run.AgentID]++
	}
	for class, counts := range byClass {
		if err := removeQueueHeadsTx(ctx, tx, class, counts, true); err != nil {
			return err
		}
	}
	return nil
}

// TouchQueueHeads rotates the selected heads even when their runs could not be
// claimed because of an agent/user concurrency cap. Without this, a saturated
// agent at the front of the LRU could hide every other agent.
func (s *Store) TouchQueueHeads(ctx context.Context, class string, agentIDs []int64) error {
	if len(agentIDs) == 0 {
		return nil
	}
	class = domain.NormalizeRunClass(class)
	ids := uniquePositiveIDs(agentIDs)
	if len(ids) == 0 {
		return nil
	}
	placeholders := make([]string, 0, len(ids))
	args := make([]any, 0, len(ids)+1)
	for _, id := range ids {
		placeholders = append(placeholders, "?")
		args = append(args, id)
	}
	args = append(args, class)
	query := `UPDATE agent_queue_heads
		SET last_claimed_at = now(), updated_at = now()
		WHERE agent_id IN (` + strings.Join(placeholders, ",") + `) AND run_class = ?`
	return transientOrDomain(s.db.WithContext(ctx).Exec(query, args...).Error)
}

// RepairQueueHeads reconciles the virtual queue counters with agent_runs.
// This is deliberately idempotent and safe to run while workers are claiming;
// it is used at startup and by the periodic maintenance loop.
func (s *Store) RepairQueueHeads(ctx context.Context) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.WithContext(ctx).Exec(`
			INSERT INTO agent_queue_heads (agent_id, run_class, queued_count, updated_at)
			SELECT agent_id, run_class, count(*), now()
			FROM agent_runs
			WHERE status = ?
			GROUP BY agent_id, run_class
			ON CONFLICT (agent_id, run_class) DO UPDATE
			SET queued_count = CASE
			    -- A head touched by an enqueue/claim within the last minute is
			    -- live. Only raise its count from the snapshot; writing a stale
			    -- lower count would hide queued work until the next repair.
			    WHEN agent_queue_heads.updated_at > now() - interval '1 minute'
			        THEN GREATEST(agent_queue_heads.queued_count, EXCLUDED.queued_count)
			    ELSE EXCLUDED.queued_count
			END
		`, domain.RunQueued).Error; err != nil {
			return err
		}
		// Empty heads are harmless (the scheduler filters queued_count > 0),
		// but old ones should not accumulate forever. The age guard also
		// avoids a race with an enqueue that just upserted a head.
		return tx.WithContext(ctx).Exec(`
			DELETE FROM agent_queue_heads h
			WHERE h.queued_count = 0
			  AND h.updated_at < now() - interval '1 hour'
			  AND NOT EXISTS (
			    SELECT 1 FROM agent_runs r
			    WHERE r.agent_id = h.agent_id AND r.run_class = h.run_class AND r.status = ?
			  )
		`, domain.RunQueued).Error
	})
}

func uniquePositiveIDs(ids []int64) []int64 {
	seen := make(map[int64]struct{}, len(ids))
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// QueueStatsForClass returns the queued depth and oldest age for one class.
func (s *Store) QueueStatsForClass(ctx context.Context, class string) (int64, time.Duration, error) {
	var row struct {
		Queued int64
		Oldest *time.Time
	}
	err := s.db.WithContext(ctx).Model(&AgentRunRow{}).
		Select("count(*) AS queued, min(created_at) AS oldest").
		Where("status = ? AND run_class = ?", domain.RunQueued, domain.NormalizeRunClass(class)).
		Scan(&row).Error
	if err != nil {
		return 0, 0, transientOrDomain(err)
	}
	if row.Oldest == nil {
		return 0, 0, nil
	}
	return row.Queued, time.Since(*row.Oldest), nil
}

// QueueHeadCount is the number of non-empty virtual queues for one class.
func (s *Store) QueueHeadCount(ctx context.Context, class string) (int64, error) {
	var n int64
	err := s.db.WithContext(ctx).Table("agent_queue_heads").
		Where("run_class = ? AND queued_count > 0", domain.NormalizeRunClass(class)).
		Count(&n).Error
	return n, transientOrDomain(err)
}

type fairRunRow struct {
	AgentRunRow
	LastClaimedAt *time.Time `gorm:"column:last_claimed_at"`
	FairRank      int        `gorm:"column:fair_rank"`
}

// QueuedRunsFair returns a round-robin candidate set across active agents.
// One head per agent is selected by least-recently-claimed, then up to
// perAgent due runs are read from each head. The final order interleaves the
// first run of every selected agent before the second run of any agent, so a
// single backlog cannot fill the candidate window.
//
// This deliberately does not use a window function directly over agent_runs:
// PARTITION BY over a large queued backlog degrades as the backlog grows and
// cannot be combined with FOR UPDATE. The small window here only covers
// headLimit*perAgent candidates.
func (s *Store) QueuedRunsFair(ctx context.Context, class string, headLimit, perAgent, limit int) (domain.FairCandidates, error) {
	class = domain.NormalizeRunClass(class)
	if headLimit <= 0 {
		headLimit = 64
	}
	if perAgent <= 0 {
		perAgent = 4
	}
	if limit <= 0 {
		limit = 64
	}
	var headRows []queueHeadRow
	if err := s.db.WithContext(ctx).Table("agent_queue_heads").
		Where("run_class = ? AND queued_count > 0", class).
		Order("last_claimed_at ASC NULLS FIRST, agent_id ASC").
		Limit(headLimit).Find(&headRows).Error; err != nil {
		return domain.FairCandidates{}, transientOrDomain(err)
	}
	if len(headRows) == 0 {
		return domain.FairCandidates{}, nil
	}
	heads := make([]domain.QueueHead, 0, len(headRows))
	for _, row := range headRows {
		heads = append(heads, domain.QueueHead{
			AgentID: row.AgentID, RunClass: row.RunClass,
			QueuedCount: row.QueuedCount, LastClaimedAt: row.LastClaimedAt,
		})
	}
	var rows []fairRunRow
	err := s.db.WithContext(ctx).Raw(`
		WITH heads AS (
			SELECT agent_id, last_claimed_at
			FROM agent_queue_heads
			WHERE run_class = ? AND queued_count > 0
			ORDER BY last_claimed_at ASC NULLS FIRST, agent_id ASC
			LIMIT ?
		), ranked AS (
			SELECT r.*, h.last_claimed_at,
			       row_number() OVER (PARTITION BY h.agent_id ORDER BY r.created_at ASC, r.id ASC) AS fair_rank
			FROM heads h
			JOIN LATERAL (
				SELECT r.*
				FROM agent_runs r
				WHERE r.agent_id = h.agent_id
				  AND r.run_class = ?
				  AND r.status = ?
				  AND (r.next_attempt_at IS NULL OR r.next_attempt_at <= now())
				  AND NOT EXISTS (
				    SELECT 1 FROM agent_runs p
				    WHERE p.session_id = r.session_id
				      AND p.id <> r.id
				      AND (p.topic_seq < r.topic_seq OR (p.topic_seq = r.topic_seq AND p.id < r.id))
				      AND p.status IN (?, ?, ?)
				  )
				ORDER BY r.created_at ASC, r.id ASC
				LIMIT ?
			) r ON true
		)
		SELECT * FROM ranked
		ORDER BY fair_rank ASC, last_claimed_at ASC NULLS FIRST, created_at ASC, id ASC
		LIMIT ?`,
		class, headLimit, class, domain.RunQueued,
		domain.RunQueued, domain.RunRunning, domain.RunWaitingApproval,
		perAgent, limit,
	).Scan(&rows).Error
	if err != nil {
		return domain.FairCandidates{}, transientOrDomain(err)
	}
	runs := make([]domain.AgentRun, 0, len(rows))
	for i := range rows {
		runs = append(runs, rows[i].toDomain())
	}
	return domain.FairCandidates{Runs: runs, Heads: heads}, nil
}

// QueuedRunsClassic is the FIFO fallback used when the fair scheduler is
// disabled. It retains the old global ordering but filters by class.
func (s *Store) QueuedRunsClassic(ctx context.Context, class string, limit int) ([]domain.AgentRun, error) {
	if limit <= 0 {
		limit = 32
	}
	class = domain.NormalizeRunClass(class)
	var rows []AgentRunRow
	err := s.db.WithContext(ctx).Table("agent_runs AS r").Select("r.*").
		Where(`r.status = ? AND r.run_class = ?
		  AND (r.next_attempt_at IS NULL OR r.next_attempt_at <= now())
		  AND NOT EXISTS (
		    SELECT 1 FROM agent_runs p
		    WHERE p.session_id = r.session_id
		      AND p.id <> r.id
		      AND (p.topic_seq < r.topic_seq OR (p.topic_seq = r.topic_seq AND p.id < r.id))
		      AND p.status IN ('queued','running','waiting_approval')
		  )`, domain.RunQueued, class).
		Order("r.created_at asc, r.id asc").Limit(limit).Scan(&rows).Error
	if err != nil {
		return nil, transientOrDomain(err)
	}
	out := make([]domain.AgentRun, 0, len(rows))
	for i := range rows {
		out = append(out, rows[i].toDomain())
	}
	return out, nil
}
