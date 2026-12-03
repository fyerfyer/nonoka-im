package main

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/app"
	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentdata "github.com/fyerfyer/nonoka-im/internal/data/agent"

	"gorm.io/gorm"
)

const (
	claimLease        = 30 * time.Minute
	queuedPollLimit   = 64
	seedBatchSize     = 1000
	identityBatchSize = 500

	usageModelKey = "deepseek-chat"
	usageProvider = "deepseek"
)

func runEnqueue(ctx context.Context, cfg config, db *gorm.DB, store *agentdata.Store, bench benchIdentity, rep *report) error {
	seedStart := time.Now()
	if err := seedIdentities(ctx, db, bench, cfg.runs, cfg.hotAgent); err != nil {
		return fmt.Errorf("seed users and agents: %w", err)
	}
	rep.SeedMS = durationMS(time.Since(seedStart))

	var created atomic.Int64
	m := runConcurrent(ctx, cfg.runs, cfg.concurrency, func(ctx context.Context, i int) error {
		candidate := &domain.AgentRun{
			EventID:     bench.eventID("e", i),
			AgentID:     bench.agentID(i, cfg.hotAgent),
			ActorUserID: bench.actorID(i),
			Topic:       bench.topic("e", i),
			MsgID:       bench.baseID + int64(i),
			TopicSeq:    1,
			Status:      domain.RunQueued,
			CreatedAt:   time.Now(),
		}
		ok, err := store.EnqueueRun(ctx, candidate)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("event %s was not inserted (idempotency collision)", candidate.EventID)
		}
		created.Add(1)
		return nil
	})
	m.apply(rep)
	rep.Interrupted = ctx.Err() != nil
	rep.Created = created.Load()
	if m.elapsed > 0 {
		rep.ThroughputPerSec = float64(rep.Created) / m.elapsed.Seconds()
	}
	if rep.Interrupted {
		return nil
	}
	if rep.Errors != 0 {
		return fmt.Errorf("%d enqueue operations failed", rep.Errors)
	}
	if rep.Created != int64(cfg.runs) {
		return fmt.Errorf("created %d/%d runs", rep.Created, cfg.runs)
	}
	return nil
}

func runClaim(ctx context.Context, cfg config, db *gorm.DB, store *agentdata.Store, bench benchIdentity, rep *report) error {
	seedStart := time.Now()
	ids, err := seedQueuedRuns(ctx, db, bench, cfg.runs, cfg.hotAgent)
	if err != nil {
		return fmt.Errorf("seed queued runs: %w", err)
	}
	rep.SeedMS = durationMS(time.Since(seedStart))
	if len(ids) != cfg.runs {
		return fmt.Errorf("seeded %d run ids, want %d", len(ids), cfg.runs)
	}

	var claimed, notClaimed atomic.Int64
	if cfg.batchClaim {
		claims, err := loadClaimCandidates(ctx, db, bench)
		if err != nil {
			return fmt.Errorf("load claim candidates: %w", err)
		}
		batchSize := cfg.batchSize
		if batchSize < 1 {
			batchSize = 16
		}
		batches := (len(claims) + batchSize - 1) / batchSize
		m := runConcurrent(ctx, batches, cfg.concurrency, func(ctx context.Context, i int) error {
			start := i * batchSize
			end := start + batchSize
			if end > len(claims) {
				end = len(claims)
			}
			now := time.Now()
			day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
			result, err := store.ClaimRunsWithQuota(ctx, claims[start:end], claimLease, day, day.Add(24*time.Hour), len(claims[start:end]))
			if err != nil {
				return err
			}
			claimed.Add(int64(len(result.Claimed)))
			notClaimed.Add(int64(len(claims[start:end]) - len(result.Claimed)))
			return nil
		})
		m.apply(rep)
	} else {
		m := runConcurrent(ctx, len(ids), cfg.concurrency, func(ctx context.Context, i int) error {
			_, ok, err := claimRun(ctx, store, ids[i], cfg.quota)
			if err != nil {
				return err
			}
			if ok {
				claimed.Add(1)
			} else {
				notClaimed.Add(1)
			}
			return nil
		})
		m.apply(rep)
	}
	rep.Interrupted = ctx.Err() != nil
	rep.Claimed = claimed.Load()
	rep.NotClaimed = notClaimed.Load()
	if m := rep.DurationMS; m > 0 {
		rep.ThroughputPerSec = float64(rep.Claimed) / (rep.DurationMS / 1000)
	}

	verifyCtx, verifyCancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
	running, queued, duplicates, verifyErr := verifyRuns(verifyCtx, db, ids)
	verifyCancel()
	if verifyErr != nil {
		if ctx.Err() == nil {
			return fmt.Errorf("verify claims: %w", verifyErr)
		}
		rep.ErrorSamples = append(rep.ErrorSamples, fmt.Sprintf("verify after interrupt: %v", verifyErr))
	}
	rep.RowsRunning = running
	rep.RowsQueued = queued
	rep.DuplicateClaims = duplicates

	if rep.Interrupted {
		return nil
	}
	if rep.Errors != 0 {
		return fmt.Errorf("%d claim operations failed", rep.Errors)
	}
	if rep.NotClaimed != 0 {
		return fmt.Errorf("%d runs were not claimed", rep.NotClaimed)
	}
	if rep.Claimed != int64(cfg.runs) {
		return fmt.Errorf("claimed %d/%d runs", rep.Claimed, cfg.runs)
	}
	if running != rep.Claimed {
		return fmt.Errorf("database has %d running rows after %d claims", running, rep.Claimed)
	}
	if duplicates != 0 {
		return fmt.Errorf("%d runs were claimed more than once", duplicates)
	}
	return nil
}

func runPoll(ctx context.Context, cfg config, db *gorm.DB, store *agentdata.Store, bench benchIdentity, rep *report) error {
	seedStart := time.Now()
	ids, err := seedQueuedRuns(ctx, db, bench, cfg.runs, cfg.hotAgent)
	if err != nil {
		return fmt.Errorf("seed queued runs: %w", err)
	}
	rep.SeedMS = durationMS(time.Since(seedStart))
	// The seeded depth is known, so avoid a count(*) over a shared table. The
	// query under test still sees the whole database, but the report labels the
	// queue depth this run created.
	rep.QueueDepth = int64(len(ids))

	var empty atomic.Int64
	m := runConcurrent(ctx, cfg.polls, cfg.concurrency, func(ctx context.Context, _ int) error {
		runs, err := store.QueuedRuns(ctx, queuedPollLimit)
		if err != nil {
			return err
		}
		if len(runs) == 0 {
			empty.Add(1)
		}
		return nil
	})
	m.apply(rep)
	rep.Interrupted = ctx.Err() != nil
	rep.EmptyPolls = empty.Load()
	if m.elapsed > 0 {
		rep.ThroughputPerSec = float64(m.completed) / m.elapsed.Seconds()
	}
	if rep.Interrupted {
		return nil
	}
	if rep.Errors != 0 {
		return fmt.Errorf("%d poll operations failed", rep.Errors)
	}
	if m.completed != int64(cfg.polls) {
		return fmt.Errorf("completed %d/%d polls", m.completed, cfg.polls)
	}
	if rep.QueueDepth > 0 && rep.EmptyPolls == int64(cfg.polls) {
		return fmt.Errorf("all %d polls returned no runs while %d rows are queued", cfg.polls, rep.QueueDepth)
	}
	return nil
}

// runUsage measures the settlement path: one Store.RecordUsageEvent per model
// turn. The scenario seeds identities and queued runs before the measured
// window, then records events with unique (run_id, attempt_id, step) keys and
// verifies the seeded agent_runs rows received their token totals.
func runUsage(ctx context.Context, cfg config, db *gorm.DB, store *agentdata.Store, bench benchIdentity, rep *report) error {
	seedStart := time.Now()
	if err := seedIdentities(ctx, db, bench, cfg.runs, cfg.hotAgent); err != nil {
		return fmt.Errorf("seed users and agents: %w", err)
	}
	ids, err := seedQueuedRuns(ctx, db, bench, cfg.runs, cfg.hotAgent)
	if err != nil {
		return fmt.Errorf("seed queued runs: %w", err)
	}
	rep.SeedMS = durationMS(time.Since(seedStart))
	if len(ids) != cfg.runs {
		return fmt.Errorf("seeded %d run ids, want %d", len(ids), cfg.runs)
	}

	steps := cfg.steps
	if steps < 1 {
		steps = 1
	}
	ops := cfg.runs * steps
	day := time.Now()
	attemptPrefix := "bench-" + bench.id + "-"
	var recorded, duplicates, expectedTokens atomic.Int64
	var buffer *app.UsageBuffer
	if cfg.buffer {
		buffer = app.NewUsageBuffer(store, app.UsageBufferConfig{FlushInterval: time.Hour})
	}

	m := runConcurrent(ctx, ops, cfg.concurrency, func(ctx context.Context, i int) error {
		runIndex := i / steps
		ev := domain.UsageEvent{
			RunID:        ids[runIndex],
			AttemptID:    attemptPrefix + strconv.Itoa(runIndex),
			Step:         i%steps + 1,
			AgentID:      bench.agentID(runIndex, cfg.hotAgent),
			ActorUserID:  bench.actorID(runIndex),
			Topic:        bench.topic("r", runIndex),
			ModelKey:     usageModelKey,
			Provider:     usageProvider,
			InputTokens:  900 + i%101,
			OutputTokens: 300 + i%37,
			CostUSD:      0.0021,
		}
		var inserted bool
		var err error
		if buffer != nil {
			inserted, err = store.RecordUsageLedger(ctx, day, ev)
			if err == nil && inserted {
				if aerr := buffer.AddBatch(ctx, []domain.UsageDelta{
					{
						Day: day, Scope: domain.QuotaScopeUser, ScopeKey: strconv.FormatInt(ev.ActorUserID, 10),
						InputTokens: int64(ev.InputTokens), OutputTokens: int64(ev.OutputTokens), CostUSD: ev.CostUSD,
					},
					{
						Day: day, Scope: domain.QuotaScopeAgent, ScopeKey: strconv.FormatInt(ev.AgentID, 10),
						InputTokens: int64(ev.InputTokens), OutputTokens: int64(ev.OutputTokens), CostUSD: ev.CostUSD,
					},
				}); aerr != nil {
					return aerr
				}
			}
		} else {
			inserted, err = store.RecordUsageEvent(ctx, day, ev)
		}
		if err != nil {
			return err
		}
		if !inserted {
			duplicates.Add(1)
			return nil
		}
		recorded.Add(1)
		expectedTokens.Add(int64(ev.InputTokens + ev.OutputTokens))
		return nil
	})
	if buffer != nil {
		flushStart := time.Now()
		if err := buffer.Flush(ctx); err != nil {
			return fmt.Errorf("flush usage buffer: %w", err)
		}
		m.elapsed += time.Since(flushStart)
	}
	m.apply(rep)
	rep.Interrupted = ctx.Err() != nil
	rep.UsageEvents = recorded.Load()
	rep.UsageDuplicates = duplicates.Load()
	if m.elapsed > 0 {
		rep.ThroughputPerSec = float64(rep.UsageEvents) / m.elapsed.Seconds()
	}

	verifyCtx, verifyCancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
	rowsUpdated, tokensWritten, modelKeyRuns, verifyErr := verifyUsageRuns(verifyCtx, db, ids)
	verifyCancel()
	if verifyErr != nil {
		if ctx.Err() == nil {
			return fmt.Errorf("verify usage: %w", verifyErr)
		}
		rep.ErrorSamples = append(rep.ErrorSamples, fmt.Sprintf("verify after interrupt: %v", verifyErr))
	}
	rep.RowsUpdated = rowsUpdated

	if rep.Interrupted {
		return nil
	}
	if rep.Errors != 0 {
		return fmt.Errorf("%d usage operations failed", rep.Errors)
	}
	if m.completed != int64(ops) {
		return fmt.Errorf("completed %d/%d usage events", m.completed, ops)
	}
	if rep.UsageDuplicates != 0 {
		return fmt.Errorf("%d usage events collided with an existing (run_id, attempt_id, step)", rep.UsageDuplicates)
	}
	if rep.UsageEvents != int64(ops) {
		return fmt.Errorf("recorded %d/%d usage events", rep.UsageEvents, ops)
	}
	if rowsUpdated != int64(cfg.runs) {
		return fmt.Errorf("agent_runs has %d/%d rows with usage totals", rowsUpdated, cfg.runs)
	}
	if tokensWritten != expectedTokens.Load() {
		return fmt.Errorf("agent_runs total_tokens = %d, want %d", tokensWritten, expectedTokens.Load())
	}
	if modelKeyRuns != int64(cfg.runs) {
		return fmt.Errorf("agent_runs has %d/%d rows with a model_key", modelKeyRuns, cfg.runs)
	}
	return nil
}

// verifyUsageRuns reads the seeded run rows back and returns how many received
// token totals, the summed total_tokens and how many recorded a model_key. It
// runs outside the measured phase.
func verifyUsageRuns(ctx context.Context, db *gorm.DB, ids []uint64) (rowsUpdated, tokens, modelKeys int64, err error) {
	const verifyBatch = 1000
	for start := 0; start < len(ids); start += verifyBatch {
		end := start + verifyBatch
		if end > len(ids) {
			end = len(ids)
		}
		var row struct {
			RowsUpdated int64 `gorm:"column:rows_updated"`
			Tokens      int64 `gorm:"column:tokens"`
			ModelKeys   int64 `gorm:"column:model_keys"`
		}
		err = db.WithContext(ctx).Model(&benchRun{}).
			Select(`
				count(*) FILTER (WHERE total_tokens > 0) AS rows_updated,
				COALESCE(sum(total_tokens), 0) AS tokens,
				count(*) FILTER (WHERE model_key <> '') AS model_keys`).
			Where("id IN ?", ids[start:end]).
			Scan(&row).Error
		if err != nil {
			return 0, 0, 0, err
		}
		rowsUpdated += row.RowsUpdated
		tokens += row.Tokens
		modelKeys += row.ModelKeys
	}
	return rowsUpdated, tokens, modelKeys, nil
}

func claimRun(ctx context.Context, store *agentdata.Store, id uint64, withQuota bool) (*domain.AgentRun, bool, error) {
	if !withQuota {
		return store.ClaimRun(ctx, id, claimLease)
	}
	now := time.Now()
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	return store.ClaimRunWithQuota(ctx, id, claimLease, day, day.Add(24*time.Hour), domain.QuotaLimits{}, domain.QuotaLimits{})
}

// loadClaimCandidates reads the seeded runs back with the metadata the batch
// claim API needs. It runs outside the measured phase.
func loadClaimCandidates(ctx context.Context, db *gorm.DB, bench benchIdentity) ([]domain.RunClaim, error) {
	var rows []benchRun
	if err := db.WithContext(ctx).
		Where("event_id LIKE ?", bench.runPrefix+"%").
		Order("id ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	limits := domain.QuotaLimits{MaxConcurrentRuns: 1_000_000}
	claims := make([]domain.RunClaim, 0, len(rows))
	for _, row := range rows {
		claims = append(claims, domain.RunClaim{
			RunID: row.ID, ActorUserID: row.ActorUserID, AgentID: row.AgentID,
			SessionID: row.SessionID, TopicSeq: row.TopicSeq,
			UserLimits: limits, AgentLimits: limits,
		})
	}
	return claims, nil
}

// runFair compares the legacy global FIFO candidate window with the fair
// per-agent scheduler. It seeds one deep hot backlog and a small number of
// other agents, then measures candidate breadth and query latency.
func runFair(ctx context.Context, cfg config, db *gorm.DB, store *agentdata.Store, bench benchIdentity, rep *report) error {
	seedStart := time.Now()
	if _, err := seedQueuedRuns(ctx, db, bench, cfg.runs, true); err != nil {
		return fmt.Errorf("seed hot queue: %w", err)
	}
	for i := 0; i < cfg.fairOtherAgents; i++ {
		agentID := bench.baseID + 100_000 + int64(i)
		actorID := bench.baseID + 200_000 + int64(i)
		run := &domain.AgentRun{
			EventID: bench.eventID("fair-other", i), AgentID: agentID, AgentVersion: 1,
			ActorUserID: actorID, Topic: bench.topic("fair-other", i), MsgID: bench.baseID + int64(i),
			TopicSeq: 1, RunClass: domain.RunClassInteractive, Status: domain.RunQueued,
			CreatedAt: time.Now(),
		}
		if created, err := store.EnqueueRun(ctx, run); err != nil || !created {
			return fmt.Errorf("enqueue fair other %d: created=%v err=%v", i, created, err)
		}
	}
	if err := store.RepairQueueHeads(ctx); err != nil {
		return fmt.Errorf("repair queue heads: %w", err)
	}
	rep.SeedMS = durationMS(time.Since(seedStart))

	heads := cfg.fairHeads
	if heads <= 0 {
		heads = 64
	}
	perAgent := cfg.fairPerAgent
	if perAgent <= 0 {
		perAgent = 4
	}
	polls := cfg.polls
	if polls <= 0 {
		polls = 20
	}
	classicLatency := make([]time.Duration, 0, polls)
	fairLatency := make([]time.Duration, 0, polls)
	var classicCandidates, fairCandidates int
	for i := 0; i < polls; i++ {
		start := time.Now()
		runs, err := store.QueuedRunsClassic(ctx, domain.RunClassInteractive, 64)
		if err != nil {
			return fmt.Errorf("classic candidates: %w", err)
		}
		classicLatency = append(classicLatency, time.Since(start))
		if i == 0 {
			classicCandidates = len(runs)
			rep.ClassicAgents, rep.ClassicHotRuns = candidateShape(runs, bench.agentID(0, true))
		}

		start = time.Now()
		candidates, err := store.QueuedRunsFair(ctx, domain.RunClassInteractive, heads, perAgent, 64)
		if err != nil {
			return fmt.Errorf("fair candidates: %w", err)
		}
		fairLatency = append(fairLatency, time.Since(start))
		if i == 0 {
			fairCandidates = len(candidates.Runs)
			rep.FairAgents, rep.FairHotRuns = candidateShape(candidates.Runs, bench.agentID(0, true))
		}
	}
	rep.ClassicCandidates = classicCandidates
	rep.FairCandidates = fairCandidates
	rep.Polls = polls
	rep.DurationMS = durationMS(meanDuration(append(classicLatency, fairLatency...)))
	rep.Latency = buildLatencyReport(append(classicLatency, fairLatency...))
	if rep.DurationMS > 0 {
		rep.ThroughputPerSec = float64(polls*2) / (rep.DurationMS / 1000)
	}
	rep.Interrupted = ctx.Err() != nil
	return nil
}

func candidateShape(runs []domain.AgentRun, hotAgentID int64) (agents, hot int) {
	seen := make(map[int64]struct{}, len(runs))
	for _, run := range runs {
		seen[run.AgentID] = struct{}{}
		if run.AgentID == hotAgentID {
			hot++
		}
	}
	return len(seen), hot
}

func meanDuration(values []time.Duration) time.Duration {
	if len(values) == 0 {
		return 0
	}
	var total time.Duration
	for _, value := range values {
		total += value
	}
	return total / time.Duration(len(values))
}
