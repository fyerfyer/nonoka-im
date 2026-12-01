package main

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"nonoka-im/internal/agent/domain"
	agentdata "nonoka-im/internal/data/agent"

	"gorm.io/gorm"
)

const (
	claimLease        = 30 * time.Minute
	queuedPollLimit   = 64
	seedBatchSize     = 1000
	identityBatchSize = 500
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
