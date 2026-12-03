package worker

import (
	"context"
	"time"

	"github.com/go-kratos/kratos/v2/log"
)

// pendingDrainBudget bounds how long shutdown spends releasing runs that were
// claimed into the in-process pool but never started. The sweeper remains the
// backstop for anything left behind.
const pendingDrainBudget = 5 * time.Second

// drainClaimed releases every run still sitting in a pool work channel. Stop
// cancels the loops first, so these runs are already claimed (lease fenced) and
// would otherwise wait for a stale-run sweep. Releasing them makes the run
// immediately claimable by another replica.
func (w *Worker) drainClaimed(grace time.Duration) {
	if w.Executor == nil || w.Executor.Store == nil || len(w.pools) == 0 {
		return
	}
	budget := pendingDrainBudget
	if grace > 0 && grace < budget {
		budget = grace
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	released := drainPendingRuns(ctx, w.pools, time.Now().Add(budget), w.log(), w.Executor.Store.ReleaseRun)
	if released > 0 {
		w.log().Infof("released %d claimed but unstarted runs on shutdown", released)
	}
}

// drainPendingRuns drains buffered work without blocking. The number of
// releases is bounded by the pool channel capacities and the deadline; a
// release error is logged and does not stop the drain.
func drainPendingRuns(ctx context.Context, pools []*runPool, deadline time.Time, logger *log.Helper, release func(context.Context, uint64, string) (bool, error)) int {
	if release == nil {
		return 0
	}
	limit := 0
	for _, pool := range pools {
		limit += cap(pool.work)
	}
	released := 0
	for _, pool := range pools {
		for released < limit {
			if time.Now().After(deadline) || ctx.Err() != nil {
				return released
			}
			select {
			case run := <-pool.work:
				if run == nil {
					continue
				}
				if _, err := release(ctx, run.ID, run.AttemptID); err != nil && logger != nil {
					logger.Warnf("release unstarted run %d on shutdown: %v", run.ID, err)
				}
				released++
			default:
				goto nextPool
			}
		}
	nextPool:
	}
	return released
}
