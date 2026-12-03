package worker

import (
	"context"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

func TestDrainPendingRunsReleasesClaimedButUnstartedWork(t *testing.T) {
	interactive := newRunPool(domain.RunClassInteractive, 2, 2)
	batch := newRunPool(domain.RunClassBatch, 1, 1)
	interactive.work <- &domain.AgentRun{ID: 1, AttemptID: "a1"}
	interactive.work <- &domain.AgentRun{ID: 2, AttemptID: "a2"}
	batch.work <- &domain.AgentRun{ID: 3, AttemptID: "a3"}

	var released []uint64
	got := drainPendingRuns(context.Background(), []*runPool{interactive, batch}, time.Now().Add(time.Second), nil,
		func(_ context.Context, id uint64, attemptID string) (bool, error) {
			if attemptID == "" {
				t.Fatalf("run %d released without attempt fence", id)
			}
			released = append(released, id)
			return true, nil
		})
	if got != 3 || len(released) != 3 {
		t.Fatalf("released=%d ids=%v, want 3", got, released)
	}
	if len(interactive.work) != 0 || len(batch.work) != 0 {
		t.Fatalf("drain left work queued: interactive=%d batch=%d", len(interactive.work), len(batch.work))
	}
}

func TestDrainPendingRunsIsBoundedByDeadline(t *testing.T) {
	pool := newRunPool(domain.RunClassInteractive, 1, 4)
	pool.work <- &domain.AgentRun{ID: 1, AttemptID: "a1"}
	calls := 0
	got := drainPendingRuns(context.Background(), []*runPool{pool}, time.Now().Add(-time.Second), nil,
		func(context.Context, uint64, string) (bool, error) {
			calls++
			return true, nil
		})
	if got != 0 || calls != 0 {
		t.Fatalf("expired drain released %d runs (calls=%d)", got, calls)
	}
	if len(pool.work) != 1 {
		t.Fatalf("expired drain consumed work: %d", len(pool.work))
	}
}
