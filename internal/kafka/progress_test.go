package kafka

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"
)

func TestConsumerProgressTracksFetchProcessAndInflight(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	progress := newConsumerProgress(start)
	msgA := kafka.Message{Partition: 1, Offset: 10}
	msgB := kafka.Message{Partition: 2, Offset: 20}

	progress.markFetch(start.Add(2 * time.Second))
	progress.markProcessed(start.Add(3 * time.Second))
	progress.markInflightStart(msgA, start.Add(1*time.Second))
	progress.markInflightStart(msgB, start.Add(4*time.Second))

	snapshot := progress.snapshot()
	if !snapshot.LastFetch.Equal(start.Add(2 * time.Second)) {
		t.Fatalf("last fetch = %v", snapshot.LastFetch)
	}
	if !snapshot.LastProcessed.Equal(start.Add(3 * time.Second)) {
		t.Fatalf("last processed = %v", snapshot.LastProcessed)
	}
	if snapshot.Inflight != 2 {
		t.Fatalf("inflight = %d, want 2", snapshot.Inflight)
	}
	if !snapshot.OldestInflight.Equal(start.Add(1 * time.Second)) {
		t.Fatalf("oldest inflight = %v, want %v", snapshot.OldestInflight, start.Add(1*time.Second))
	}

	// Completing the oldest message must advance the timestamp to the next
	// oldest message, not leave the stale age in place.
	progress.markInflightDone(msgA)
	snapshot = progress.snapshot()
	if snapshot.Inflight != 1 {
		t.Fatalf("inflight after done = %d, want 1", snapshot.Inflight)
	}
	if !snapshot.OldestInflight.Equal(start.Add(4 * time.Second)) {
		t.Fatalf("oldest inflight after done = %v, want %v", snapshot.OldestInflight, start.Add(4*time.Second))
	}

	progress.markInflightDone(msgB)
	snapshot = progress.snapshot()
	if snapshot.Inflight != 0 {
		t.Fatalf("inflight after all done = %d, want 0", snapshot.Inflight)
	}
	if !snapshot.OldestInflight.IsZero() {
		t.Fatalf("oldest inflight after all done = %v, want zero", snapshot.OldestInflight)
	}
}

func TestConsumerProgressTracksCommitPendingAndFailures(t *testing.T) {
	progress := newConsumerProgress(time.Now())
	progress.addCommitPending(3)
	progress.addCommitPending(-1)
	if got := progress.snapshot().CommitPending; got != 2 {
		t.Fatalf("commit pending = %d, want 2", got)
	}
	progress.addCommitPending(-5)
	if got := progress.snapshot().CommitPending; got != 0 {
		t.Fatalf("commit pending clamped = %d, want 0", got)
	}

	progress.markCommitFailure()
	progress.markFetchError()
	progress.markDLQWriteFailure()
	progress.markLagSuccess(time.Unix(1_700_000_100, 0))
	snapshot := progress.snapshot()
	if snapshot.CommitFailures != 1 || snapshot.FetchErrors != 1 || snapshot.DLQWriteFailure != 1 {
		t.Fatalf("counters = %+v", snapshot)
	}
	if !snapshot.LastLagOK.Equal(time.Unix(1_700_000_100, 0)) {
		t.Fatalf("last lag success = %v", snapshot.LastLagOK)
	}
}

func TestCommitTrackerReportsPendingUntilCommitSucceeds(t *testing.T) {
	fake := &fakeCommitter{fail: 1}
	tracker := newCommitTracker(fake, 100, 10*time.Millisecond, log.DefaultLogger)
	tracker.progress = newConsumerProgress(time.Now())
	var metricFailures atomic.Int64
	tracker.onCommitFailure = func() { metricFailures.Add(1) }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tracker.start(ctx)

	tracker.trackFetched(kafka.Message{Partition: 0, Offset: 0})
	tracker.complete(kafka.Message{Partition: 0, Offset: 0}, true)

	waitFor(t, 2*time.Second, func() bool {
		return tracker.progress.snapshot().CommitFailures == 1
	})
	snapshot := tracker.progress.snapshot()
	if snapshot.CommitPending != 1 {
		t.Fatalf("commit pending after failure = %d, want 1", snapshot.CommitPending)
	}
	if !snapshot.LastCommit.Equal(snapshot.StartedAt) {
		t.Fatalf("last commit moved on a failed commit: %v", snapshot.LastCommit)
	}
	if metricFailures.Load() != 1 {
		t.Fatalf("commit failure callback = %d, want 1", metricFailures.Load())
	}

	// The next interval retries the same pending offset and succeeds.
	waitFor(t, 2*time.Second, func() bool {
		return tracker.progress.snapshot().CommitPending == 0
	})
	snapshot = tracker.progress.snapshot()
	if snapshot.CommitFailures != 1 {
		t.Fatalf("commit failures = %d, want 1", snapshot.CommitFailures)
	}
	if snapshot.LastCommit.Before(snapshot.StartedAt) {
		t.Fatalf("last commit = %v, want at or after start", snapshot.LastCommit)
	}
	tracker.stop()
}

func TestCommitTrackerTracksMultipleCompletionsPerPartition(t *testing.T) {
	fake := &fakeCommitter{}
	tracker := newCommitTracker(fake, 100, 10*time.Millisecond, log.DefaultLogger)
	tracker.progress = newConsumerProgress(time.Now())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tracker.start(ctx)

	tracker.trackFetched(kafka.Message{Partition: 0, Offset: 0})
	tracker.trackFetched(kafka.Message{Partition: 0, Offset: 1})
	tracker.complete(kafka.Message{Partition: 0, Offset: 1}, true)
	if got := tracker.progress.snapshot().CommitPending; got != 0 {
		t.Fatalf("out-of-order completion pending = %d, want 0", got)
	}
	waitFor(t, 2*time.Second, func() bool {
		return len(fake.batches) == 0
	})
	tracker.complete(kafka.Message{Partition: 0, Offset: 0}, true)

	waitFor(t, 2*time.Second, func() bool {
		return tracker.progress.snapshot().CommitPending == 0
	})
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.batches) == 0 {
		t.Fatal("no commit batch")
	}
	last := fake.batches[len(fake.batches)-1]
	if len(last) != 1 || last[0].Offset != 1 {
		t.Fatalf("last commit batch = %+v, want offset 1", last)
	}
	tracker.stop()
}

func waitFor(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}
