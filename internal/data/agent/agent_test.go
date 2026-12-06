package agentdata

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/conf"
	"github.com/fyerfyer/nonoka-im/internal/data"
)

// setupTestAgentStore connects to a real PostgreSQL for SQL behavior tests.
// Set NONOKA_AGENT_TEST_PG_DSN to override; the test is skipped when no
// PostgreSQL is reachable (the integration suite covers the live runs).
func setupTestAgentStore(t *testing.T) *Store {
	t.Helper()
	dsns := []string{os.Getenv("NONOKA_AGENT_TEST_PG_DSN")}
	if dsns[0] == "" {
		dsns = dsns[:0]
	}
	dsns = append(dsns,
		"host=127.0.0.1 user=postgres password=root dbname=nonoka_im_test port=5433 sslmode=disable",
		"host=127.0.0.1 user=postgres password=root dbname=nonoka_im port=5432 sslmode=disable",
		"host=127.0.0.1 user=nonoka password=nonoka dbname=nonoka port=5432 sslmode=disable",
	)
	for _, dsn := range dsns {
		d, cleanup, err := data.NewData(&conf.Data{Database: &conf.Data_Database{Source: dsn}})
		if err != nil {
			continue
		}
		t.Cleanup(cleanup)
		return NewStore(d.DB())
	}
	t.Skip("PostgreSQL not reachable; set NONOKA_AGENT_TEST_PG_DSN")
	return nil
}

func TestReleaseRunDoesNotConsumeAttempts(t *testing.T) {
	store := setupTestAgentStore(t)
	ctx := context.Background()
	agentID, actorID := int64(987100001), int64(987100002)
	topic := fmt.Sprintf("p2p_%d_%d", actorID, agentID)
	run := &domain.AgentRun{
		EventID: fmt.Sprintf("evt-release-%d", time.Now().UnixNano()),
		AgentID: agentID, ActorUserID: actorID, Topic: topic,
		MsgID: 1, TopicSeq: 1, Status: domain.RunQueued,
	}
	if created, err := store.EnqueueRun(ctx, run); err != nil || !created {
		t.Fatalf("enqueue: created=%v err=%v", created, err)
	}
	t.Cleanup(func() {
		_ = store.db.Where("session_id = ?", run.SessionID).Delete(&AgentRunRow{}).Error
		_ = store.db.Where("id = ?", run.SessionID).Delete(&AgentSessionRow{}).Error
		_ = store.db.Exec("DELETE FROM agent_queue_heads WHERE agent_id = ?", agentID).Error
	})

	const maxAttempts = 3
	for i := 0; i < maxAttempts+2; i++ {
		claimed, ok, err := store.ClaimRun(ctx, run.ID, time.Minute)
		if err != nil || !ok {
			t.Fatalf("claim %d: ok=%v err=%v", i, ok, err)
		}
		if claimed.Attempts != 1 {
			t.Fatalf("claim %d attempts = %d, want 1 after earlier releases", i, claimed.Attempts)
		}
		released, err := store.ReleaseRun(ctx, claimed.ID, claimed.AttemptID)
		if err != nil || !released {
			t.Fatalf("release %d: released=%v err=%v", i, released, err)
		}
		var attempts int
		if err := store.db.Model(&AgentRunRow{}).Where("id = ?", run.ID).Pluck("attempts", &attempts).Error; err != nil {
			t.Fatalf("load attempts: %v", err)
		}
		if attempts != 0 {
			t.Fatalf("attempts after release %d = %d, want 0", i, attempts)
		}
	}

	// A retryable execution failure after repeated graceful restarts must still
	// requeue instead of being terminally failed by max_attempts.
	claimed, ok, err := store.ClaimRun(ctx, run.ID, time.Minute)
	if err != nil || !ok {
		t.Fatalf("final claim: ok=%v err=%v", ok, err)
	}
	status, err := store.FailRun(ctx, claimed, domain.Failure{
		Class: "transient_infra", Code: "runtime_unavailable",
		Message: "model endpoint temporarily unavailable", Retryable: true,
	}, maxAttempts, nil)
	if err != nil {
		t.Fatalf("FailRun: %v", err)
	}
	if status != domain.RunQueued {
		t.Fatalf("status after retryable failure = %q, want %q", status, domain.RunQueued)
	}
}

func TestBlockingRunIgnoresFailedRuns(t *testing.T) {
	store := setupTestAgentStore(t)
	ctx := context.Background()
	agentID, actorID := int64(987000001), int64(987000002)
	topic := fmt.Sprintf("p2p_%d_%d", actorID, agentID)
	base := time.Now().UnixNano()

	session, err := store.GetSession(ctx, agentID, actorID, topic)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	// Clear leftovers from interrupted runs so the session starts empty.
	if err := store.db.Where("session_id = ?", session.ID).Delete(&AgentRunRow{}).Error; err != nil {
		t.Fatalf("clear session runs: %v", err)
	}
	t.Cleanup(func() {
		_ = store.db.Where("session_id = ?", session.ID).Delete(&AgentRunRow{}).Error
		_ = store.db.Where("id = ?", session.ID).Delete(&AgentSessionRow{}).Error
	})

	insertRun := func(eventID string, topicSeq uint64, status string) *domain.AgentRun {
		row := &AgentRunRow{EventID: eventID, AgentID: agentID, SessionID: session.ID, ActorUserID: actorID, Topic: topic, MsgID: int64(base), TopicSeq: topicSeq, Status: status, Attempts: 1, CreatedAt: time.Now()}
		if err := store.db.Create(row).Error; err != nil {
			t.Fatalf("insert run %s: %v", eventID, err)
		}
		run := row.toDomain()
		return &run
	}

	failed := insertRun(fmt.Sprintf("evt-failed-%d", base), 5, "failed")
	later := insertRun(fmt.Sprintf("evt-later-%d", base), 9, "running")

	// A failed run must not block a newer run in the same session.
	blocker, err := store.BlockingRun(ctx, session.ID, 10, later.ID)
	if err != nil {
		t.Fatalf("BlockingRun: %v", err)
	}
	if blocker != nil && blocker.ID == failed.ID {
		t.Fatalf("failed run %d must not block run %d", failed.ID, later.ID)
	}

	// QueuedRuns must surface a queued run even when an earlier run in the
	// same session failed.
	queued := insertRun(fmt.Sprintf("evt-queued-%d", base), 7, "queued")
	defer func() { _ = store.db.Where("id = ?", queued.ID).Delete(&AgentRunRow{}).Error }()
	runs, err := store.QueuedRuns(ctx, 32)
	if err != nil {
		t.Fatalf("QueuedRuns: %v", err)
	}
	found := false
	for _, r := range runs {
		if r.ID == queued.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("queued run %d not selected by QueuedRuns; failed run must not block replay", queued.ID)
	}

	// A running run with a smaller topic_seq still blocks.
	early := insertRun(fmt.Sprintf("evt-early-%d", base), 3, "running")
	defer func() { _ = store.db.Where("id = ?", early.ID).Delete(&AgentRunRow{}).Error }()
	blocker, err = store.BlockingRun(ctx, session.ID, 10, later.ID)
	if err != nil {
		t.Fatalf("BlockingRun with running predecessor: %v", err)
	}
	if blocker == nil || blocker.ID != early.ID {
		t.Fatalf("expected running run %d to block, got %+v", early.ID, blocker)
	}
}
