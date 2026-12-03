package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentdata "github.com/fyerfyer/nonoka-im/internal/data/agent"
)

func TestAgentQueue_FairCandidatesRotateAgents(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	store := agentdata.NewStore(ts.data.DB())
	ctx := context.Background()
	base := time.Now().UnixNano()

	const hotAgentID = int64(990001)
	const hotRuns = 300
	const otherAgents = 20

	for i := 0; i < hotRuns; i++ {
		actor := int64(880000 + i)
		run := &domain.AgentRun{
			EventID: fmt.Sprintf("fair-hot-%d-%d", base, i),
			AgentID: hotAgentID, ActorUserID: actor,
			Topic: fmt.Sprintf("p2p_%d_%d", actor, hotAgentID),
			MsgID: int64(i + 1), TopicSeq: 1, RunClass: domain.RunClassInteractive,
			Status: domain.RunQueued, CreatedAt: time.Now().Add(-time.Hour),
		}
		if created, err := store.EnqueueRun(ctx, run); err != nil || !created {
			t.Fatalf("enqueue hot %d: created=%v err=%v", i, created, err)
		}
	}
	for i := 0; i < otherAgents; i++ {
		agentID := int64(991000 + i)
		actor := int64(891000 + i)
		run := &domain.AgentRun{
			EventID: fmt.Sprintf("fair-other-%d-%d", base, i),
			AgentID: agentID, ActorUserID: actor,
			Topic: fmt.Sprintf("p2p_%d_%d", actor, agentID),
			MsgID: 1, TopicSeq: 1, RunClass: domain.RunClassInteractive,
			Status: domain.RunQueued, CreatedAt: time.Now().Add(-30 * time.Minute),
		}
		if created, err := store.EnqueueRun(ctx, run); err != nil || !created {
			t.Fatalf("enqueue other %d: created=%v err=%v", i, created, err)
		}
	}

	classic, err := store.QueuedRunsClassic(ctx, domain.RunClassInteractive, 64)
	if err != nil {
		t.Fatalf("classic candidates: %v", err)
	}
	if len(classic) != 64 {
		t.Fatalf("classic candidates = %d, want 64", len(classic))
	}
	classicAgents := map[int64]struct{}{}
	for _, run := range classic {
		classicAgents[run.AgentID] = struct{}{}
	}
	if len(classicAgents) != 1 {
		t.Fatalf("classic candidate agents = %d, want the single hot agent", len(classicAgents))
	}

	fair, err := store.QueuedRunsFair(ctx, domain.RunClassInteractive, 64, 4, 64)
	if err != nil {
		t.Fatalf("fair candidates: %v", err)
	}
	if len(fair.Runs) < otherAgents+1 || len(fair.Runs) > 64 {
		t.Fatalf("fair candidates = %d, want between %d and 64", len(fair.Runs), otherAgents+1)
	}
	if len(fair.Heads) != otherAgents+1 {
		t.Fatalf("fair heads = %d, want %d", len(fair.Heads), otherAgents+1)
	}
	firstRound := map[int64]struct{}{}
	for i, run := range fair.Runs {
		if i >= otherAgents+1 {
			break
		}
		firstRound[run.AgentID] = struct{}{}
	}
	if len(firstRound) != otherAgents+1 {
		t.Fatalf("first fair round contains %d agents, want %d", len(firstRound), otherAgents+1)
	}
	hotCount := 0
	for _, run := range fair.Runs {
		if run.AgentID == hotAgentID {
			hotCount++
		}
	}
	if hotCount > 4 {
		t.Fatalf("hot agent candidates = %d, want <= 4", hotCount)
	}

	heads, err := store.QueueHeadCount(ctx, domain.RunClassInteractive)
	if err != nil {
		t.Fatalf("head count: %v", err)
	}
	if heads != otherAgents+1 {
		t.Fatalf("head count = %d, want %d", heads, otherAgents+1)
	}
}

func TestAgentRunClass_IsolationAndHeadAccounting(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	store := agentdata.NewStore(ts.data.DB())
	ctx := context.Background()
	base := time.Now().UnixNano()

	agentID := int64(970001)
	actorID := int64(970002)
	topic := fmt.Sprintf("p2p_%d_%d", actorID, agentID)
	interactive := &domain.AgentRun{
		EventID: fmt.Sprintf("class-interactive-%d", base), AgentID: agentID, ActorUserID: actorID,
		Topic: topic, MsgID: 1, TopicSeq: 1, RunClass: domain.RunClassInteractive,
		Status: domain.RunQueued,
	}
	batchActorID := int64(970003)
	batchTopic := fmt.Sprintf("p2p_%d_%d", batchActorID, agentID)
	batch := &domain.AgentRun{
		EventID: fmt.Sprintf("class-batch-%d", base), AgentID: agentID, ActorUserID: batchActorID,
		Topic: batchTopic, MsgID: 2, TopicSeq: 1, RunClass: domain.RunClassBatch,
		Status: domain.RunQueued,
	}
	for _, run := range []*domain.AgentRun{interactive, batch} {
		if created, err := store.EnqueueRun(ctx, run); err != nil || !created {
			t.Fatalf("enqueue %s: created=%v err=%v", run.RunClass, created, err)
		}
	}

	interactiveRuns, err := store.QueuedRunsClassic(ctx, domain.RunClassInteractive, 10)
	if err != nil {
		t.Fatalf("interactive candidates: %v", err)
	}
	if len(interactiveRuns) != 1 || interactiveRuns[0].ID != interactive.ID {
		t.Fatalf("interactive candidates = %v, want only %d", runIDs(interactiveRuns), interactive.ID)
	}
	batchRuns, err := store.QueuedRunsClassic(ctx, domain.RunClassBatch, 10)
	if err != nil {
		t.Fatalf("batch candidates: %v", err)
	}
	if len(batchRuns) != 1 || batchRuns[0].ID != batch.ID {
		t.Fatalf("batch candidates = %v, want only %d", runIDs(batchRuns), batch.ID)
	}

	// A batch claim must not pick an interactive candidate even if the ID is
	// supplied by a buggy caller.
	day := time.Now().UTC().Truncate(24 * time.Hour)
	result, err := store.ClaimRunsWithQuota(ctx, []domain.RunClaim{{
		RunID: interactive.ID, ActorUserID: actorID, AgentID: agentID,
		RunClass: domain.RunClassBatch, UserLimits: domain.QuotaLimits{MaxConcurrentRuns: 10},
		AgentLimits: domain.QuotaLimits{MaxConcurrentRuns: 10},
	}}, time.Minute, day, day.Add(24*time.Hour), 1)
	if err != nil {
		t.Fatalf("batch claim: %v", err)
	}
	if len(result.Claimed) != 0 {
		t.Fatalf("batch claim picked %d interactive runs", len(result.Claimed))
	}

	// Claim the batch run, then release it: the head count must round-trip.
	result, err = store.ClaimRunsWithQuota(ctx, []domain.RunClaim{{
		RunID: batch.ID, ActorUserID: batchActorID, AgentID: agentID,
		RunClass: domain.RunClassBatch, UserLimits: domain.QuotaLimits{MaxConcurrentRuns: 10},
		AgentLimits: domain.QuotaLimits{MaxConcurrentRuns: 10},
	}}, time.Minute, day, day.Add(24*time.Hour), 1)
	if err != nil {
		t.Fatalf("claim batch run: %v", err)
	}
	if len(result.Claimed) != 1 {
		t.Fatalf("claimed = %d, want 1", len(result.Claimed))
	}
	if _, err := store.ReleaseRun(ctx, batch.ID, result.Claimed[0].AttemptID); err != nil {
		t.Fatalf("release batch run: %v", err)
	}
	var count int
	if err := ts.data.DB().Raw(`SELECT queued_count FROM agent_queue_heads WHERE agent_id = ? AND run_class = ?`, agentID, domain.RunClassBatch).Scan(&count).Error; err != nil {
		t.Fatalf("load head: %v", err)
	}
	if count != 1 {
		t.Fatalf("batch head count = %d, want 1 after release", count)
	}
}
