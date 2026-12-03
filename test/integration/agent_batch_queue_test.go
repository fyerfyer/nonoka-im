package integration

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentdata "github.com/fyerfyer/nonoka-im/internal/data/agent"
)

func seedBatchQueueRuns(t *testing.T, store *agentdata.Store, total int) []*domain.AgentRun {
	t.Helper()
	ctx := context.Background()
	base := time.Now().UnixNano()
	runs := make([]*domain.AgentRun, 0, total)
	for i := 0; i < total; i++ {
		agentID := int64(510000 + i)
		actorID := int64(610000 + i)
		run := &domain.AgentRun{
			EventID: fmt.Sprintf("evt-batch-%d-%d", base, i),
			AgentID: agentID, ActorUserID: actorID,
			Topic: fmt.Sprintf("p2p_%d_%d", actorID, agentID),
			MsgID: int64(i + 1), TopicSeq: 1, Status: domain.RunQueued,
		}
		if created, err := store.EnqueueRun(ctx, run); err != nil || !created {
			t.Fatalf("enqueue %d: created=%v err=%v", i, created, err)
		}
		runs = append(runs, run)
	}
	return runs
}

func TestAgentQueue_BatchClaimConcurrent(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	store := agentdata.NewStore(ts.data.DB())
	ctx := context.Background()
	day := time.Now().UTC().Truncate(24 * time.Hour)
	retryAt := day.Add(24 * time.Hour)
	userLimits := domain.QuotaLimits{MaxConcurrentRuns: 1000}
	agentLimits := domain.QuotaLimits{MaxConcurrentRuns: 1000}

	const total = 200
	runs := seedBatchQueueRuns(t, store, total)
	claims := make([]domain.RunClaim, 0, len(runs))
	for _, run := range runs {
		claims = append(claims, domain.RunClaim{
			RunID: run.ID, ActorUserID: run.ActorUserID, AgentID: run.AgentID,
			SessionID: run.SessionID, TopicSeq: run.TopicSeq,
			UserLimits: userLimits, AgentLimits: agentLimits,
		})
	}

	const workers = 8
	jobs := make(chan []domain.RunClaim)
	var wg sync.WaitGroup
	var claimed atomic.Int64
	seen := sync.Map{}
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range jobs {
				result, err := store.ClaimRunsWithQuota(ctx, batch, time.Minute, day, retryAt, len(batch))
				if err != nil {
					t.Errorf("batch claim: %v", err)
					continue
				}
				for _, run := range result.Claimed {
					if _, loaded := seen.LoadOrStore(run.ID, true); loaded {
						t.Errorf("run %d claimed twice", run.ID)
					}
					claimed.Add(1)
				}
			}
		}()
	}
	for start := 0; start < len(claims); start += 10 {
		end := start + 10
		if end > len(claims) {
			end = len(claims)
		}
		jobs <- claims[start:end]
	}
	close(jobs)
	wg.Wait()
	if claimed.Load() != total {
		t.Fatalf("claimed %d/%d", claimed.Load(), total)
	}
}

func TestAgentQueue_BatchClaimSessionOrder(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	store := agentdata.NewStore(ts.data.DB())
	ctx := context.Background()
	day := time.Now().UTC().Truncate(24 * time.Hour)
	retryAt := day.Add(24 * time.Hour)
	userLimits := domain.QuotaLimits{MaxConcurrentRuns: 10}
	agentLimits := domain.QuotaLimits{MaxConcurrentRuns: 10}

	agentID, actorID := int64(710001), int64(810001)
	topic := fmt.Sprintf("p2p_%d_%d", actorID, agentID)
	first := &domain.AgentRun{EventID: fmt.Sprintf("evt-order-%d-1", time.Now().UnixNano()), AgentID: agentID, ActorUserID: actorID, Topic: topic, MsgID: 1, TopicSeq: 1, Status: domain.RunQueued}
	second := &domain.AgentRun{EventID: fmt.Sprintf("evt-order-%d-2", time.Now().UnixNano()), AgentID: agentID, ActorUserID: actorID, Topic: topic, MsgID: 2, TopicSeq: 2, Status: domain.RunQueued}
	for _, run := range []*domain.AgentRun{first, second} {
		if created, err := store.EnqueueRun(ctx, run); err != nil || !created {
			t.Fatalf("enqueue: created=%v err=%v", created, err)
		}
	}
	claims := []domain.RunClaim{
		{RunID: second.ID, ActorUserID: actorID, AgentID: agentID, SessionID: second.SessionID, TopicSeq: 2, UserLimits: userLimits, AgentLimits: agentLimits},
		{RunID: first.ID, ActorUserID: actorID, AgentID: agentID, SessionID: first.SessionID, TopicSeq: 1, UserLimits: userLimits, AgentLimits: agentLimits},
	}
	result, err := store.ClaimRunsWithQuota(ctx, claims, time.Minute, day, retryAt, 10)
	if err != nil {
		t.Fatalf("batch claim: %v", err)
	}
	if len(result.Claimed) != 1 || result.Claimed[0].ID != first.ID {
		t.Fatalf("claimed=%v, want only first run %d", runIDs(result.Claimed), first.ID)
	}
	if err := store.UpdateRun(ctx, first.ID, map[string]interface{}{"status": domain.RunCompleted}); err != nil {
		t.Fatalf("complete first: %v", err)
	}
	second.SessionID = first.SessionID
	result, err = store.ClaimRunsWithQuota(ctx, []domain.RunClaim{{
		RunID: second.ID, ActorUserID: actorID, AgentID: agentID, SessionID: second.SessionID, TopicSeq: 2,
		UserLimits: userLimits, AgentLimits: agentLimits,
	}}, time.Minute, day, retryAt, 10)
	if err != nil {
		t.Fatalf("claim second: %v", err)
	}
	if len(result.Claimed) != 1 || result.Claimed[0].ID != second.ID {
		t.Fatalf("claimed=%v, want second run %d", runIDs(result.Claimed), second.ID)
	}
}

func TestAgentQueue_BatchEnqueueIdempotentAndQuota(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	store := agentdata.NewStore(ts.data.DB())
	ctx := context.Background()
	day := time.Now().UTC().Truncate(24 * time.Hour)
	retryAt := day.Add(24 * time.Hour)
	base := time.Now().UnixNano()
	eventID := fmt.Sprintf("evt-admit-%d", base)
	candidates := make([]domain.EnqueueCandidate, 0, 3)
	for i := 0; i < 3; i++ {
		agentID := int64(910000 + i)
		actorID := int64(920000 + i)
		candidates = append(candidates, domain.EnqueueCandidate{
			Run: &domain.AgentRun{
				EventID: eventID, AgentID: agentID, ActorUserID: actorID,
				Topic: fmt.Sprintf("p2p_%d_%d", actorID, agentID), MsgID: 1, TopicSeq: 1, Status: domain.RunQueued,
			},
			UserLimits:  domain.QuotaLimits{DailyRuns: 100},
			AgentLimits: domain.QuotaLimits{DailyRuns: 100},
		})
	}
	results, err := store.EnqueueRunsWithQuota(ctx, candidates, day, retryAt, 100, 10000)
	if err != nil {
		t.Fatalf("batch enqueue: %v", err)
	}
	for i, result := range results {
		if !result.Created || result.QuotaErr != nil {
			t.Fatalf("result %d created=%v quota=%v", i, result.Created, result.QuotaErr)
		}
	}
	// Same (event_id, agent_id) must be idempotent.
	again, err := store.EnqueueRunsWithQuota(ctx, candidates, day, retryAt, 100, 10000)
	if err != nil {
		t.Fatalf("batch enqueue replay: %v", err)
	}
	for i, result := range again {
		if result.Created || result.QuotaErr != nil {
			t.Fatalf("replay result %d created=%v quota=%v", i, result.Created, result.QuotaErr)
		}
	}
}

func runIDs(runs []domain.AgentRun) []uint64 {
	out := make([]uint64, len(runs))
	for i := range runs {
		out[i] = runs[i].ID
	}
	return out
}

func TestAgentQueue_BatchClaimBudgetDenied(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	store := agentdata.NewStore(ts.data.DB())
	ctx := context.Background()
	day := time.Now().UTC().Truncate(24 * time.Hour)
	retryAt := day.Add(24 * time.Hour)

	runs := seedBatchQueueRuns(t, store, 1)
	run := runs[0]
	if err := ts.data.DB().Exec(`
		INSERT INTO agent_usage_daily (day, scope, scope_key, runs, input_tokens, output_tokens, cost_usd, updated_at)
		VALUES (?, 'agent', ?, 0, 100, 0, 0, now())
		ON CONFLICT (day, scope, scope_key) DO UPDATE SET input_tokens = 100
	`, day.Format("2006-01-02"), fmt.Sprintf("%d", run.AgentID)).Error; err != nil {
		t.Fatalf("seed usage: %v", err)
	}
	result, err := store.ClaimRunsWithQuota(ctx, []domain.RunClaim{{
		RunID: run.ID, ActorUserID: run.ActorUserID, AgentID: run.AgentID,
		SessionID: run.SessionID, TopicSeq: run.TopicSeq,
		UserLimits:  domain.QuotaLimits{MaxConcurrentRuns: 10},
		AgentLimits: domain.QuotaLimits{MaxConcurrentRuns: 10, DailyTokens: 1},
	}}, time.Minute, day, retryAt, 10)
	if err != nil {
		t.Fatalf("batch claim: %v", err)
	}
	if len(result.Claimed) != 0 || len(result.Denied) != 1 {
		t.Fatalf("claimed=%d denied=%d", len(result.Claimed), len(result.Denied))
	}
	got, err := store.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if got.Status != domain.RunFailed || got.ErrorCode != "budget_exceeded" {
		t.Fatalf("run status=%q code=%q", got.Status, got.ErrorCode)
	}
}
