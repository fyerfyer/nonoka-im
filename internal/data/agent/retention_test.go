package agentdata

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

func TestRetentionTerminalStatusSQLMatchesDomain(t *testing.T) {
	want := fmt.Sprintf("status IN ('%s', '%s', '%s')",
		domain.RunCompleted, domain.RunFailed, domain.RunCancelled)
	if terminalRunStatusSQL != want {
		t.Fatalf("terminalRunStatusSQL = %q, want %q", terminalRunStatusSQL, want)
	}
}

func TestClampRetentionBatch(t *testing.T) {
	cases := []struct {
		in, want int
	}{
		{0, domain.DefaultRetentionBatchSize},
		{-1, domain.DefaultRetentionBatchSize},
		{25, 25},
		{domain.MaxRetentionBatchSize + 1, domain.MaxRetentionBatchSize},
	}
	for _, tc := range cases {
		if got := clampRetentionBatch(tc.in); got != tc.want {
			t.Fatalf("clampRetentionBatch(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestRetentionRejectsZeroCutoff(t *testing.T) {
	store := &Store{}
	ctx := context.Background()
	if _, err := store.DeleteExpiredTerminalRuns(ctx, domain.RunRetentionOptions{}, nil); err == nil {
		t.Fatal("expected zero run cutoff to be rejected")
	}
	if _, err := store.DeleteUsageEventsBefore(ctx, time.Time{}, 10, true); err == nil {
		t.Fatal("expected zero usage cutoff to be rejected")
	}
	if _, err := store.ReconcileUsageDaily(ctx, time.Time{}); err == nil {
		t.Fatal("expected zero reconciliation day to be rejected")
	}
}

func createRetentionRun(t *testing.T, store *Store, agentID, actorID int64, eventID, status string, createdAt time.Time, finishedAt *time.Time) *AgentRunRow {
	t.Helper()
	row := &AgentRunRow{
		EventID: eventID, AgentID: agentID, ActorUserID: actorID,
		Topic: fmt.Sprintf("p2p_%d_%d", actorID, agentID), MsgID: 1,
		Status: status, CreatedAt: createdAt, FinishedAt: finishedAt,
	}
	if err := store.db.Create(row).Error; err != nil {
		t.Fatalf("insert run %s: %v", eventID, err)
	}
	return row
}

func cleanupRetentionRuns(t *testing.T, store *Store, ids []uint64) {
	t.Helper()
	t.Cleanup(func() {
		if len(ids) == 0 {
			return
		}
		models := []interface{}{
			&AgentRunCitationRow{}, &AgentRunStepRow{}, &ToolInvocationRow{},
			&AgentApprovalRow{}, &AgentCheckpointRow{}, &AgentTurnRow{},
		}
		for _, model := range models {
			if err := store.db.Where("run_id IN ?", ids).Delete(model).Error; err != nil {
				t.Logf("cleanup retention child rows: %v", err)
			}
		}
		if err := store.db.Where("id IN ?", ids).Delete(&AgentRunRow{}).Error; err != nil {
			t.Logf("cleanup retention runs: %v", err)
		}
	})
}

func countRunsByID(t *testing.T, store *Store, ids ...uint64) int64 {
	t.Helper()
	var n int64
	if err := store.db.Model(&AgentRunRow{}).Where("id IN ?", ids).Count(&n).Error; err != nil {
		t.Fatalf("count runs: %v", err)
	}
	return n
}

func TestRetentionDeleteTerminalRuns(t *testing.T) {
	store := setupTestAgentStore(t)
	ctx := context.Background()
	base := time.Now().UnixNano()
	agentID, actorID := int64(987100001), int64(987100002)
	topic := fmt.Sprintf("p2p_%d_%d", actorID, agentID)
	old := time.Date(2000, 1, 2, 3, 4, 5, 0, time.UTC)
	oldCreated := old.Add(-time.Hour)
	cutoff := time.Date(2000, 2, 1, 0, 0, 0, 0, time.UTC)
	now := time.Now().UTC().Truncate(time.Second)

	doomedFinished := createRetentionRun(t, store, agentID, actorID,
		fmt.Sprintf("retention-%d-finished", base), domain.RunCompleted, oldCreated, &old)
	doomedNoFinish := createRetentionRun(t, store, agentID, actorID,
		fmt.Sprintf("retention-%d-no-finish", base), domain.RunFailed, old, nil)
	liveRunning := createRetentionRun(t, store, agentID, actorID,
		fmt.Sprintf("retention-%d-running", base), domain.RunRunning, old, nil)
	liveFresh := createRetentionRun(t, store, agentID, actorID,
		fmt.Sprintf("retention-%d-fresh", base), domain.RunCompleted, now, &now)
	ids := []uint64{doomedFinished.ID, doomedNoFinish.ID, liveRunning.ID, liveFresh.ID}
	cleanupRetentionRuns(t, store, ids)
	t.Cleanup(func() {
		_ = store.db.Exec(`DELETE FROM agent_usage_events WHERE run_id = ?`, doomedFinished.ID).Error
	})

	children := []interface{}{
		&AgentRunStepRow{RunID: doomedFinished.ID, Seq: 1, Type: domain.RunStepCompleted, CreatedAt: old},
		&AgentRunStepRow{RunID: doomedNoFinish.ID, Seq: 1, Type: domain.RunStepFailed, CreatedAt: old},
		&AgentRunCitationRow{RunID: doomedFinished.ID, Topic: topic, MsgID: 99, TopicSeq: 1, SenderID: actorID, Snippet: "snippet", CreatedAt: old},
		&ToolInvocationRow{RunID: doomedFinished.ID, ToolCallID: fmt.Sprintf("call-%d", base), Tool: "search_messages", ArgsHash: "hash", Status: "succeeded", CreatedAt: old, UpdatedAt: old},
		&AgentApprovalRow{RunID: doomedFinished.ID, ToolCallID: fmt.Sprintf("approval-%d", base), Tool: "send_message", ArgsSummary: "{}", ArgsHash: "hash", ApproverID: actorID, Status: domain.ApprovalApproved, ExpiresAt: old.Add(time.Hour), CreatedAt: old, UpdatedAt: old},
		&AgentCheckpointRow{RunID: doomedFinished.ID, CheckpointID: fmt.Sprintf("cp-%d", base), State: []byte("state"), CreatedAt: old, ExpiresAt: old.Add(time.Hour)},
		&AgentTurnRow{AgentID: agentID, ActorUserID: actorID, Topic: topic, RunID: doomedFinished.ID, Input: "hello", Output: "world", CreatedAt: old},
	}
	for _, row := range children {
		if err := store.db.Create(row).Error; err != nil {
			t.Fatalf("insert retention child %T: %v", row, err)
		}
	}
	if err := store.db.Exec(`
		INSERT INTO agent_usage_events (
			run_id, attempt_id, step, agent_id, actor_user_id, topic,
			input_tokens, output_tokens, cost_usd, created_at
		) VALUES (?, ?, 1, ?, ?, ?, 11, 22, 0.33, ?)`,
		doomedFinished.ID, fmt.Sprintf("attempt-%d", base), agentID, actorID, topic, old).Error; err != nil {
		t.Fatalf("insert usage event: %v", err)
	}

	opts := domain.RunRetentionOptions{Cutoff: cutoff, BatchSize: 5000, IncludeTurns: true}
	dry, err := store.DeleteExpiredTerminalRuns(ctx, domain.RunRetentionOptions{Cutoff: cutoff, BatchSize: 5000, DryRun: true, IncludeTurns: true},
		func(context.Context, domain.RetentionArchiveBatch) error {
			t.Error("archiver must not run during dry-run")
			return nil
		})
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if dry.Counts.Runs < 2 || dry.Counts.RunSteps < 2 || dry.Counts.Turns < 1 || dry.Counts.Checkpoints < 1 {
		t.Fatalf("unexpected dry-run counts: %+v", dry.Counts)
	}
	if got := countRunsByID(t, store, ids...); got != 4 {
		t.Fatalf("dry run deleted rows: %d of 4 runs remain", got)
	}

	if _, err := store.DeleteExpiredTerminalRuns(ctx, opts, func(context.Context, domain.RetentionArchiveBatch) error {
		return errors.New("archive unavailable")
	}); err == nil {
		t.Fatal("expected archive failure to abort the delete")
	}
	if got := countRunsByID(t, store, doomedFinished.ID, doomedNoFinish.ID); got != 2 {
		t.Fatalf("archive failure must keep doomed runs, got %d", got)
	}

	var archived domain.RetentionArchiveBatch
	result, err := store.DeleteExpiredTerminalRuns(ctx, opts, func(_ context.Context, batch domain.RetentionArchiveBatch) error {
		archived = batch
		return nil
	})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if result.Counts.Runs < 2 || result.Counts.Turns < 1 || result.Counts.Checkpoints < 1 {
		t.Fatalf("unexpected delete counts: %+v", result.Counts)
	}
	archivedIDs := make(map[uint64]bool, len(archived.Runs))
	for _, run := range archived.Runs {
		archivedIDs[run.ID] = true
	}
	if !archivedIDs[doomedFinished.ID] || !archivedIDs[doomedNoFinish.ID] {
		t.Fatalf("archive missing doomed runs: %v", archivedIDs)
	}
	if len(archived.Turns) == 0 || len(archived.Checkpoints) == 0 {
		t.Fatalf("archive missing child rows: turns=%d checkpoints=%d", len(archived.Turns), len(archived.Checkpoints))
	}
	if archived.Checkpoints[0].StateBytes == 0 {
		t.Fatal("archived checkpoint metadata must include state size")
	}

	if got := countRunsByID(t, store, doomedFinished.ID, doomedNoFinish.ID); got != 0 {
		t.Fatalf("terminal runs not deleted: %d remain", got)
	}
	if got := countRunsByID(t, store, liveRunning.ID, liveFresh.ID); got != 2 {
		t.Fatalf("non-terminal/fresh runs must survive, %d of 2 remain", got)
	}
	for _, model := range []interface{}{
		&AgentRunCitationRow{}, &AgentRunStepRow{}, &ToolInvocationRow{},
		&AgentApprovalRow{}, &AgentCheckpointRow{}, &AgentTurnRow{},
	} {
		var n int64
		if err := store.db.Model(model).Where("run_id IN ?", []uint64{doomedFinished.ID, doomedNoFinish.ID}).Count(&n).Error; err != nil {
			t.Fatalf("count child %T: %v", model, err)
		}
		if n != 0 {
			t.Fatalf("child %T not deleted: %d rows", model, n)
		}
	}
	var usageEvents int64
	if err := store.db.Table("agent_usage_events").Where("run_id = ?", doomedFinished.ID).Count(&usageEvents).Error; err != nil {
		t.Fatalf("count usage events: %v", err)
	}
	if usageEvents != 1 {
		t.Fatalf("run retention must preserve usage events, got %d", usageEvents)
	}

	// Re-running with an earlier cutoff is a clean no-op, and a repeat run does
	// not resurrect or double-delete anything.
	noop, err := store.DeleteExpiredTerminalRuns(ctx, domain.RunRetentionOptions{
		Cutoff: time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC), BatchSize: 100,
	}, nil)
	if err != nil {
		t.Fatalf("no-op delete: %v", err)
	}
	if noop.Counts.Runs != 0 {
		t.Fatalf("expected zero candidates before the first old row, got %+v", noop.Counts)
	}
	if _, err := store.DeleteExpiredTerminalRuns(ctx, opts, nil); err != nil {
		t.Fatalf("repeat delete: %v", err)
	}
	if got := countRunsByID(t, store, doomedFinished.ID, doomedNoFinish.ID); got != 0 {
		t.Fatalf("repeat delete must keep runs deleted, got %d", got)
	}

	// Usage events are purged separately by created_at.
	usageCutoff := time.Date(2000, 6, 1, 0, 0, 0, 0, time.UTC)
	usageDry, err := store.DeleteUsageEventsBefore(ctx, usageCutoff, 100, true)
	if err != nil {
		t.Fatalf("usage dry run: %v", err)
	}
	if usageDry.Events < 1 {
		t.Fatalf("expected at least one old usage event, got %+v", usageDry)
	}
	usageDeleted, err := store.DeleteUsageEventsBefore(ctx, usageCutoff, 100, false)
	if err != nil {
		t.Fatalf("usage delete: %v", err)
	}
	if usageDeleted.Events < 1 {
		t.Fatalf("expected usage events to be deleted, got %+v", usageDeleted)
	}
	if err := store.db.Table("agent_usage_events").Where("run_id = ?", doomedFinished.ID).Count(&usageEvents).Error; err != nil {
		t.Fatalf("count usage events after purge: %v", err)
	}
	if usageEvents != 0 {
		t.Fatalf("old usage event survived purge: %d", usageEvents)
	}
	freshRunID := uint64(base + 1)
	if err := store.db.Exec(`
		INSERT INTO agent_usage_events (
			run_id, attempt_id, step, agent_id, actor_user_id, topic,
			input_tokens, output_tokens, cost_usd, created_at
		) VALUES (?, ?, 2, ?, ?, ?, 1, 2, 0.01, now())`,
		freshRunID, fmt.Sprintf("attempt-fresh-%d", base), agentID, actorID, topic).Error; err != nil {
		t.Fatalf("insert fresh usage event: %v", err)
	}
	t.Cleanup(func() { _ = store.db.Exec(`DELETE FROM agent_usage_events WHERE run_id = ?`, freshRunID).Error })
	if _, err := store.DeleteUsageEventsBefore(ctx, usageCutoff, 100, false); err != nil {
		t.Fatalf("repeat usage delete: %v", err)
	}
	if err := store.db.Table("agent_usage_events").Where("run_id = ?", freshRunID).Count(&usageEvents).Error; err != nil {
		t.Fatalf("count fresh usage events: %v", err)
	}
	if usageEvents != 1 {
		t.Fatalf("fresh usage event must survive, got %d", usageEvents)
	}
}

func TestReconcileUsageDaily(t *testing.T) {
	store := setupTestAgentStore(t)
	ctx := context.Background()
	base := uint64(time.Now().UnixNano())
	agentID, actorID := int64(987200001), int64(987200002)
	runID1, runID2 := base, base+1
	dayStart := time.Date(1999, 5, 5, 0, 0, 0, 0, time.UTC)
	keys := []string{intKey(actorID), intKey(agentID), intKey(actorID + 100)}

	cleanup := func() {
		_ = store.db.Exec(`DELETE FROM agent_usage_events WHERE run_id IN ?`, []uint64{runID1, runID2}).Error
		_ = store.db.Exec(`DELETE FROM agent_usage_daily WHERE day = ? AND scope IN ('user', 'agent') AND scope_key IN ?`,
			dayKey(dayStart), keys).Error
	}
	cleanup()
	t.Cleanup(cleanup)

	seedDaily := func(scope, key string, runs, input, output int64, cost float64) {
		t.Helper()
		if err := store.db.Exec(`
			INSERT INTO agent_usage_daily (day, scope, scope_key, runs, input_tokens, output_tokens, cost_usd, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, now())
			ON CONFLICT (day, scope, scope_key) DO UPDATE SET
				runs = EXCLUDED.runs, input_tokens = EXCLUDED.input_tokens,
				output_tokens = EXCLUDED.output_tokens, cost_usd = EXCLUDED.cost_usd,
				updated_at = now()`,
			dayKey(dayStart), scope, key, runs, input, output, cost).Error; err != nil {
			t.Fatalf("seed usage daily: %v", err)
		}
	}
	seedDaily("user", intKey(actorID), 7, 999, 888, 9.99)
	seedDaily("user", intKey(actorID+100), 9, 555, 444, 7.77)

	insertEvent := func(runID uint64, step, input, output int, cost float64, at time.Time) {
		t.Helper()
		if err := store.db.Exec(`
			INSERT INTO agent_usage_events (
				run_id, attempt_id, step, agent_id, actor_user_id, topic,
				input_tokens, output_tokens, cost_usd, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			runID, fmt.Sprintf("reconcile-%d-%d", runID, step), step,
			agentID, actorID, "p2p_reconcile", input, output, cost, at).Error; err != nil {
			t.Fatalf("insert usage event: %v", err)
		}
	}
	insertEvent(runID1, 1, 10, 20, 0.5, dayStart.Add(time.Hour))
	insertEvent(runID2, 1, 5, 7, 0.25, dayStart.Add(2*time.Hour))

	reconciled, err := store.ReconcileUsageDaily(ctx, dayStart)
	if err != nil {
		t.Fatalf("ReconcileUsageDaily: %v", err)
	}
	if reconciled.Events != 2 || reconciled.InputTokens != 15 || reconciled.OutputTokens != 27 {
		t.Fatalf("unexpected reconciliation totals: %+v", reconciled)
	}
	if reconciled.CostUSD < 0.749999 || reconciled.CostUSD > 0.750001 {
		t.Fatalf("reconciled cost = %v, want 0.75", reconciled.CostUSD)
	}
	if reconciled.Rows < 2 {
		t.Fatalf("expected at least two upserted rows, got %d", reconciled.Rows)
	}

	type usageRow struct {
		Runs         int64
		InputTokens  int64
		OutputTokens int64
		CostUSD      float64
	}
	read := func(scope, key string) usageRow {
		t.Helper()
		var row usageRow
		if err := store.db.Raw(`
			SELECT runs, input_tokens, output_tokens, cost_usd
			FROM agent_usage_daily
			WHERE day = ? AND scope = ? AND scope_key = ?`,
			dayKey(dayStart), scope, key).Scan(&row).Error; err != nil {
			t.Fatalf("read usage daily: %v", err)
		}
		return row
	}
	userRow := read("user", intKey(actorID))
	if userRow.Runs != 7 || userRow.InputTokens != 15 || userRow.OutputTokens != 27 {
		t.Fatalf("user usage row after reconcile = %+v", userRow)
	}
	if userRow.CostUSD < 0.749999 || userRow.CostUSD > 0.750001 {
		t.Fatalf("user cost = %v, want 0.75", userRow.CostUSD)
	}
	agentRow := read("agent", intKey(agentID))
	if agentRow.Runs != 0 || agentRow.InputTokens != 15 || agentRow.OutputTokens != 27 {
		t.Fatalf("agent usage row after reconcile = %+v", agentRow)
	}
	runsOnly := read("user", intKey(actorID+100))
	if runsOnly.Runs != 9 || runsOnly.InputTokens != 0 || runsOnly.OutputTokens != 0 || runsOnly.CostUSD != 0 {
		t.Fatalf("runs-only row must keep runs and clear tokens/cost, got %+v", runsOnly)
	}

	// Reconciliation is idempotent: a second pass sees the same totals and
	// leaves runs alone.
	again, err := store.ReconcileUsageDaily(ctx, dayStart)
	if err != nil {
		t.Fatalf("repeat ReconcileUsageDaily: %v", err)
	}
	if again.InputTokens != 15 || again.OutputTokens != 27 {
		t.Fatalf("repeat reconciliation totals = %+v", again)
	}
	if userRow = read("user", intKey(actorID)); userRow.Runs != 7 || userRow.InputTokens != 15 {
		t.Fatalf("repeat reconciliation changed user row: %+v", userRow)
	}
}

func TestRetentionStats(t *testing.T) {
	store := setupTestAgentStore(t)
	stats, err := store.RetentionStats(context.Background())
	if err != nil {
		t.Fatalf("RetentionStats: %v", err)
	}
	want := []string{
		"agent_runs", "agent_run_steps", "agent_run_citations", "agent_tool_invocations",
		"agent_approvals", "agent_checkpoints", "agent_turns", "agent_usage_events", "agent_usage_daily",
	}
	if len(stats.Tables) != len(want) {
		t.Fatalf("stats tables = %d, want %d", len(stats.Tables), len(want))
	}
	for i, name := range want {
		if stats.Tables[i].Table != name {
			t.Fatalf("table[%d] = %q, want %q", i, stats.Tables[i].Table, name)
		}
		if stats.Tables[i].TotalBytes <= 0 {
			t.Fatalf("table %s has non-positive size %d", name, stats.Tables[i].TotalBytes)
		}
	}
}
