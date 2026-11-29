package integration

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"nonoka-im/internal/audit"
	platformdata "nonoka-im/internal/data/platform"
)

func cleanAuditOutbox(t *testing.T, ts *testServer) {
	t.Helper()
	if err := ts.data.DB().Exec(`TRUNCATE audit_outbox RESTART IDENTITY`).Error; err != nil {
		t.Fatalf("truncate audit_outbox: %v", err)
	}
}

func countAuditRows(t *testing.T, ts *testServer, table, action string) int64 {
	t.Helper()
	var n int64
	q := `SELECT count(*) FROM ` + table + ` WHERE payload->>'Action' = ?`
	if table == "audit_events" {
		q = `SELECT count(*) FROM audit_events WHERE action = ?`
	}
	if err := ts.data.DB().Raw(q, action).Scan(&n).Error; err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func installAuditFailureTrigger(t *testing.T, ts *testServer, actions ...string) {
	t.Helper()
	quoted := make([]string, 0, len(actions))
	for _, action := range actions {
		quoted = append(quoted, "'"+strings.ReplaceAll(action, "'", "''")+"'")
	}
	db := ts.data.DB().WithContext(t.Context())
	if err := db.Exec(`CREATE OR REPLACE FUNCTION it_audit_outbox_fail() RETURNS trigger AS $$
		BEGIN
			IF NEW.action IN (` + strings.Join(quoted, ",") + `) THEN
				RAISE EXCEPTION 'forced audit insert failure for integration test';
			END IF;
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql`).Error; err != nil {
		t.Fatalf("create audit failure function: %v", err)
	}
	if err := db.Exec(`DROP TRIGGER IF EXISTS it_audit_outbox_fail ON audit_events`).Error; err != nil {
		t.Fatalf("drop stale audit failure trigger: %v", err)
	}
	if err := db.Exec(`CREATE TRIGGER it_audit_outbox_fail
		BEFORE INSERT ON audit_events
		FOR EACH ROW EXECUTE FUNCTION it_audit_outbox_fail()`).Error; err != nil {
		t.Fatalf("create audit failure trigger: %v", err)
	}
}

func dropAuditFailureTrigger(ts *testServer) error {
	db := ts.data.DB()
	if err := db.Exec(`DROP TRIGGER IF EXISTS it_audit_outbox_fail ON audit_events`).Error; err != nil {
		return err
	}
	return db.Exec(`DROP FUNCTION IF EXISTS it_audit_outbox_fail()`).Error
}

func TestAuditOutboxClaimRelayAndIdempotency(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	cleanAuditOutbox(t, ts)

	store := platformdata.NewStore(ts.data.DB())
	ctx := t.Context()
	createdAt := time.Now().UTC().Truncate(time.Microsecond)
	event := audit.Event{
		ActorUserID: 11, Action: "agent.publish", ResourceType: "agent", ResourceID: "9",
		Before:    map[string]any{"status": "draft"},
		After:     map[string]any{"instructionSha256": "abc", "name": "redacted-fixture"},
		RequestID: "req-outbox", TraceID: "trace-outbox", IP: "10.0.0.1", UserAgent: "integration",
		Outcome: "success", CreatedAt: createdAt,
	}
	if err := store.EnqueueAuditOutbox(ctx, event); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	items, err := store.ClaimAuditOutbox(ctx, 10)
	if err != nil || len(items) != 1 {
		t.Fatalf("claim: n=%d err=%v", len(items), err)
	}
	item := items[0]
	if item.ID <= 0 || item.Attempts != 1 || item.NextAttemptAt.IsZero() {
		t.Fatalf("unexpected claim metadata: %+v", item)
	}
	if item.Event.Action != event.Action || item.Event.RequestID != "req-outbox" ||
		item.Event.Before["status"] != "draft" || item.Event.After["instructionSha256"] != "abc" {
		t.Fatalf("payload did not survive serialization: %+v", item.Event)
	}

	// Simulate a relay that appended the event but crashed before deleting the
	// outbox row. Releasing the lease must replay idempotently.
	if err := store.RecordAuditEventOnce(ctx, item.Event); err != nil {
		t.Fatalf("first append: %v", err)
	}
	if n := countAuditRows(t, ts, "audit_events", event.Action); n != 1 {
		t.Fatalf("audit rows after first append = %d", n)
	}
	if err := ts.data.DB().Exec(`UPDATE audit_outbox
		SET locked_until = now() - interval '1 second',
		    next_attempt_at = now() - interval '1 second'
		WHERE id = ?`, item.ID).Error; err != nil {
		t.Fatalf("release outbox lease: %v", err)
	}

	relay := &audit.Relay{Events: store, Outbox: store}
	n, err := relay.Relay(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("relay: n=%d err=%v", n, err)
	}
	if got := countAuditRows(t, ts, "audit_events", event.Action); got != 1 {
		t.Fatalf("audit row created %d times, want exactly once", got)
	}
	remaining, err := store.ClaimAuditOutbox(ctx, 10)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("outbox not drained: n=%d err=%v", len(remaining), err)
	}
	if n, err := relay.Relay(ctx, 10); err != nil || n != 0 {
		t.Fatalf("second relay: n=%d err=%v", n, err)
	}
	pending, failed, age, err := store.AuditOutboxStats(ctx)
	if err != nil || pending != 0 || failed != 0 || age != 0 {
		t.Fatalf("stats after drain: pending=%d failed=%d age=%v err=%v", pending, failed, age, err)
	}
}

func TestAuditOutboxConcurrentClaimsAreUnique(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	cleanAuditOutbox(t, ts)

	store := platformdata.NewStore(ts.data.DB())
	ctx := t.Context()
	const total = 20
	for i := 0; i < total; i++ {
		if err := store.EnqueueAuditOutbox(ctx, audit.Event{
			ActorUserID: 31, Action: "agent.share", ResourceType: "agent", ResourceID: "1",
			After: map[string]any{"index": i}, CreatedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}

	type result struct {
		items []audit.AuditOutboxItem
		err   error
	}
	results := make(chan result, 5)
	for i := 0; i < 5; i++ {
		go func() {
			items, err := store.ClaimAuditOutbox(ctx, 4)
			results <- result{items: items, err: err}
		}()
	}
	seen := make(map[int64]struct{}, total)
	for i := 0; i < 5; i++ {
		res := <-results
		if res.err != nil {
			t.Fatalf("concurrent claim: %v", res.err)
		}
		for _, item := range res.items {
			if _, ok := seen[item.ID]; ok {
				t.Fatalf("row %d claimed twice", item.ID)
			}
			seen[item.ID] = struct{}{}
		}
	}
	if len(seen) != total {
		t.Fatalf("claimed %d unique rows, want %d", len(seen), total)
	}
	if items, err := store.ClaimAuditOutbox(ctx, 10); err != nil || len(items) != 0 {
		t.Fatalf("rows were left claimable: n=%d err=%v", len(items), err)
	}
}

func TestAuditOutboxFailRetryAndStats(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	cleanAuditOutbox(t, ts)

	store := platformdata.NewStore(ts.data.DB())
	ctx := t.Context()
	if err := store.EnqueueAuditOutbox(ctx, audit.Event{
		ActorUserID: 12, Action: "agent.delete", ResourceType: "agent", ResourceID: "10",
		After: map[string]any{"status": "deleted"}, CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	items, err := store.ClaimAuditOutbox(ctx, 10)
	if err != nil || len(items) != 1 {
		t.Fatalf("claim: n=%d err=%v", len(items), err)
	}
	if err := store.FailAuditOutbox(ctx, items[0].ID, errors.New("boom"), time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("fail: %v", err)
	}
	if items, err := store.ClaimAuditOutbox(ctx, 10); err != nil || len(items) != 0 {
		t.Fatalf("claimed a row before its retry time: n=%d err=%v", len(items), err)
	}
	pending, failed, age, err := store.AuditOutboxStats(ctx)
	if err != nil || pending != 1 || failed != 0 || age < 0 {
		t.Fatalf("stats while backing off: pending=%d failed=%d age=%v err=%v", pending, failed, age, err)
	}

	if err := ts.data.DB().Exec(`UPDATE audit_outbox SET next_attempt_at = now() - interval '1 second' WHERE id = ?`,
		items[0].ID).Error; err != nil {
		t.Fatalf("make retry due: %v", err)
	}
	items, err = store.ClaimAuditOutbox(ctx, 10)
	if err != nil || len(items) != 1 {
		t.Fatalf("reclaim after retry: n=%d err=%v", len(items), err)
	}
	if items[0].Attempts != 2 || items[0].LastError != "boom" {
		t.Fatalf("retry metadata: attempts=%d lastError=%q", items[0].Attempts, items[0].LastError)
	}

	// Rows at the attempt bound are reported as failed and are no longer claimed.
	if err := ts.data.DB().Exec(`UPDATE audit_outbox SET attempts = ? WHERE id = ?`,
		audit.OutboxMaxAttempts, items[0].ID).Error; err != nil {
		t.Fatalf("force failed state: %v", err)
	}
	pending, failed, _, err = store.AuditOutboxStats(ctx)
	if err != nil || pending != 0 || failed != 1 {
		t.Fatalf("stats at bound: pending=%d failed=%d err=%v", pending, failed, err)
	}
	if items, err := store.ClaimAuditOutbox(ctx, 10); err != nil || len(items) != 0 {
		t.Fatalf("claimed an exhausted row: n=%d err=%v", len(items), err)
	}
	if err := store.CompleteAuditOutbox(ctx, items[0].ID); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if pending, failed, _, err := store.AuditOutboxStats(ctx); err != nil || pending != 0 || failed != 0 {
		t.Fatalf("stats after cleanup: pending=%d failed=%d err=%v", pending, failed, err)
	}
}

func TestAuditServiceRecordOrEnqueueWhenDirectInsertFails(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	defer func() { _ = dropAuditFailureTrigger(ts) }()
	cleanAuditOutbox(t, ts)

	const action = "test.audit.outbox"
	installAuditFailureTrigger(t, ts, action)

	store := platformdata.NewStore(ts.data.DB())
	svc := audit.NewService(store)
	ctx := audit.WithRequestMeta(t.Context(), audit.RequestMeta{
		RequestID: "req-fallback", TraceID: "trace-fallback", IP: "192.0.2.10", UserAgent: "outbox-test",
	})
	if err := svc.RecordOrEnqueue(ctx, audit.Event{
		ActorUserID: 21, Action: action, ResourceType: "agent", ResourceID: "33",
		After: map[string]any{"instructionSha256": "deadbeef", "name": "redacted"},
	}); err != nil {
		t.Fatalf("RecordOrEnqueue should accept a durable enqueue: %v", err)
	}

	var payloadAction, requestID, sha string
	if err := ts.data.DB().Raw(`SELECT payload->>'Action', payload->>'RequestID', payload->'After'->>'instructionSha256'
		FROM audit_outbox ORDER BY id DESC LIMIT 1`).Row().Scan(&payloadAction, &requestID, &sha); err != nil {
		t.Fatalf("read outbox payload: %v", err)
	}
	if payloadAction != action || requestID != "req-fallback" || sha != "deadbeef" {
		t.Fatalf("payload mismatch: action=%q request=%q sha=%q", payloadAction, requestID, sha)
	}

	if err := dropAuditFailureTrigger(ts); err != nil {
		t.Fatalf("drop failure trigger: %v", err)
	}
	relay := &audit.Relay{Events: store, Outbox: store}
	if n, err := relay.Relay(t.Context(), 10); err != nil || n != 1 {
		t.Fatalf("relay: n=%d err=%v", n, err)
	}
	if got := countAuditRows(t, ts, "audit_events", action); got != 1 {
		t.Fatalf("audit rows = %d, want 1", got)
	}
	var storedRequestID string
	if err := ts.data.DB().Raw(`SELECT request_id FROM audit_events WHERE action = ?`, action).Row().Scan(&storedRequestID); err != nil {
		t.Fatalf("read audit row: %v", err)
	}
	if storedRequestID != "req-fallback" {
		t.Fatalf("request metadata lost in relay: %q", storedRequestID)
	}
}

func TestAgentAuditFailureDoesNotFailCommittedActions(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	defer func() { _ = dropAuditFailureTrigger(ts) }()
	cleanAuditOutbox(t, ts)

	installAuditFailureTrigger(t, ts, "agent.publish", "agent.delete", "gateway_key.revoke")

	token, _ := registerAndLogin(t, "audit-outbox-owner", "123456")
	created := createManagedAgent(t, token, "audit-outbox-agent", "initial instructions")

	pub := httpPostAuth(t, testBaseURL+"/v1/agents/"+int64Str(created.ID)+"/publish", token, map[string]any{
		"revision": created.Revision, "note": "publish with audit failure",
	})
	pubBody, _ := io.ReadAll(pub.Body)
	pub.Body.Close()
	if pub.StatusCode != http.StatusOK {
		t.Fatalf("publish must succeed despite audit insert failure: %d: %s", pub.StatusCode, pubBody)
	}
	if got := countAuditRows(t, ts, "audit_outbox", "agent.publish"); got != 1 {
		t.Fatalf("agent.publish outbox rows = %d, want 1", got)
	}

	del := httpDoAuth(t, http.MethodDelete, testBaseURL+"/v1/agents/"+int64Str(created.ID), token, nil)
	delBody, _ := io.ReadAll(del.Body)
	del.Body.Close()
	if del.StatusCode != http.StatusOK {
		t.Fatalf("delete must succeed despite audit insert failure: %d: %s", del.StatusCode, delBody)
	}
	for _, action := range []string{"gateway_key.revoke", "agent.delete"} {
		if got := countAuditRows(t, ts, "audit_outbox", action); got != 1 {
			t.Fatalf("%s outbox rows = %d, want 1", action, got)
		}
	}

	if err := dropAuditFailureTrigger(ts); err != nil {
		t.Fatalf("drop failure trigger: %v", err)
	}
	store := platformdata.NewStore(ts.data.DB())
	relay := &audit.Relay{Events: store, Outbox: store}
	if n, err := relay.Relay(t.Context(), 20); err != nil || n != 3 {
		t.Fatalf("relay: n=%d err=%v", n, err)
	}
	for _, action := range []string{"agent.publish", "gateway_key.revoke", "agent.delete"} {
		if got := countAuditRows(t, ts, "audit_events", action); got != 1 {
			t.Fatalf("%s audit rows = %d, want 1", action, got)
		}
	}
}
