package agentdata

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

func TestReplyReconcileStore(t *testing.T) {
	store := setupTestAgentStore(t)
	ctx := context.Background()
	base := time.Now().UnixNano()
	topic := fmt.Sprintf("p2p_1_%d", base)
	clientMsgID := fmt.Sprintf("agent-reconcile-%d", base)

	agent := &AgentRow{
		BotUserID: base + 1, OwnerUserID: 1,
		Name: fmt.Sprintf("reply-reconcile-%d", base), Status: "active",
	}
	if err := store.db.Create(agent).Error; err != nil {
		t.Fatalf("create agent: %v", err)
	}
	t.Cleanup(func() { _ = store.db.Where("id = ?", agent.ID).Delete(&AgentRow{}).Error })

	session := &AgentSessionRow{
		AgentID: agent.ID, ActorUserID: 2, Topic: topic,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := store.db.Create(session).Error; err != nil {
		t.Fatalf("create session: %v", err)
	}
	t.Cleanup(func() { _ = store.db.Where("id = ?", session.ID).Delete(&AgentSessionRow{}).Error })

	run := &AgentRunRow{
		EventID: fmt.Sprintf("evt-reconcile-%d", base), AgentID: agent.ID, SessionID: session.ID,
		ActorUserID: 2, Topic: topic, MsgID: 1, Status: domain.RunCompleted,
		ReplyMsgID: 0, ReplyClientMsgID: clientMsgID, CreatedAt: time.Now(),
	}
	if err := store.db.Create(run).Error; err != nil {
		t.Fatalf("create run: %v", err)
	}
	t.Cleanup(func() { _ = store.db.Where("id = ?", run.ID).Delete(&AgentRunRow{}).Error })

	turn := &AgentTurnRow{
		AgentID: agent.ID, ActorUserID: 2, Topic: topic, SessionID: session.ID,
		RunID: run.ID, ReplyMsgID: 0, Input: "hello", Output: "hi", CreatedAt: time.Now(),
	}
	if err := store.db.Create(turn).Error; err != nil {
		t.Fatalf("create turn: %v", err)
	}
	t.Cleanup(func() { _ = store.db.Where("id = ?", turn.ID).Delete(&AgentTurnRow{}).Error })

	pending, err := store.ListPendingReplies(ctx, 500)
	if err != nil {
		t.Fatalf("ListPendingReplies: %v", err)
	}
	found := false
	for _, reply := range pending {
		if reply.RunID == run.ID {
			found = true
			if reply.BotUserID != agent.BotUserID || reply.Topic != topic || reply.ClientMsgID != clientMsgID {
				t.Fatalf("unexpected pending reply: %+v", reply)
			}
		}
	}
	if !found {
		t.Fatalf("run %d not listed as a pending reply", run.ID)
	}

	updated, err := store.SetReplyMsgID(ctx, run.ID, clientMsgID, 424242)
	if err != nil || !updated {
		t.Fatalf("SetReplyMsgID: updated=%v err=%v", updated, err)
	}
	updated, err = store.SetReplyMsgID(ctx, run.ID, clientMsgID, 999999)
	if err != nil {
		t.Fatalf("second SetReplyMsgID: %v", err)
	}
	if updated {
		t.Fatal("second SetReplyMsgID must not overwrite the resolved reply")
	}

	var storedRun AgentRunRow
	if err := store.db.First(&storedRun, run.ID).Error; err != nil {
		t.Fatalf("reload run: %v", err)
	}
	if storedRun.ReplyMsgID != 424242 {
		t.Fatalf("run reply_msg_id = %d, want 424242", storedRun.ReplyMsgID)
	}
	var storedTurn AgentTurnRow
	if err := store.db.First(&storedTurn, turn.ID).Error; err != nil {
		t.Fatalf("reload turn: %v", err)
	}
	if storedTurn.ReplyMsgID != 424242 {
		t.Fatalf("turn reply_msg_id = %d, want 424242", storedTurn.ReplyMsgID)
	}
}
