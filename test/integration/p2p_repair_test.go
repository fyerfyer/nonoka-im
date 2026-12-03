package integration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
)

// TestSaveP2P_FullDuplicateUsesCanonicalSeq covers the crash/rebalance path:
// Kafka redelivers a message after it was persisted, but HandleIncoming has
// already allocated a newer topic_seq. The storage layer must rewrite the
// message to the canonical row's seq so the async conversation summary does
// not jump into a sequence hole.
func TestSaveP2P_FullDuplicateUsesCanonicalSeq(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()

	first := &domain.Message{
		ID: 1001, Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("first"), TopicSeq: 5, ClientMsgID: "p2p-canonical-1",
		Timestamp: time.Now().Unix(),
	}
	if _, duplicate, err := ts.storage.SaveP2P(ctx, first, nil); err != nil || duplicate {
		t.Fatalf("first save duplicate=%v err=%v", duplicate, err)
	}

	replay := &domain.Message{
		ID: 2002, Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("first"), TopicSeq: 105, ClientMsgID: "p2p-canonical-1",
		Timestamp: time.Now().Unix(),
	}
	if _, duplicate, err := ts.storage.SaveP2P(ctx, replay, nil); err != nil || !duplicate {
		t.Fatalf("replay duplicate=%v err=%v", duplicate, err)
	}
	if replay.TopicSeq != 5 || replay.ID != 1001 {
		t.Fatalf("replay canonical id/seq=%d/%d want 1001/5", replay.ID, replay.TopicSeq)
	}
}

// TestSaveP2P_OutboxReplayIsDuplicate verifies the transactional agent path.
// An insert-first idempotency check would abort the Mongo transaction on the
// duplicate key and stall the partition; the transactional variant must
// pre-read.
func TestSaveP2P_OutboxReplayIsDuplicate(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()

	msg := &domain.Message{
		ID: 3003, Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("agent dm"), TopicSeq: 7, ClientMsgID: "p2p-outbox-replay-1",
		Timestamp: time.Now().Unix(),
	}
	outbox := &domain.OutboxEvent{
		EventID: "evt-outbox-replay-1", MsgID: msg.ID, Topic: msg.Topic, TopicSeq: msg.TopicSeq,
		Payload: []byte(`{}`), Status: domain.OutboxPending, NextAttemptAt: time.Now(), CreatedAt: time.Now(),
	}
	if _, duplicate, err := ts.storage.SaveP2P(ctx, msg, outbox); err != nil || duplicate {
		t.Fatalf("first save duplicate=%v err=%v", duplicate, err)
	}

	replay := *msg
	replay.ID = 4004
	replay.TopicSeq = 107
	if _, duplicate, err := ts.storage.SaveP2P(ctx, &replay, outbox); err != nil || !duplicate {
		t.Fatalf("replay duplicate=%v err=%v", duplicate, err)
	}
	if replay.TopicSeq != 7 || replay.ID != 3003 {
		t.Fatalf("replay canonical id/seq=%d/%d want 3003/7", replay.ID, replay.TopicSeq)
	}
}

// TestSaveP2P_ClientIDPayloadConflict ensures a reused idempotency key with a
// different payload is rejected instead of silently dropping the new message.
func TestSaveP2P_ClientIDPayloadConflict(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()

	first := &domain.Message{
		ID: 5005, Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("original"), TopicSeq: 5, ClientMsgID: "p2p-conflict-1",
		Timestamp: time.Now().Unix(), MentionedUserIDs: []int64{2},
	}
	if _, duplicate, err := ts.storage.SaveP2P(ctx, first, nil); err != nil || duplicate {
		t.Fatalf("first save duplicate=%v err=%v", duplicate, err)
	}

	conflict := &domain.Message{
		ID: 6006, Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("different"), TopicSeq: 105, ClientMsgID: "p2p-conflict-1",
		Timestamp: time.Now().Unix(), MentionedUserIDs: []int64{2},
	}
	if _, _, err := ts.storage.SaveP2P(ctx, conflict, nil); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("conflict error = %v, want ErrIdempotencyConflict", err)
	}
}
