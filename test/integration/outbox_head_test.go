package integration

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/messaging"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func saveP2POutboxEvent(t *testing.T, ts *testServer, topic string, seq uint64, msgID int64) string {
	t.Helper()
	ctx := t.Context()
	clientMsgID := fmt.Sprintf("outbox-head-%d-%d", msgID, seq)
	eventID := fmt.Sprintf("evt-outbox-head-%d-%d", msgID, seq)
	ev := messaging.NewMessageEvent(msgID, topic, int64(seq), 1, time.Now().Unix(), nil, clientMsgID)
	ev.EventID = eventID
	payload, err := ev.Marshal()
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	msg := &domain.Message{
		ID: msgID, Topic: topic, SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("outbox head"), TopicSeq: seq, ClientMsgID: clientMsgID,
		Timestamp: time.Now().Unix(),
	}
	if _, duplicate, err := ts.storage.SaveP2P(ctx, msg, &domain.OutboxEvent{
		EventID: eventID, MsgID: msgID, Topic: topic, TopicSeq: seq, Payload: payload,
		Status: domain.OutboxPending, NextAttemptAt: time.Now(), CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("save p2p outbox event: %v", err)
	} else if duplicate {
		t.Fatalf("unexpected duplicate outbox event %s", eventID)
	}
	var row struct {
		ID bson.ObjectID `bson:"_id"`
	}
	if err := ts.mongoDB.Collection("agent_event_outbox").FindOne(ctx, bson.M{"event_id": eventID}).Decode(&row); err != nil {
		t.Fatalf("find outbox row: %v", err)
	}
	return row.ID.Hex()
}

func outboxHeadsForTopic(t *testing.T, ts *testServer, topic string) []uint64 {
	t.Helper()
	ctx := t.Context()
	cursor, err := ts.mongoDB.Collection("agent_event_outbox").Find(ctx,
		bson.M{"topic": topic, "head": true},
		options.Find().SetSort(bson.D{{Key: "topic_seq", Value: 1}}),
	)
	if err != nil {
		t.Fatalf("find outbox heads: %v", err)
	}
	defer cursor.Close(ctx)
	var seqs []uint64
	for cursor.Next(ctx) {
		var row struct {
			TopicSeq uint64 `bson:"topic_seq"`
		}
		if err := cursor.Decode(&row); err != nil {
			t.Fatalf("decode outbox head: %v", err)
		}
		seqs = append(seqs, row.TopicSeq)
	}
	if err := cursor.Err(); err != nil {
		t.Fatalf("iterate outbox heads: %v", err)
	}
	return seqs
}

// TestOutboxTopicHeadOrdering drives the real storage through enqueue, claim,
// publish, fail, abandon and replay. It proves the head pointer advances
// exactly one row per terminal transition and never lets a later seq jump the
// queue.
func TestOutboxTopicHeadOrdering(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := t.Context()
	topic := "p2p_1_2"
	base := time.Now().UnixNano()

	var ids []string
	for seq := uint64(1); seq <= 3; seq++ {
		ids = append(ids, saveP2POutboxEvent(t, ts, topic, seq, base+int64(seq)))
	}
	if heads := outboxHeadsForTopic(t, ts, topic); len(heads) != 1 || heads[0] != 1 {
		t.Fatalf("heads after enqueue = %v, want [1]", heads)
	}

	first, err := ts.storage.ClaimOutbox(ctx)
	if err != nil || first.TopicSeq != 1 {
		t.Fatalf("claim first = %+v err=%v, want seq 1", first, err)
	}
	if _, err := ts.storage.ClaimOutbox(ctx); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("claim while head is leased err = %v, want ErrNotFound", err)
	}
	if err := ts.storage.MarkOutboxPublished(ctx, first.ID); err != nil {
		t.Fatalf("publish first: %v", err)
	}
	if heads := outboxHeadsForTopic(t, ts, topic); len(heads) != 1 || heads[0] != 2 {
		t.Fatalf("heads after publish = %v, want [2]", heads)
	}

	second, err := ts.storage.ClaimOutbox(ctx)
	if err != nil || second.TopicSeq != 2 {
		t.Fatalf("claim second = %+v err=%v, want seq 2", second, err)
	}
	if err := ts.storage.FailOutbox(ctx, second.ID, errors.New("kafka unavailable"), -time.Second); err != nil {
		t.Fatalf("fail second: %v", err)
	}
	// A failed publish keeps the same head so retries stay ordered.
	retried, err := ts.storage.ClaimOutbox(ctx)
	if err != nil || retried.ID != second.ID {
		t.Fatalf("retry second = %+v err=%v, want same row %s", retried, err, second.ID)
	}
	if err := ts.storage.AbandonOutbox(ctx, retried.ID); err != nil {
		t.Fatalf("abandon second: %v", err)
	}
	if heads := outboxHeadsForTopic(t, ts, topic); len(heads) != 1 || heads[0] != 3 {
		t.Fatalf("heads after abandon = %v, want [3]", heads)
	}

	third, err := ts.storage.ClaimOutbox(ctx)
	if err != nil || third.TopicSeq != 3 {
		t.Fatalf("claim third = %+v err=%v, want seq 3", third, err)
	}
	if err := ts.storage.MarkOutboxPublished(ctx, third.ID); err != nil {
		t.Fatalf("publish third: %v", err)
	}
	if heads := outboxHeadsForTopic(t, ts, topic); len(heads) != 0 {
		t.Fatalf("heads after drain = %v, want none", heads)
	}

	// Replaying the abandoned row must move the head back to its seq.
	if err := ts.storage.ReplayOutbox(ctx, ids[1]); err != nil {
		t.Fatalf("replay abandoned row: %v", err)
	}
	if heads := outboxHeadsForTopic(t, ts, topic); len(heads) != 1 || heads[0] != 2 {
		t.Fatalf("heads after replay = %v, want [2]", heads)
	}
	if replayed, err := ts.storage.ClaimOutbox(ctx); err != nil || replayed.TopicSeq != 2 {
		t.Fatalf("claim replayed = %+v err=%v, want seq 2", replayed, err)
	}
}

// TestRebuildOutboxHeadsBackfillsLegacyRows simulates rows written before the
// head queue existed and verifies the one-off rebuild is idempotent.
func TestRebuildOutboxHeadsBackfillsLegacyRows(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := t.Context()
	topic := fmt.Sprintf("grp_legacy_%d", time.Now().UnixNano())
	now := time.Now().Add(-time.Hour)

	docs := []any{
		bson.M{"event_id": "legacy-3", "msg_id": 103, "topic": topic, "topic_seq": 3, "payload": []byte(`{}`), "status": domain.OutboxPending, "attempts": 0, "next_attempt_at": now, "created_at": now.Add(3 * time.Second), "head": true},
		bson.M{"event_id": "legacy-1", "msg_id": 101, "topic": topic, "topic_seq": 1, "payload": []byte(`{}`), "status": domain.OutboxPending, "attempts": 0, "next_attempt_at": now, "created_at": now.Add(1 * time.Second)},
		bson.M{"event_id": "legacy-2", "msg_id": 102, "topic": topic, "topic_seq": 2, "payload": []byte(`{}`), "status": domain.OutboxPending, "attempts": 0, "next_attempt_at": now, "created_at": now.Add(2 * time.Second)},
	}
	if _, err := ts.mongoDB.Collection("agent_event_outbox").InsertMany(ctx, docs); err != nil {
		t.Fatalf("insert legacy rows: %v", err)
	}

	for run := 0; run < 2; run++ {
		if err := ts.storage.RebuildOutboxHeads(ctx); err != nil {
			t.Fatalf("rebuild run %d: %v", run, err)
		}
		if heads := outboxHeadsForTopic(t, ts, topic); len(heads) != 1 || heads[0] != 1 {
			t.Fatalf("heads after rebuild run %d = %v, want [1]", run, heads)
		}
	}

	var state struct {
		State   string `bson:"state"`
		HeadSeq uint64 `bson:"head_seq"`
	}
	if err := ts.mongoDB.Collection("agent_outbox_topics").FindOne(ctx, bson.M{"_id": topic}).Decode(&state); err != nil {
		t.Fatalf("find topic state: %v", err)
	}
	if state.State != "ready" || state.HeadSeq != 1 {
		t.Fatalf("topic state = %+v, want ready head_seq=1", state)
	}
	claimed, err := ts.storage.ClaimOutbox(ctx)
	if err != nil || claimed.TopicSeq != 1 {
		t.Fatalf("claim rebuilt head = %+v err=%v, want seq 1", claimed, err)
	}
}

// TestSaveGroupBatchEnqueuesSearchTasksOnce verifies a mixed batch only
// enqueues search work for the rows it actually inserted.
func TestSaveGroupBatchEnqueuesSearchTasksOnce(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := t.Context()
	topic := fmt.Sprintf("grp_search_batch_%d", time.Now().UnixNano())
	base := time.Now().UnixNano()

	msgs := make([]*domain.Message, 3)
	for i := range msgs {
		msgs[i] = &domain.Message{
			ID: base + int64(i), Topic: topic, SenderID: 1, Type: domain.MessageTypeText,
			Content: []byte(fmt.Sprintf("batch %d", i)), TopicSeq: uint64(i + 1),
			ClientMsgID: fmt.Sprintf("batch-client-%d", i), Timestamp: time.Now().Unix(),
		}
	}
	if inserted, duplicate, err := ts.storage.SaveGroupBatch(ctx, msgs[:1]); err != nil || duplicate || len(inserted) != 1 {
		t.Fatalf("seed batch inserted=%v duplicate=%v err=%v", inserted, duplicate, err)
	}
	inserted, duplicate, err := ts.storage.SaveGroupBatch(ctx, msgs)
	if err != nil {
		t.Fatalf("mixed batch: %v", err)
	}
	if duplicate {
		t.Fatal("mixed batch must not report all-duplicate")
	}
	if len(inserted) != 2 || inserted[0] != 1 || inserted[1] != 2 {
		t.Fatalf("inserted indexes = %v, want [1 2]", inserted)
	}

	docIDs := []string{fmt.Sprintf("%d", msgs[0].ID), fmt.Sprintf("%d", msgs[1].ID), fmt.Sprintf("%d", msgs[2].ID)}
	count, err := ts.mongoDB.Collection("search_index_outbox").CountDocuments(ctx, bson.M{
		"op": domain.SearchIndexUpsert, "doc_id": bson.M{"$in": docIDs},
	})
	if err != nil {
		t.Fatalf("count search tasks: %v", err)
	}
	if count != 3 {
		t.Fatalf("search tasks = %d, want one per inserted message (3)", count)
	}
	for _, docID := range docIDs {
		n, err := ts.mongoDB.Collection("search_index_outbox").CountDocuments(ctx, bson.M{
			"op": domain.SearchIndexUpsert, "doc_id": docID,
		})
		if err != nil || n != 1 {
			t.Fatalf("search tasks for doc %s = %d err=%v, want 1", docID, n, err)
		}
	}
}
