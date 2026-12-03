package integration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type fixedGroupMembers struct{ ids []int64 }

func (f fixedGroupMembers) GetGroupMembers(context.Context, string) ([]int64, error) {
	return append([]int64(nil), f.ids...), nil
}

// TestGroupBatchMixedDuplicateKeepsNewMessages verifies the mixed-batch repair:
// when one row already exists and another is new, the new message must still
// be returned as a non-duplicate result (so it is pushed/summarized) instead
// of the whole batch falling back and silently losing its side effects.
func TestGroupBatchMixedDuplicateKeepsNewMessages(t *testing.T) {
	worker, db, cleanup := setupMsgWorker(t)
	defer cleanup()

	svc := worker.MessagesService()
	svc.GroupMembers = fixedGroupMembers{ids: []int64{1, 2}}
	topic := "grp_mixed_duplicate"

	first := domain.Message{
		Topic: topic, SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("first"), ClientMsgID: "mixed-dup-1", Timestamp: time.Now().Unix(),
	}
	if _, err := svc.HandleIncoming(context.Background(), first); err != nil {
		t.Fatalf("persist first message: %v", err)
	}

	second := domain.Message{
		Topic: topic, SenderID: 2, Type: domain.MessageTypeText,
		Content: []byte("second"), ClientMsgID: "mixed-dup-2", Timestamp: time.Now().Unix(),
	}
	results, err := svc.HandleIncomingGroupBatch(context.Background(), []domain.Message{first, second})
	if err != nil {
		t.Fatalf("mixed duplicate batch: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	if !results[0].Duplicate {
		t.Fatal("existing message must be marked duplicate")
	}
	if results[1].Duplicate {
		t.Fatal("new message in a mixed batch must be pushed")
	}

	count, err := db.Collection("messages").CountDocuments(context.Background(), bson.M{"topic": topic})
	if err != nil {
		t.Fatalf("count messages: %v", err)
	}
	if count != 2 {
		t.Fatalf("messages = %d, want 2", count)
	}
}

func TestSaveGroupDuplicateRepairsCanonicalMessage(t *testing.T) {
	worker, _, cleanup := setupMsgWorker(t)
	defer cleanup()
	storage := worker.Storage()
	ctx := context.Background()

	first := &domain.Message{
		ID: 11, Topic: "grp_canonical", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("original"), TopicSeq: 5, ClientMsgID: "group-canonical-1",
		Timestamp: 100, MentionedUserIDs: []int64{2},
	}
	if duplicate, err := storage.SaveGroup(ctx, first, nil); err != nil || duplicate {
		t.Fatalf("first save duplicate=%v err=%v", duplicate, err)
	}
	replay := &domain.Message{
		ID: 22, Topic: "grp_canonical", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("original"), TopicSeq: 105, ClientMsgID: "group-canonical-1",
		Timestamp: 200, MentionedUserIDs: []int64{2},
	}
	duplicate, err := storage.SaveGroup(ctx, replay, nil)
	if err != nil || !duplicate {
		t.Fatalf("replay duplicate=%v err=%v", duplicate, err)
	}
	if replay.ID != 11 || replay.TopicSeq != 5 || replay.Timestamp != 100 {
		t.Fatalf("replay canonical = id/seq/ts %d/%d/%d, want 11/5/100",
			replay.ID, replay.TopicSeq, replay.Timestamp)
	}
}

func TestSaveGroupDuplicatePayloadConflict(t *testing.T) {
	worker, _, cleanup := setupMsgWorker(t)
	defer cleanup()
	storage := worker.Storage()
	ctx := context.Background()

	first := &domain.Message{
		ID: 31, Topic: "grp_conflict", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("original"), TopicSeq: 1, ClientMsgID: "group-conflict-1",
		Timestamp: time.Now().Unix(),
	}
	if _, err := storage.SaveGroup(ctx, first, nil); err != nil {
		t.Fatalf("first save: %v", err)
	}
	conflict := &domain.Message{
		ID: 32, Topic: "grp_conflict", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("different"), TopicSeq: 99, ClientMsgID: "group-conflict-1",
		Timestamp: time.Now().Unix(),
	}
	if _, err := storage.SaveGroup(ctx, conflict, nil); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("conflict error = %v, want ErrIdempotencyConflict", err)
	}
}

func TestSaveGroupBatchDuplicatesAreCanonicalized(t *testing.T) {
	worker, _, cleanup := setupMsgWorker(t)
	defer cleanup()
	storage := worker.Storage()
	ctx := context.Background()

	first := &domain.Message{
		ID: 41, Topic: "grp_batch_canonical", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("one"), TopicSeq: 5, ClientMsgID: "batch-canonical-1", Timestamp: 100,
	}
	second := &domain.Message{
		ID: 42, Topic: "grp_batch_canonical", SenderID: 2, Type: domain.MessageTypeText,
		Content: []byte("two"), TopicSeq: 6, ClientMsgID: "batch-canonical-2", Timestamp: 200,
	}
	if _, err := storage.SaveGroup(ctx, first, nil); err != nil {
		t.Fatalf("save first: %v", err)
	}
	if _, err := storage.SaveGroup(ctx, second, nil); err != nil {
		t.Fatalf("save second: %v", err)
	}

	replayFirst := &domain.Message{
		ID: 51, Topic: "grp_batch_canonical", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("one"), TopicSeq: 105, ClientMsgID: "batch-canonical-1", Timestamp: 999,
	}
	fresh := &domain.Message{
		ID: 52, Topic: "grp_batch_canonical", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("fresh"), TopicSeq: 106, ClientMsgID: "batch-canonical-3", Timestamp: 300,
	}
	inserted, duplicate, err := storage.SaveGroupBatch(ctx, []*domain.Message{replayFirst, fresh})
	if err != nil || duplicate {
		t.Fatalf("mixed batch duplicate=%v err=%v", duplicate, err)
	}
	if len(inserted) != 1 || inserted[0] != 1 {
		t.Fatalf("inserted = %v, want [1]", inserted)
	}
	if replayFirst.ID != 41 || replayFirst.TopicSeq != 5 || replayFirst.Timestamp != 100 {
		t.Fatalf("replayed canonical = id/seq/ts %d/%d/%d, want 41/5/100",
			replayFirst.ID, replayFirst.TopicSeq, replayFirst.Timestamp)
	}

	allReplays := []*domain.Message{
		{ID: 61, Topic: "grp_batch_canonical", SenderID: 1, Type: domain.MessageTypeText, Content: []byte("one"), TopicSeq: 107, ClientMsgID: "batch-canonical-1", Timestamp: 1000},
		{ID: 62, Topic: "grp_batch_canonical", SenderID: 2, Type: domain.MessageTypeText, Content: []byte("two"), TopicSeq: 108, ClientMsgID: "batch-canonical-2", Timestamp: 1001},
	}
	inserted, duplicate, err = storage.SaveGroupBatch(ctx, allReplays)
	if err != nil || !duplicate || len(inserted) != 0 {
		t.Fatalf("all duplicate inserted=%v duplicate=%v err=%v", inserted, duplicate, err)
	}
	if allReplays[0].ID != 41 || allReplays[0].TopicSeq != 5 || allReplays[0].Timestamp != 100 {
		t.Fatalf("canonical replay[0] = %+v, want 41/5/100", allReplays[0])
	}
	if allReplays[1].ID != 42 || allReplays[1].TopicSeq != 6 || allReplays[1].Timestamp != 200 {
		t.Fatalf("canonical replay[1] = %+v, want 42/6/200", allReplays[1])
	}
}

func TestSaveSystemDuplicateRepairsCanonicalMessage(t *testing.T) {
	worker, _, cleanup := setupMsgWorker(t)
	defer cleanup()
	storage := worker.Storage()
	ctx := context.Background()

	first := &domain.Message{
		ID: 71, Topic: "sys_42", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("system"), TopicSeq: 9, ClientMsgID: "system-canonical-1", Timestamp: 100,
	}
	if _, duplicate, err := storage.SaveSystem(ctx, first); err != nil || duplicate {
		t.Fatalf("first system save duplicate=%v err=%v", duplicate, err)
	}
	replay := &domain.Message{
		ID: 72, Topic: "sys_42", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("system"), TopicSeq: 109, ClientMsgID: "system-canonical-1", Timestamp: 200,
	}
	if _, duplicate, err := storage.SaveSystem(ctx, replay); err != nil || !duplicate {
		t.Fatalf("system replay duplicate=%v err=%v", duplicate, err)
	}
	if replay.ID != 71 || replay.TopicSeq != 9 || replay.Timestamp != 100 {
		t.Fatalf("system canonical = id/seq/ts %d/%d/%d, want 71/9/100",
			replay.ID, replay.TopicSeq, replay.Timestamp)
	}
	conflict := &domain.Message{
		ID: 73, Topic: "sys_42", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("different"), TopicSeq: 110, ClientMsgID: "system-canonical-1", Timestamp: 300,
	}
	if _, _, err := storage.SaveSystem(ctx, conflict); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("system conflict error = %v, want ErrIdempotencyConflict", err)
	}
}
