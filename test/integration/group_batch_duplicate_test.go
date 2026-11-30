package integration

import (
	"context"
	"testing"
	"time"

	"nonoka-im/internal/im/domain"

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
