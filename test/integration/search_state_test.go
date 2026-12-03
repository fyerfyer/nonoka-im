package integration

import (
	"context"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
)

// TestSearchDocumentStateTracksRecall protects the delayed-upsert tombstone
// check: once a message is recalled, a late search outbox upsert must observe
// recalled=true and delete instead of re-indexing it.
func TestSearchDocumentStateTracksRecall(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()

	msg := &domain.Message{
		ID: 9001, Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("recall me"), TopicSeq: 1, ClientMsgID: "search-state-1",
		Timestamp: time.Now().Unix(),
	}
	if _, _, err := ts.storage.SaveP2P(ctx, msg, nil); err != nil {
		t.Fatalf("save: %v", err)
	}
	recalled, found, err := ts.storage.SearchDocumentState(ctx, msg.ID)
	if err != nil || !found || recalled {
		t.Fatalf("before recall: recalled=%v found=%v err=%v", recalled, found, err)
	}
	if err := ts.storage.RecallMessage(ctx, msg.Topic, msg.TopicSeq, msg.ID, msg.SenderID, 0); err != nil {
		t.Fatalf("recall: %v", err)
	}
	recalled, found, err = ts.storage.SearchDocumentState(ctx, msg.ID)
	if err != nil || !found || !recalled {
		t.Fatalf("after recall: recalled=%v found=%v err=%v", recalled, found, err)
	}
}
