package integration

import (
	"context"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
)

// TestStorage_ClientMsgIDScopedByTopic verifies the sharding-ready messages
// dedup index is (topic, sender_id, client_msg_id), not global per sender.
// A client id reused in a different topic is a different logical message.
func TestStorage_ClientMsgIDScopedByTopic(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()

	first := &domain.Message{
		ID: 1, Topic: "grp_index_a", SenderID: 7, Type: domain.MessageTypeText,
		Content: []byte("a"), TopicSeq: 1, ClientMsgID: "shared-client-id", Timestamp: time.Now().Unix(),
	}
	if dup, err := ts.storage.SaveGroup(ctx, first, nil); err != nil || dup {
		t.Fatalf("first save dup=%v err=%v", dup, err)
	}
	second := &domain.Message{
		ID: 2, Topic: "grp_index_b", SenderID: 7, Type: domain.MessageTypeText,
		Content: []byte("b"), TopicSeq: 1, ClientMsgID: "shared-client-id", Timestamp: time.Now().Unix(),
	}
	if dup, err := ts.storage.SaveGroup(ctx, second, nil); err != nil || dup {
		t.Fatalf("second save dup=%v err=%v", dup, err)
	}
}
