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

// TestStorage_P2PClientMsgIDScopedByTopic reproduces the inbox unique-index
// collision: a client reuses one client id in two different P2P conversations
// (e.g. one per chat window). The inbox dedup index must include the topic or
// the second send hits a permanent duplicate-key error.
func TestStorage_P2PClientMsgIDScopedByTopic(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()

	first := &domain.Message{
		ID: 11, Topic: "p2p_101_102", SenderID: 101, Type: domain.MessageTypeText,
		Content: []byte("to 102"), TopicSeq: 1, ClientMsgID: "shared-p2p-client-id", Timestamp: time.Now().Unix(),
	}
	if _, dup, err := ts.storage.SaveP2P(ctx, first, nil); err != nil || dup {
		t.Fatalf("first P2P save dup=%v err=%v", dup, err)
	}
	second := &domain.Message{
		ID: 12, Topic: "p2p_101_103", SenderID: 101, Type: domain.MessageTypeText,
		Content: []byte("to 103"), TopicSeq: 1, ClientMsgID: "shared-p2p-client-id", Timestamp: time.Now().Unix(),
	}
	if _, dup, err := ts.storage.SaveP2P(ctx, second, nil); err != nil || dup {
		t.Fatalf("second P2P save dup=%v err=%v", dup, err)
	}

	// Mention inbox rows use the same client id in two group topics and must
	// not collide either.
	for i, topic := range []string{"grp_mention_index_a", "grp_mention_index_b"} {
		msg := &domain.Message{
			ID: int64(21 + i), Topic: topic, SenderID: 201, Type: domain.MessageTypeText,
			Content: []byte("mention"), TopicSeq: 1, ClientMsgID: "shared-mention-client-id", Timestamp: time.Now().Unix(),
		}
		if err := ts.storage.SaveMentionInbox(ctx, msg, []int64{202}); err != nil {
			t.Fatalf("mention inbox save topic=%s: %v", topic, err)
		}
	}
}
