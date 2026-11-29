package integration

import (
	"context"
	"testing"
	"time"

	imdata "nonoka-im/internal/data/im"
	imapp "nonoka-im/internal/im/app"
	"nonoka-im/internal/im/domain"
)

// TestConversationSummaryIsMonotonic ensures a late/duplicate older message
// cannot roll back the conversation preview or increment unread twice.
func TestConversationSummaryIsMonotonic(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()
	repo := imdata.NewConversationRepo(ts.data.DB(), testLogger)

	older := &domain.Message{
		ID: 1, Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("first"), Timestamp: 100,
	}
	if err := repo.UpsertConversations(ctx, []int64{1, 2}, older, 10); err != nil {
		t.Fatalf("upsert first: %v", err)
	}
	newer := &domain.Message{
		ID: 2, Topic: "p2p_1_2", SenderID: 2, Type: domain.MessageTypeText,
		Content: []byte("second"), Timestamp: 200,
	}
	if err := repo.UpsertConversations(ctx, []int64{1, 2}, newer, 11); err != nil {
		t.Fatalf("upsert newer: %v", err)
	}
	// Simulate a Kafka/DLQ replay of an older seq after the newer one.
	replayed := &domain.Message{
		ID: 3, Topic: "p2p_1_2", SenderID: 2, Type: domain.MessageTypeText,
		Content: []byte("stale"), Timestamp: 50,
	}
	if err := repo.UpsertConversations(ctx, []int64{1, 2}, replayed, 5); err != nil {
		t.Fatalf("upsert replay: %v", err)
	}

	conversations, err := repo.ListConversations(ctx, 1, 10, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(conversations) != 1 {
		t.Fatalf("conversations = %d, want 1", len(conversations))
	}
	got := conversations[0]
	if got.LastSeq != 11 {
		t.Fatalf("last_seq = %d, want 11", got.LastSeq)
	}
	if got.LastMsgPreview != "second" {
		t.Fatalf("preview = %q, want second", got.LastMsgPreview)
	}
	if got.UnreadCount != 1 {
		t.Fatalf("unread = %d, want 1 (stale replay must not increment)", got.UnreadCount)
	}
}

// TestConversationCoalescerFlushesToPostgres verifies that the async summary
// writer is not a no-op: after two flushes the row is visible and the unread
// cursor advances without a per-message synchronous write.
func TestConversationCoalescerFlushesToPostgres(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()
	repo := imdata.NewConversationRepo(ts.data.DB(), testLogger)
	coalescer := imapp.NewConversationCoalescer(repo, testLogger, 10*time.Millisecond, 100, 2)
	coalescer.Start(ctx)
	defer coalescer.Stop()

	topic := "p2p_9001_9002"
	coalescer.Enqueue(imapp.ConversationUpdate{
		Message:      domain.Message{ID: 1, Topic: topic, SenderID: 9001, Type: domain.MessageTypeText, Content: []byte("first"), TopicSeq: 1, Timestamp: 1},
		RecipientIDs: []int64{9001, 9002},
	})
	coalescer.Flush()
	coalescer.Enqueue(imapp.ConversationUpdate{
		Message:      domain.Message{ID: 2, Topic: topic, SenderID: 9001, Type: domain.MessageTypeText, Content: []byte("second"), TopicSeq: 2, Timestamp: 2},
		RecipientIDs: []int64{9001, 9002},
	})
	coalescer.Flush()

	conversations, err := repo.ListConversations(ctx, 9002, 10, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(conversations) != 1 {
		t.Fatalf("conversations=%d want 1", len(conversations))
	}
	got := conversations[0]
	if got.LastSeq != 2 || got.UnreadCount != 2 || got.LastMsgPreview != "second" {
		t.Fatalf("summary=%+v want seq=2 unread=2 preview=second", got)
	}
}

// TestConversationUnreadDoesNotCountSequenceGaps verifies unread is driven by
// actual message deltas from the coalescer, not by subtracting topic_seq.
// The sequence allocator leases ranges, so a restart can jump from 10 to 110.
func TestConversationUnreadDoesNotCountSequenceGaps(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()
	repo := imdata.NewConversationRepo(ts.data.DB(), testLogger)
	unreadRepo, ok := repo.(interface {
		UpsertConversationsWithUnread(context.Context, []int64, *domain.Message, uint64, map[int64]int32) error
	})
	if !ok {
		t.Fatal("conversation repo does not expose the unread-delta path")
	}

	first := &domain.Message{ID: 1, Topic: "p2p_7001_7002", SenderID: 7001, Type: domain.MessageTypeText, Content: []byte("a"), Timestamp: 1}
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{7001, 7002}, first, 10, map[int64]int32{7002: 1}); err != nil {
		t.Fatalf("first: %v", err)
	}
	second := &domain.Message{ID: 2, Topic: "p2p_7001_7002", SenderID: 7001, Type: domain.MessageTypeText, Content: []byte("b"), Timestamp: 2}
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{7001, 7002}, second, 110, map[int64]int32{7002: 1}); err != nil {
		t.Fatalf("second: %v", err)
	}

	conversations, err := repo.ListConversations(ctx, 7002, 10, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(conversations) != 1 {
		t.Fatalf("conversations=%d want 1", len(conversations))
	}
	if conversations[0].LastSeq != 110 || conversations[0].UnreadCount != 2 {
		t.Fatalf("summary=%+v want last_seq=110 unread=2", conversations[0])
	}
}
