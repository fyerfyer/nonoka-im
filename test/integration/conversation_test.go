package integration

import (
	"context"
	"testing"
	"time"

	imdata "github.com/fyerfyer/nonoka-im/internal/data/im"
	imapp "github.com/fyerfyer/nonoka-im/internal/im/app"
	"github.com/fyerfyer/nonoka-im/internal/im/domain"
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

// TestConversationUnreadClampedToReadCursor covers a coalesced batch that
// spans already-read sequences. The user read through seq 50 before the
// summary flush for batch 41..51 lands; only seq 51 may remain unread even
// though the coalescer counted eleven new messages.
func TestConversationUnreadClampedToReadCursor(t *testing.T) {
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
	query := &imapp.QueryService{Reader: ts.storage, Conversations: repo}
	topic := "p2p_8601_8602"

	seed := &domain.Message{
		ID: 8601, Topic: topic, SenderID: 8601, Type: domain.MessageTypeText,
		Content: []byte("before cursor"), TopicSeq: 40, ClientMsgID: "clamp-seed",
		Timestamp: time.Now().Unix(),
	}
	if _, _, err := ts.storage.SaveP2P(ctx, seed, nil); err != nil {
		t.Fatalf("save seed: %v", err)
	}
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{8601, 8602}, seed, 40, map[int64]int32{8602: 1}); err != nil {
		t.Fatalf("seed summary: %v", err)
	}
	if err := query.MarkRead(ctx, 8602, topic, 50); err != nil {
		t.Fatalf("mark read through 50: %v", err)
	}

	latest := &domain.Message{
		ID: 8651, Topic: topic, SenderID: 8601, Type: domain.MessageTypeText,
		Content: []byte("tail"), TopicSeq: 51, ClientMsgID: "clamp-tail",
		Timestamp: time.Now().Unix(),
	}
	if _, _, err := ts.storage.SaveP2P(ctx, latest, nil); err != nil {
		t.Fatalf("save latest: %v", err)
	}
	// The coalescer saw all of 41..51 before the read receipt was persisted and
	// asks the repo to add eleven unread messages in one update.
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{8601, 8602}, latest, 51, map[int64]int32{8602: 11}); err != nil {
		t.Fatalf("flush batch: %v", err)
	}

	rows, err := repo.ListConversations(ctx, 8602, 10, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("conversations=%d want 1", len(rows))
	}
	got := rows[0]
	if got.LastSeq != 51 || got.LastReadSeq != 50 || got.UnreadCount != 1 {
		t.Fatalf("summary=%+v want last_seq=51 last_read_seq=50 unread=1", got)
	}
}

// TestMarkConversationReadExactUnread covers the gap between allocated topic
// sequences: reading everything must clear the badge even when seq jumps
// 10 -> 110, and a partial read must only consume covered messages.
func TestMarkConversationReadExactUnread(t *testing.T) {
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
	query := &imapp.QueryService{Reader: ts.storage, Conversations: repo}

	allTopic := "p2p_8001_8002"
	all := &domain.Message{
		ID: 8101, Topic: allTopic, SenderID: 8001, Type: domain.MessageTypeText,
		Content: []byte("gap tail"), TopicSeq: 110, ClientMsgID: "exact-unread-110",
		Timestamp: time.Now().Unix(),
	}
	if _, _, err := ts.storage.SaveP2P(ctx, all, nil); err != nil {
		t.Fatalf("save gap message: %v", err)
	}
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{8001, 8002}, all, 110, map[int64]int32{8002: 1}); err != nil {
		t.Fatalf("seed summary: %v", err)
	}
	if err := query.MarkRead(ctx, 8002, allTopic, 0); err != nil {
		t.Fatalf("mark all read: %v", err)
	}
	rows, err := repo.ListConversations(ctx, 8002, 10, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 || rows[0].LastReadSeq != 110 || rows[0].UnreadCount != 0 {
		t.Fatalf("summary=%+v want last_read_seq=110 unread=0", rows)
	}

	partialTopic := "p2p_8003_8004"
	for i, seq := range []uint64{10, 20, 110} {
		msg := &domain.Message{
			ID: int64(8200 + i), Topic: partialTopic, SenderID: 8003, Type: domain.MessageTypeText,
			Content: []byte("msg"), TopicSeq: seq, ClientMsgID: "exact-partial-" + string(rune('a'+i)),
			Timestamp: time.Now().Unix(),
		}
		if _, _, err := ts.storage.SaveP2P(ctx, msg, nil); err != nil {
			t.Fatalf("save partial message seq=%d: %v", seq, err)
		}
		if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{8003, 8004}, msg, seq, map[int64]int32{8004: 1}); err != nil {
			t.Fatalf("seed partial summary seq=%d: %v", seq, err)
		}
	}
	if err := query.MarkRead(ctx, 8004, partialTopic, 20); err != nil {
		t.Fatalf("mark partial read: %v", err)
	}
	rows, err = repo.ListConversations(ctx, 8004, 10, 0)
	if err != nil {
		t.Fatalf("list partial: %v", err)
	}
	if len(rows) != 1 || rows[0].LastReadSeq != 20 || rows[0].UnreadCount != 1 {
		t.Fatalf("partial summary=%+v want last_read_seq=20 unread=1", rows)
	}
	// Out-of-order/duplicate receipts must not move the watermark back or
	// consume the message above it.
	if err := query.MarkRead(ctx, 8004, partialTopic, 10); err != nil {
		t.Fatalf("out-of-order mark read: %v", err)
	}
	rows, _ = repo.ListConversations(ctx, 8004, 10, 0)
	if rows[0].LastReadSeq != 20 || rows[0].UnreadCount != 1 {
		t.Fatalf("after out-of-order summary=%+v want 20/1", rows[0])
	}
	if err := query.MarkRead(ctx, 8004, partialTopic, 0); err != nil {
		t.Fatalf("mark rest read: %v", err)
	}
	rows, _ = repo.ListConversations(ctx, 8004, 10, 0)
	if rows[0].LastReadSeq != 110 || rows[0].UnreadCount != 0 {
		t.Fatalf("final summary=%+v want last_read_seq=110 unread=0", rows[0])
	}
}

// TestMarkConversationReadBeforeCoalescerInsert covers the first-message race:
// the read receipt can arrive before the conversation row exists. The read
// cursor must still be persisted so the coalescer does not later add the
// already-read message as unread.
func TestMarkConversationReadBeforeCoalescerInsert(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()
	repo := imdata.NewConversationRepo(ts.data.DB(), testLogger)
	query := &imapp.QueryService{Reader: ts.storage, Conversations: repo}
	topic := "p2p_8401_8402"

	first := &domain.Message{
		ID: 8501, Topic: topic, SenderID: 8401, Type: domain.MessageTypeText,
		Content: []byte("first"), TopicSeq: 5, ClientMsgID: "read-before-coalescer-1",
		Timestamp: time.Now().Unix(),
	}
	if _, _, err := ts.storage.SaveP2P(ctx, first, nil); err != nil {
		t.Fatalf("save message: %v", err)
	}
	if err := query.MarkRead(ctx, 8402, topic, 0); err != nil {
		t.Fatalf("mark read before summary: %v", err)
	}
	rows, err := repo.ListConversations(ctx, 8402, 10, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 || rows[0].LastReadSeq != 5 || rows[0].UnreadCount != 0 {
		t.Fatalf("summary=%+v want last_read_seq=5 unread=0", rows)
	}

	// The placeholder must not pretend the topic already has a message: a
	// delayed coalescer flush still needs to install the preview and last_seq.
	unreadRepo, ok := repo.(interface {
		UpsertConversationsWithUnread(context.Context, []int64, *domain.Message, uint64, map[int64]int32) error
	})
	if !ok {
		t.Fatal("conversation repo does not expose the unread-delta path")
	}
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{8401, 8402}, first, 5, map[int64]int32{8402: 1}); err != nil {
		t.Fatalf("delayed coalescer flush: %v", err)
	}
	rows, err = repo.ListConversations(ctx, 8402, 10, 0)
	if err != nil {
		t.Fatalf("list after delayed flush: %v", err)
	}
	if len(rows) != 1 || rows[0].LastSeq != 5 || rows[0].LastReadSeq != 5 || rows[0].UnreadCount != 0 || rows[0].LastMsgPreview != "first" {
		t.Fatalf("summary after delayed flush=%+v want seq=5 read=5 unread=0 preview=first", rows)
	}

	// A subsequent system read has no conversation summary and must not create
	// a bogus row.
	if err := query.MarkRead(ctx, 8402, "sys_8402", 1); err != nil {
		t.Fatalf("mark system read: %v", err)
	}
	rows, err = repo.ListConversations(ctx, 8402, 10, 0)
	if err != nil {
		t.Fatalf("list after system: %v", err)
	}
	for _, row := range rows {
		if row.Topic == "sys_8402" {
			t.Fatalf("system topic created a conversation row: %+v", row)
		}
	}
}

// TestConversationCoalescerDoesNotReaddUnreadAfterMarkRead verifies the
// upsert guard: a coalesced write that lands after MarkRead must not resurrect
// unread for messages the user already read, while a genuinely newer message
// still increments the badge.
func TestConversationCoalescerDoesNotReaddUnreadAfterMarkRead(t *testing.T) {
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
	query := &imapp.QueryService{Reader: ts.storage, Conversations: repo}
	topic := "p2p_8101_8102"

	first := &domain.Message{
		ID: 8301, Topic: topic, SenderID: 8101, Type: domain.MessageTypeText,
		Content: []byte("first"), TopicSeq: 10, ClientMsgID: "coalesce-readd-1",
		Timestamp: time.Now().Unix(),
	}
	if _, _, err := ts.storage.SaveP2P(ctx, first, nil); err != nil {
		t.Fatalf("save first: %v", err)
	}
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{8101, 8102}, first, 10, map[int64]int32{8102: 1}); err != nil {
		t.Fatalf("seed first: %v", err)
	}
	if err := query.MarkRead(ctx, 8102, topic, 10); err != nil {
		t.Fatalf("mark first read: %v", err)
	}
	// A delayed coalescer flush for the same/message seq arrives after the
	// read receipt; the guard must keep unread at zero.
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{8101, 8102}, first, 10, map[int64]int32{8102: 1}); err != nil {
		t.Fatalf("delayed flush: %v", err)
	}
	rows, _ := repo.ListConversations(ctx, 8102, 10, 0)
	if rows[0].UnreadCount != 0 {
		t.Fatalf("unread = %d after delayed flush, want 0", rows[0].UnreadCount)
	}

	newer := &domain.Message{
		ID: 8302, Topic: topic, SenderID: 8101, Type: domain.MessageTypeText,
		Content: []byte("newer"), TopicSeq: 110, ClientMsgID: "coalesce-readd-2",
		Timestamp: time.Now().Unix(),
	}
	if _, _, err := ts.storage.SaveP2P(ctx, newer, nil); err != nil {
		t.Fatalf("save newer: %v", err)
	}
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{8101, 8102}, newer, 110, map[int64]int32{8102: 1}); err != nil {
		t.Fatalf("flush newer: %v", err)
	}
	rows, _ = repo.ListConversations(ctx, 8102, 10, 0)
	if rows[0].LastSeq != 110 || rows[0].UnreadCount != 1 {
		t.Fatalf("summary=%+v want last_seq=110 unread=1", rows[0])
	}
}

// TestSenderDoesNotAdvanceReadCursor is the regression for the unread badge
// stuck forever after a user replies to an unread message. Sending may update
// the preview/last_seq, but only MarkRead may advance last_read_seq.
func TestSenderDoesNotAdvanceReadCursor(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := context.Background()
	repo := imdata.NewConversationRepo(ts.data.DB(), testLogger)
	unreadRepo, ok := repo.(interface {
		UpsertConversationsWithUnread(context.Context, []int64, *domain.Message, uint64, map[int64]int32) error
	})
	if !ok {
		t.Fatal("conversation repo does not expose unread deltas")
	}
	const topic = "p2p_9301_9302"
	first := &domain.Message{
		ID: 9301, Topic: topic, SenderID: 9301, Type: domain.MessageTypeText,
		Content: []byte("unread"), TopicSeq: 1, ClientMsgID: "unread-1", Timestamp: time.Now().Unix(),
	}
	if _, _, err := ts.storage.SaveP2P(ctx, first, nil); err != nil {
		t.Fatalf("save first: %v", err)
	}
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{9301, 9302}, first, 1, map[int64]int32{9302: 1}); err != nil {
		t.Fatalf("summary first: %v", err)
	}
	second := &domain.Message{
		ID: 9302, Topic: topic, SenderID: 9302, Type: domain.MessageTypeText,
		Content: []byte("reply"), TopicSeq: 2, ClientMsgID: "reply-2", Timestamp: time.Now().Unix(),
	}
	if _, _, err := ts.storage.SaveP2P(ctx, second, nil); err != nil {
		t.Fatalf("save second: %v", err)
	}
	if err := unreadRepo.UpsertConversationsWithUnread(ctx, []int64{9301, 9302}, second, 2, map[int64]int32{9301: 1}); err != nil {
		t.Fatalf("summary second: %v", err)
	}
	rows, err := repo.ListConversations(ctx, 9302, 10, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 || rows[0].LastReadSeq != 0 || rows[0].UnreadCount != 1 {
		t.Fatalf("sender summary=%+v want last_read=0 unread=1", rows)
	}
	query := &imapp.QueryService{Reader: ts.storage, Conversations: repo}
	if err := query.MarkRead(ctx, 9302, topic, 2); err != nil {
		t.Fatalf("mark read: %v", err)
	}
	rows, err = repo.ListConversations(ctx, 9302, 10, 0)
	if err != nil {
		t.Fatalf("list after read: %v", err)
	}
	if len(rows) != 1 || rows[0].LastReadSeq != 2 || rows[0].UnreadCount != 0 {
		t.Fatalf("after mark read=%+v want last_read=2 unread=0", rows)
	}
}
