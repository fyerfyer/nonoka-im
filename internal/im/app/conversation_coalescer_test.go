package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"

	"github.com/go-kratos/kratos/v2/log"
)

type fakeConversationRepo struct {
	mu      sync.Mutex
	updates []conversationUpdateCall
}

type conversationUpdateCall struct {
	users       []int64
	topic       string
	seq         uint64
	unread      map[int64]int32
	readThrough map[int64]uint64
}

func (f *fakeConversationRepo) record(userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32, readThrough map[int64]uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	copied := make(map[int64]int32, len(unread))
	for id, n := range unread {
		copied[id] = n
	}
	reads := make(map[int64]uint64, len(readThrough))
	for id, seq := range readThrough {
		reads[id] = seq
	}
	f.updates = append(f.updates, conversationUpdateCall{
		users: append([]int64(nil), userIDs...), topic: msg.Topic, seq: topicSeq, unread: copied, readThrough: reads,
	})
}

func (f *fakeConversationRepo) UpsertConversations(_ context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64) error {
	f.record(userIDs, msg, topicSeq, nil, nil)
	return nil
}

func (f *fakeConversationRepo) UpsertConversationsWithUnread(_ context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32) error {
	f.record(userIDs, msg, topicSeq, unread, nil)
	return nil
}

func (f *fakeConversationRepo) UpsertConversationsWithReadThrough(_ context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32, readThrough map[int64]uint64) error {
	f.record(userIDs, msg, topicSeq, unread, readThrough)
	return nil
}

func (f *fakeConversationRepo) ListConversations(context.Context, int64, int32, int64) ([]*domain.Conversation, error) {
	return nil, nil
}

func (f *fakeConversationRepo) MarkRead(context.Context, int64, string, uint64) error { return nil }

func (f *fakeConversationRepo) ReadCursor(context.Context, int64, string) (uint64, error) {
	return 0, nil
}

func (f *fakeConversationRepo) AdvanceRead(context.Context, int64, string, uint64, uint64, int32) (bool, error) {
	return true, nil
}

func TestConversationCoalescerMergesTopicBurst(t *testing.T) {
	repo := &fakeConversationRepo{}
	c := NewConversationCoalescer(repo, log.DefaultLogger, time.Hour, 100, 2)
	for i := uint64(1); i <= 5; i++ {
		c.Enqueue(ConversationUpdate{
			Message:      domain.Message{Topic: "grp_1", SenderID: 10, TopicSeq: i},
			RecipientIDs: []int64{10, int64(100 + i)},
			IsGroup:      true,
			GroupMembers: []int64{10, 11, 12},
		})
	}
	c.Flush()

	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.updates) != 1 {
		t.Fatalf("updates=%d want 1", len(repo.updates))
	}
	got := repo.updates[0]
	if got.topic != "grp_1" || got.seq != 5 {
		t.Fatalf("topic/seq=%s/%d want grp_1/5", got.topic, got.seq)
	}
	wantUsers := map[int64]bool{10: true, 11: true, 12: true}
	for _, id := range got.users {
		delete(wantUsers, id)
	}
	if len(wantUsers) != 0 {
		t.Fatalf("missing recipients: %v (got %v)", wantUsers, got.users)
	}
	if got.unread[11] != 5 || got.unread[12] != 5 {
		t.Fatalf("unread=%v, want 11/12 each +5", got.unread)
	}
	if _, ok := got.unread[10]; ok {
		t.Fatalf("sender must not be counted unread: %v", got.unread)
	}
}

func TestConversationCoalescerBatchAccumulatesUnreadAndUsesLatest(t *testing.T) {
	repo := &fakeConversationRepo{}
	c := NewConversationCoalescer(repo, log.DefaultLogger, time.Hour, 100, 1)
	c.EnqueueBatch(ConversationBatchUpdate{
		Messages: []domain.Message{
			{Topic: "grp_9", SenderID: 1, TopicSeq: 1},
			{Topic: "grp_9", SenderID: 2, TopicSeq: 2},
			{Topic: "grp_9", SenderID: 1, TopicSeq: 3},
			// Canonical duplicate carried a higher seq; it repairs the cursor
			// but must not add unread again.
			{Topic: "grp_9", SenderID: 3, TopicSeq: 9},
		},
		Inserted:     []bool{true, true, true, false},
		IsGroup:      true,
		GroupMembers: []int64{1, 2, 3},
		RecipientIDs: []int64{1, 2, 3},
	})
	c.Flush()

	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.updates) != 1 {
		t.Fatalf("updates=%d want 1", len(repo.updates))
	}
	got := repo.updates[0]
	if got.topic != "grp_9" || got.seq != 9 {
		t.Fatalf("topic/seq=%s/%d want grp_9/9", got.topic, got.seq)
	}
	// seq1 sender1 -> 2,3; seq2 sender2 -> 1,3; seq3 sender1 -> 2,3.
	want := map[int64]int32{1: 1, 2: 2, 3: 3}
	for id, n := range want {
		if got.unread[id] != n {
			t.Fatalf("unread[%d]=%d want %d (all: %v)", id, got.unread[id], n, got.unread)
		}
	}
	if len(got.unread) != len(want) {
		t.Fatalf("unread=%v want exactly %v", got.unread, want)
	}
	for _, id := range []int64{1, 2, 3} {
		found := false
		for _, user := range got.users {
			if user == id {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("recipient %d missing from %v", id, got.users)
		}
	}
	wantRead := map[int64]uint64{1: 3, 2: 2, 3: 9}
	for id, seq := range wantRead {
		if got.readThrough[id] != seq {
			t.Fatalf("readThrough[%d]=%d want %d (all: %v)", id, got.readThrough[id], seq, got.readThrough)
		}
	}
}

func TestConversationCoalescerBatchFormerMemberSenderHasNoUnread(t *testing.T) {
	repo := &fakeConversationRepo{}
	c := NewConversationCoalescer(repo, log.DefaultLogger, time.Hour, 100, 1)
	c.EnqueueBatch(ConversationBatchUpdate{
		Messages: []domain.Message{
			{Topic: "grp_left", SenderID: 1, TopicSeq: 1},
			{Topic: "grp_left", SenderID: 3, TopicSeq: 2},
		},
		Inserted:     []bool{true, true},
		IsGroup:      true,
		GroupMembers: []int64{1, 2},
		RecipientIDs: []int64{1, 2},
	})
	c.Flush()

	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.updates) != 1 {
		t.Fatalf("updates=%d want 1", len(repo.updates))
	}
	got := repo.updates[0]
	want := map[int64]int32{1: 1, 2: 2}
	for id, n := range want {
		if got.unread[id] != n {
			t.Fatalf("unread[%d]=%d want %d (all: %v)", id, got.unread[id], n, got.unread)
		}
	}
	if _, ok := got.unread[3]; ok {
		t.Fatalf("former member sender must not receive unread: %v", got.unread)
	}
	found := false
	for _, id := range got.users {
		if id == 3 {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("former member sender must still get a summary row: %v", got.users)
	}
}

func TestConversationCoalescerBatchFlushesThousandRecipientsOnce(t *testing.T) {
	repo := &fakeConversationRepo{}
	c := NewConversationCoalescer(repo, log.DefaultLogger, time.Hour, 100, 2)
	members := make([]int64, 1000)
	for i := range members {
		members[i] = int64(i + 1)
	}
	c.EnqueueBatch(ConversationBatchUpdate{
		Messages:     []domain.Message{{Topic: "grp_1000", SenderID: 1, TopicSeq: 7}},
		Inserted:     []bool{true},
		IsGroup:      true,
		GroupMembers: members,
		RecipientIDs: members,
	})
	c.Flush()

	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.updates) != 1 {
		t.Fatalf("updates=%d want one flush per topic", len(repo.updates))
	}
	got := repo.updates[0]
	if len(got.users) != len(members) {
		t.Fatalf("recipients=%d want %d", len(got.users), len(members))
	}
	if got.unread[2] != 1 || got.unread[1000] != 1 {
		t.Fatalf("unread[2]=%d unread[1000]=%d want 1", got.unread[2], got.unread[1000])
	}
	if _, ok := got.unread[1]; ok {
		t.Fatalf("sender must not be counted unread: %v", got.unread)
	}
}

func TestConversationCoalescerDuplicateEnqueueDoesNotIncrementUnread(t *testing.T) {
	repo := &fakeConversationRepo{}
	c := NewConversationCoalescer(repo, log.DefaultLogger, time.Hour, 100, 1)
	c.Enqueue(ConversationUpdate{
		Message:      domain.Message{Topic: "grp_dup", SenderID: 1, TopicSeq: 5},
		IsGroup:      true,
		GroupMembers: []int64{1, 2},
	})
	c.Enqueue(ConversationUpdate{
		Message:      domain.Message{Topic: "grp_dup", SenderID: 1, TopicSeq: 5},
		IsGroup:      true,
		GroupMembers: []int64{1, 2},
		Duplicate:    true,
	})
	c.Flush()

	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.updates) != 1 {
		t.Fatalf("updates=%d want 1", len(repo.updates))
	}
	got := repo.updates[0]
	if got.seq != 5 || got.unread[2] != 1 {
		t.Fatalf("seq/unread=%d/%d want 5/1 (%v)", got.seq, got.unread[2], got.unread)
	}
	if _, ok := got.unread[1]; ok {
		t.Fatalf("sender must not be counted unread: %v", got.unread)
	}
}

func TestConversationCoalescerSeparatesTopics(t *testing.T) {
	repo := &fakeConversationRepo{}
	c := NewConversationCoalescer(repo, log.DefaultLogger, time.Hour, 100, 1)
	c.Enqueue(ConversationUpdate{Message: domain.Message{Topic: "p2p_1_2", SenderID: 1, TopicSeq: 9}, RecipientIDs: []int64{1, 2}})
	c.Enqueue(ConversationUpdate{Message: domain.Message{Topic: "p2p_1_3", SenderID: 1, TopicSeq: 4}, RecipientIDs: []int64{1, 3}})
	c.Flush()

	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.updates) != 2 {
		t.Fatalf("updates=%d want 2", len(repo.updates))
	}
}

func TestConversationCoalescerStopFlushes(t *testing.T) {
	repo := &fakeConversationRepo{}
	c := NewConversationCoalescer(repo, log.DefaultLogger, time.Hour, 100, 1)
	c.Start(context.Background())
	c.Enqueue(ConversationUpdate{Message: domain.Message{Topic: "grp_2", SenderID: 7, TopicSeq: 1}, IsGroup: true, GroupMembers: []int64{7}})
	c.Stop()
	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.updates) != 1 {
		t.Fatalf("updates=%d want 1", len(repo.updates))
	}
}

func TestConversationCoalescerDropsAtTopicCapacity(t *testing.T) {
	repo := &fakeConversationRepo{}
	c := NewConversationCoalescer(repo, log.DefaultLogger, time.Hour, 1, 1)
	c.Enqueue(ConversationUpdate{Message: domain.Message{Topic: "p2p_1_2", SenderID: 1, TopicSeq: 1}, RecipientIDs: []int64{1, 2}})
	c.Enqueue(ConversationUpdate{Message: domain.Message{Topic: "p2p_1_3", SenderID: 1, TopicSeq: 1}, RecipientIDs: []int64{1, 3}})
	c.Flush()
	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.updates) != 1 {
		t.Fatalf("updates=%d want 1 (second topic dropped at capacity)", len(repo.updates))
	}
}
