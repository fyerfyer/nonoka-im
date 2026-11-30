package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"nonoka-im/internal/im/domain"

	"github.com/go-kratos/kratos/v2/log"
)

type fakeConversationRepo struct {
	mu      sync.Mutex
	updates []conversationUpdateCall
}

type conversationUpdateCall struct {
	users []int64
	topic string
	seq   uint64
}

func (f *fakeConversationRepo) UpsertConversations(_ context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates = append(f.updates, conversationUpdateCall{
		users: append([]int64(nil), userIDs...), topic: msg.Topic, seq: topicSeq,
	})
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
