package app

import (
	"context"
	"errors"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

type fakeReplyStore struct {
	pending   []domain.PendingReply
	snapshot  []domain.PendingReply
	resolved  map[uint64]int64
	lastLimit int
	setCalls  int
}

func (s *fakeReplyStore) ListPendingReplies(_ context.Context, limit int) ([]domain.PendingReply, error) {
	s.lastLimit = limit
	source := s.pending
	if s.snapshot != nil {
		source = s.snapshot
	}
	out := make([]domain.PendingReply, 0, limit)
	for _, reply := range source {
		if s.snapshot == nil && s.resolved[reply.RunID] != 0 {
			continue
		}
		if len(out) == limit {
			break
		}
		out = append(out, reply)
	}
	return out, nil
}

func (s *fakeReplyStore) SetReplyMsgID(_ context.Context, runID uint64, clientMsgID string, msgID int64) (bool, error) {
	s.setCalls++
	if s.resolved == nil {
		s.resolved = make(map[uint64]int64)
	}
	for _, reply := range s.pending {
		if reply.RunID != runID || reply.ClientMsgID != clientMsgID {
			continue
		}
		if s.resolved[runID] != 0 {
			return false, nil
		}
		s.resolved[runID] = msgID
		return true, nil
	}
	return false, nil
}

type fakeReplyResolver struct {
	ids   map[string]int64
	errs  map[string]error
	calls []string
}

func (r *fakeReplyResolver) ResolveReplyMsgID(_ context.Context, _ int64, _, clientMsgID string) (int64, error) {
	r.calls = append(r.calls, clientMsgID)
	if err := r.errs[clientMsgID]; err != nil {
		return 0, err
	}
	return r.ids[clientMsgID], nil
}

func TestReplyReconcilerResolvesPendingRepliesIdempotently(t *testing.T) {
	store := &fakeReplyStore{pending: []domain.PendingReply{
		{RunID: 1, BotUserID: 9, Topic: "p2p_1_9", ClientMsgID: "agent-a"},
		{RunID: 2, BotUserID: 9, Topic: "p2p_1_9", ClientMsgID: "agent-b"},
		{RunID: 3, BotUserID: 9, Topic: "p2p_1_9", ClientMsgID: "agent-c"},
	}}
	resolver := &fakeReplyResolver{ids: map[string]int64{"agent-a": 42, "agent-c": 44}}
	r := &ReplyReconciler{Store: store, Resolver: resolver, BatchSize: 10}

	resolved, err := r.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if resolved != 2 {
		t.Fatalf("resolved = %d, want 2", resolved)
	}
	if store.resolved[1] != 42 || store.resolved[3] != 44 {
		t.Fatalf("resolved map = %+v, want runs 1=42 and 3=44", store.resolved)
	}
	if _, ok := store.resolved[2]; ok {
		t.Fatalf("run 2 has no durable msg id and must stay pending: %+v", store.resolved)
	}
	if store.lastLimit != 10 {
		t.Fatalf("batch limit = %d, want 10", store.lastLimit)
	}

	// A second pass only retries the unresolved reply and cannot double-write
	// the rows resolved above.
	before := store.setCalls
	resolved, err = r.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if resolved != 0 {
		t.Fatalf("resolved = %d on second pass, want 0", resolved)
	}
	if store.setCalls != before {
		t.Fatalf("SetReplyMsgID calls = %d, want no write for unresolved run 2", store.setCalls-before)
	}
}

func TestReplyReconcilerContinuesAfterLookupError(t *testing.T) {
	store := &fakeReplyStore{pending: []domain.PendingReply{
		{RunID: 1, BotUserID: 9, Topic: "p2p_1_9", ClientMsgID: "broken"},
		{RunID: 2, BotUserID: 9, Topic: "p2p_1_9", ClientMsgID: "fine"},
	}}
	resolver := &fakeReplyResolver{
		ids:  map[string]int64{"fine": 77},
		errs: map[string]error{"broken": errors.New("mongo unavailable")},
	}
	r := &ReplyReconciler{Store: store, Resolver: resolver}

	resolved, err := r.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("Reconcile must tolerate one lookup failure: %v", err)
	}
	if resolved != 1 || store.resolved[2] != 77 {
		t.Fatalf("resolved=%d map=%+v, want run 2 resolved to 77", resolved, store.resolved)
	}
}

func TestReplyReconcilerBoundsBatch(t *testing.T) {
	store := &fakeReplyStore{pending: []domain.PendingReply{
		{RunID: 1, ClientMsgID: "a"},
		{RunID: 2, ClientMsgID: "b"},
		{RunID: 3, ClientMsgID: "c"},
	}}
	resolver := &fakeReplyResolver{ids: map[string]int64{"a": 1, "b": 2, "c": 3}}
	r := &ReplyReconciler{Store: store, Resolver: resolver, BatchSize: 2}

	resolved, err := r.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if resolved != 2 || store.lastLimit != 2 || len(store.resolved) != 2 {
		t.Fatalf("resolved=%d limit=%d map=%+v, want exactly 2", resolved, store.lastLimit, store.resolved)
	}
	resolved, err = r.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if resolved != 1 || len(store.resolved) != 3 {
		t.Fatalf("resolved=%d map=%+v, want the remaining reply", resolved, store.resolved)
	}
}

func TestReplyReconcilerSkipsConcurrentUpdate(t *testing.T) {
	store := &fakeReplyStore{
		snapshot: []domain.PendingReply{{RunID: 1, ClientMsgID: "a"}},
		resolved: map[uint64]int64{1: 10},
	}
	resolver := &fakeReplyResolver{ids: map[string]int64{"a": 20}}
	r := &ReplyReconciler{Store: store, Resolver: resolver}

	// The list snapshot still contains the row, but another replica wrote it
	// first; the idempotent update reports no change and is not counted.
	resolved, err := r.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if resolved != 0 || store.resolved[1] != 10 {
		t.Fatalf("resolved=%d map=%+v, want no overwrite", resolved, store.resolved)
	}
	if store.setCalls != 1 {
		t.Fatalf("SetReplyMsgID calls = %d, want 1", store.setCalls)
	}
}
