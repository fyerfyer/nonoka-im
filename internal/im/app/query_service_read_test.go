package app

import (
	"context"
	"errors"
	"testing"
)

type unreadFixtureMessage struct {
	seq    uint64
	sender int64
	read   bool
}

type unreadFixtureReader struct {
	MessageReader
	messages   map[string][]unreadFixtureMessage
	maxSeq     map[string]uint64
	readStatus map[string][]uint64
}

func newUnreadFixtureReader() *unreadFixtureReader {
	return &unreadFixtureReader{
		messages:   make(map[string][]unreadFixtureMessage),
		maxSeq:     make(map[string]uint64),
		readStatus: make(map[string][]uint64),
	}
}

func (r *unreadFixtureReader) CountUnreadMessages(_ context.Context, userID int64, topic string, afterSeq, upToSeq uint64) (int32, error) {
	var count int32
	for _, msg := range r.messages[topic] {
		if msg.seq > afterSeq && msg.seq <= upToSeq && msg.sender != userID && !msg.read {
			count++
		}
	}
	return count, nil
}

func (r *unreadFixtureReader) UpdateReadStatus(_ context.Context, _ int64, topic string, upToSeq uint64) error {
	r.readStatus[topic] = append(r.readStatus[topic], upToSeq)
	for i := range r.messages[topic] {
		if r.messages[topic][i].seq <= upToSeq {
			r.messages[topic][i].read = true
		}
	}
	return nil
}

func (r *unreadFixtureReader) GetTopicMaxSeq(_ context.Context, topic string) (uint64, error) {
	return r.maxSeq[topic], nil
}

type unreadFixtureRepo struct {
	ConversationRepository
	cursor          map[string]uint64
	unread          map[string]int32
	failNextAdvance int
	onAdvanceFailed func()
}

func newUnreadFixtureRepo() *unreadFixtureRepo {
	return &unreadFixtureRepo{cursor: make(map[string]uint64), unread: make(map[string]int32)}
}

func (r *unreadFixtureRepo) ReadCursor(_ context.Context, _ int64, topic string) (uint64, error) {
	return r.cursor[topic], nil
}

func (r *unreadFixtureRepo) MarkRead(_ context.Context, _ int64, topic string, upToSeq uint64) error {
	if upToSeq >= r.cursor[topic] {
		r.unread[topic] = 0
	}
	return nil
}

func (r *unreadFixtureRepo) AdvanceRead(_ context.Context, _ int64, topic string, expectedReadSeq, upToSeq uint64, marked int32) (bool, error) {
	if r.failNextAdvance > 0 {
		r.failNextAdvance--
		if r.onAdvanceFailed != nil {
			r.onAdvanceFailed()
		}
		return false, nil
	}
	if r.cursor[topic] != expectedReadSeq || expectedReadSeq >= upToSeq {
		return false, nil
	}
	r.cursor[topic] = upToSeq
	r.unread[topic] -= marked
	if r.unread[topic] < 0 {
		r.unread[topic] = 0
	}
	return true, nil
}

func TestMarkReadSequenceGapConsumesAllUnread(t *testing.T) {
	reader := newUnreadFixtureReader()
	repo := newUnreadFixtureRepo()
	const topic = "p2p_1_2"
	reader.messages[topic] = []unreadFixtureMessage{{seq: 110, sender: 1}}
	reader.maxSeq[topic] = 110
	repo.cursor[topic] = 10
	repo.unread[topic] = 1

	svc := &QueryService{Reader: reader, Conversations: repo}
	if err := svc.MarkRead(context.Background(), 2, topic, 0); err != nil {
		t.Fatalf("mark read: %v", err)
	}
	if repo.cursor[topic] != 110 || repo.unread[topic] != 0 {
		t.Fatalf("cursor/unread = %d/%d, want 110/0", repo.cursor[topic], repo.unread[topic])
	}
	if got := reader.readStatus[topic]; len(got) != 1 || got[0] != 110 {
		t.Fatalf("mongo read status = %v, want [110]", got)
	}
}

func TestMarkReadPartialOnlyConsumesCoveredMessages(t *testing.T) {
	reader := newUnreadFixtureReader()
	repo := newUnreadFixtureRepo()
	const topic = "p2p_1_2"
	reader.messages[topic] = []unreadFixtureMessage{
		{seq: 20, sender: 1},
		{seq: 30, sender: 1},
		{seq: 110, sender: 1},
	}
	repo.cursor[topic] = 10
	repo.unread[topic] = 3

	svc := &QueryService{Reader: reader, Conversations: repo}
	if err := svc.MarkRead(context.Background(), 2, topic, 30); err != nil {
		t.Fatalf("mark partial read: %v", err)
	}
	if repo.cursor[topic] != 30 || repo.unread[topic] != 1 {
		t.Fatalf("cursor/unread = %d/%d, want 30/1", repo.cursor[topic], repo.unread[topic])
	}
}

func TestMarkReadDuplicateAndOutOfOrderIsMonotonic(t *testing.T) {
	reader := newUnreadFixtureReader()
	repo := newUnreadFixtureRepo()
	const topic = "p2p_1_2"
	reader.messages[topic] = []unreadFixtureMessage{{seq: 20, sender: 1}, {seq: 30, sender: 1}}
	repo.cursor[topic] = 10
	repo.unread[topic] = 2
	svc := &QueryService{Reader: reader, Conversations: repo}

	if err := svc.MarkRead(context.Background(), 2, topic, 30); err != nil {
		t.Fatalf("first mark read: %v", err)
	}
	if err := svc.MarkRead(context.Background(), 2, topic, 10); err != nil {
		t.Fatalf("out-of-order mark read: %v", err)
	}
	if repo.cursor[topic] != 30 || repo.unread[topic] != 0 {
		t.Fatalf("cursor/unread = %d/%d, want 30/0", repo.cursor[topic], repo.unread[topic])
	}
}

func TestMarkReadRetriesCASAndKeepsConcurrentUnread(t *testing.T) {
	reader := newUnreadFixtureReader()
	repo := newUnreadFixtureRepo()
	const topic = "p2p_1_2"
	reader.messages[topic] = []unreadFixtureMessage{
		{seq: 20, sender: 1},
		{seq: 30, sender: 1},
		{seq: 40, sender: 1},
	}
	repo.cursor[topic] = 10
	repo.unread[topic] = 2
	repo.failNextAdvance = 1
	repo.onAdvanceFailed = func() {
		// Simulate a coalescer flush racing the read receipt: the cursor moves
		// and a new message adds unread before the CAS retry.
		repo.cursor[topic] = 15
		repo.unread[topic]++
	}
	svc := &QueryService{Reader: reader, Conversations: repo}

	if err := svc.MarkRead(context.Background(), 2, topic, 30); err != nil {
		t.Fatalf("mark read: %v", err)
	}
	if repo.cursor[topic] != 30 {
		t.Fatalf("cursor = %d, want 30", repo.cursor[topic])
	}
	if repo.unread[topic] != 1 {
		t.Fatalf("unread = %d, want 1 (message at seq 40 must stay unread)", repo.unread[topic])
	}
}

func TestMarkReadIgnoresOwnMessages(t *testing.T) {
	reader := newUnreadFixtureReader()
	repo := newUnreadFixtureRepo()
	const topic = "grp_1"
	reader.messages[topic] = []unreadFixtureMessage{
		{seq: 20, sender: 7},
		{seq: 30, sender: 2},
	}
	repo.cursor[topic] = 10
	repo.unread[topic] = 1
	svc := &QueryService{
		Reader: reader, Conversations: repo, Authorizer: testAuthorizer{},
		MemberChecker: membershipCheckerStub{member: true},
	}

	if err := svc.MarkRead(context.Background(), 2, topic, 30); err != nil {
		t.Fatalf("mark read: %v", err)
	}
	if repo.cursor[topic] != 30 || repo.unread[topic] != 0 {
		t.Fatalf("cursor/unread = %d/%d, want 30/0", repo.cursor[topic], repo.unread[topic])
	}
}

func TestMarkReadEmptyTopicIsNoop(t *testing.T) {
	reader := newUnreadFixtureReader()
	repo := newUnreadFixtureRepo()
	svc := &QueryService{Reader: reader, Conversations: repo}
	if err := svc.MarkRead(context.Background(), 2, "p2p_1_2", 0); err != nil {
		t.Fatalf("mark read empty topic: %v", err)
	}
	if len(reader.readStatus["p2p_1_2"]) != 0 {
		t.Fatalf("empty topic should not update read flags: %v", reader.readStatus["p2p_1_2"])
	}
}

type membershipCheckerStub struct {
	member bool
	err    error
}

func (s membershipCheckerStub) IsGroupMember(context.Context, string, int64) (bool, error) {
	return s.member, s.err
}

type botIdentityStub struct {
	bot bool
	err error
}

func (s botIdentityStub) IsBotUser(context.Context, int64) (bool, error) {
	return s.bot, s.err
}

func TestQueryServiceAllowsMentionedBotAfterTopicACL(t *testing.T) {
	svc := &QueryService{
		Reader: newUnreadFixtureReader(), Authorizer: testAuthorizer{},
		MemberChecker: membershipCheckerStub{member: false},
		Bots:          botIdentityStub{bot: true},
	}
	if _, err := svc.authorize(context.Background(), 9, "grp_g1"); err != nil {
		t.Fatalf("bot group read failed: %v", err)
	}

	svc.Bots = botIdentityStub{bot: false}
	if _, err := svc.authorize(context.Background(), 9, "grp_g1"); !errors.Is(err, ErrTopicDenied) {
		t.Fatalf("non-member human error = %v, want ErrTopicDenied", err)
	}
}

func TestQueryServiceGroupReadRequiresDurableMembership(t *testing.T) {
	svc := &QueryService{
		Reader: newUnreadFixtureReader(), Authorizer: testAuthorizer{},
		MemberChecker: membershipCheckerStub{member: false},
	}
	if _, err := svc.authorize(context.Background(), 1, "grp_g1"); !errors.Is(err, ErrTopicDenied) {
		t.Fatalf("removed member authorize error = %v, want ErrTopicDenied", err)
	}

	svc.MemberChecker = membershipCheckerStub{member: true}
	if _, err := svc.authorize(context.Background(), 1, "grp_g1"); err != nil {
		t.Fatalf("durable member authorize failed: %v", err)
	}

	svc.MemberChecker = nil
	if _, err := svc.authorize(context.Background(), 1, "grp_g1"); !errors.Is(err, ErrAuthzUnavailable) {
		t.Fatalf("missing durable checker error = %v, want ErrAuthzUnavailable", err)
	}
}
