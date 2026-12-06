package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type testAuthorizer struct{ deny bool }

func (a testAuthorizer) CanAccessTopic(context.Context, int64, string) error {
	if a.deny {
		return errors.New("denied")
	}
	return nil
}
func (a testAuthorizer) CanReadFile(context.Context, int64, string) error { return nil }
func (a testAuthorizer) CanExecuteTool(context.Context, int64, int64, string, string, string, string) error {
	return nil
}

type testProducer struct{ sent *domain.Message }

func (p *testProducer) Produce(_ context.Context, msg *domain.Message) error {
	p.sent = msg
	return nil
}

func TestMessageServiceSendValidation(t *testing.T) {
	producer := &testProducer{}
	svc := &MessageService{Producer: producer, Authorizer: testAuthorizer{}}
	if _, err := svc.Send(context.Background(), SendRequest{Topic: "p2p_1_2"}); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected auth error, got %v", err)
	}
	if _, err := svc.Send(context.Background(), SendRequest{ActorID: 1}); !errors.Is(err, ErrClientMsgIDReq) {
		t.Fatalf("expected client id error, got %v", err)
	}
	if _, err := svc.Send(context.Background(), SendRequest{ActorID: 1, Topic: "bad", Type: domain.MessageTypeText, ClientMsgID: "c"}); !errors.Is(err, ErrInvalidTopic) {
		t.Fatalf("expected invalid topic, got %v", err)
	}
	tooLarge := SendRequest{ActorID: 1, Topic: "p2p_1_2", Type: domain.MessageTypeText, ClientMsgID: "c", Content: []byte(strings.Repeat("x", maxContentSize+1))}
	if _, err := svc.Send(context.Background(), tooLarge); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("expected message too large, got %v", err)
	}
	result, err := svc.Send(context.Background(), SendRequest{ActorID: 1, Topic: "p2p_2_1", Type: domain.MessageTypeText, ClientMsgID: "c1", Content: []byte("hi")})
	if err != nil {
		t.Fatalf("send failed: %v", err)
	}
	if result.ClientMsgID != "c1" || producer.sent == nil || producer.sent.Topic != "p2p_1_2" {
		t.Fatalf("unexpected send result=%+v sent=%+v", result, producer.sent)
	}
}

func TestMessageServiceSendDenied(t *testing.T) {
	svc := &MessageService{Producer: &testProducer{}, Authorizer: testAuthorizer{deny: true}}
	_, err := svc.Send(context.Background(), SendRequest{ActorID: 1, Topic: "grp_123", Type: domain.MessageTypeText, ClientMsgID: "c"})
	if !errors.Is(err, ErrTopicDenied) {
		t.Fatalf("expected topic denied, got %v", err)
	}
}

func TestMessageServiceP2PUsesDeterministicACL(t *testing.T) {
	producer := &testProducer{}
	svc := &MessageService{Producer: producer, Authorizer: testAuthorizer{deny: true}}
	if _, err := svc.Send(context.Background(), SendRequest{ActorID: 1, Topic: "p2p_1_2", Type: domain.MessageTypeText, ClientMsgID: "c"}); err != nil {
		t.Fatalf("P2P send should not consult the group authorizer: %v", err)
	}
	if producer.sent == nil {
		t.Fatal("message was not produced")
	}
	// A user outside the deterministic topic must still be rejected.
	if _, err := svc.Send(context.Background(), SendRequest{ActorID: 3, Topic: "p2p_1_2", Type: domain.MessageTypeText, ClientMsgID: "c2"}); !errors.Is(err, ErrTopicDenied) {
		t.Fatalf("expected outsider denial, got %v", err)
	}
}

type mentionWriterStub struct {
	MessageWriter
	savedMentions []int64
}

func (w *mentionWriterStub) SaveGroup(context.Context, *domain.Message, *domain.OutboxEvent) (bool, error) {
	return false, nil
}
func (w *mentionWriterStub) SaveMentionInbox(_ context.Context, _ *domain.Message, ids []int64) error {
	w.savedMentions = append([]int64(nil), ids...)
	return nil
}
func (w *mentionWriterStub) BackupTopicSeq(context.Context, string, uint64) error { return nil }

type memberReaderStub struct{ members []int64 }

func (m memberReaderStub) GetGroupMembers(context.Context, string) ([]int64, error) {
	return append([]int64(nil), m.members...), nil
}

type fixedIDStub struct{}

func (fixedIDStub) NextID() (int64, error) { return 99, nil }

type fixedSeqStub struct{}

func (fixedSeqStub) NextSeq(context.Context, string) (uint64, error) { return 1, nil }
func (fixedSeqStub) NextSeqBatch(context.Context, string, int) ([]uint64, error) {
	return []uint64{1}, nil
}

func TestHandleIncomingFiltersGroupMentionsToMembers(t *testing.T) {
	writer := &mentionWriterStub{}
	svc := &MessageService{
		Writer:       writer,
		IDs:          fixedIDStub{},
		Seqs:         fixedSeqStub{},
		GroupMembers: memberReaderStub{members: []int64{1, 2}},
	}
	result, err := svc.HandleIncoming(context.Background(), domain.Message{
		Topic: "grp_abc", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("hello"), ClientMsgID: "c1",
		MentionedUserIDs: []int64{2, 3, 2, 99},
	})
	if err != nil {
		t.Fatalf("handle incoming: %v", err)
	}
	want := []int64{2}
	if len(writer.savedMentions) != 1 || writer.savedMentions[0] != 2 {
		t.Fatalf("mention inbox = %v, want %v", writer.savedMentions, want)
	}
	if len(result.Message.MentionedUserIDs) != 1 || result.Message.MentionedUserIDs[0] != 2 {
		t.Fatalf("push mentions = %v, want %v", result.Message.MentionedUserIDs, want)
	}
}

func TestFilterMentionsDropsNonMembersAndDuplicates(t *testing.T) {
	got := filterMentions([]int64{5, 6}, []int64{6, 7, 6, 5})
	if len(got) != 2 || got[0] != 6 || got[1] != 5 {
		t.Fatalf("filterMentions = %v, want [6 5]", got)
	}
}

type countingIDStub struct{ n int64 }

func (s *countingIDStub) NextID() (int64, error) { s.n++; return s.n, nil }

type countingSeqStub struct{ n uint64 }

func (s *countingSeqStub) NextSeq(context.Context, string) (uint64, error) {
	s.n++
	return s.n, nil
}
func (s *countingSeqStub) NextSeqBatch(_ context.Context, _ string, count int) ([]uint64, error) {
	out := make([]uint64, count)
	for i := range out {
		s.n++
		out[i] = s.n
	}
	return out, nil
}

type batchWriterStub struct {
	MessageWriter
	batches         [][]*domain.Message
	mentions        [][]int64
	backups         int
	inserted        int
	partialInserted []int
	duplicate       bool
	batchErr        error
}

func (w *batchWriterStub) SaveGroupBatch(_ context.Context, msgs []*domain.Message) ([]int, bool, error) {
	if w.batchErr != nil {
		return append([]int(nil), w.partialInserted...), false, w.batchErr
	}
	cp := make([]*domain.Message, len(msgs))
	copy(cp, msgs)
	w.batches = append(w.batches, cp)
	n := w.inserted
	if n <= 0 {
		n = len(msgs)
	}
	if n > len(msgs) {
		n = len(msgs)
	}
	inserted := make([]int, n)
	for i := range inserted {
		inserted[i] = i
	}
	return inserted, w.duplicate, nil
}

func (w *batchWriterStub) SaveMentionInbox(_ context.Context, _ *domain.Message, ids []int64) error {
	w.mentions = append(w.mentions, append([]int64(nil), ids...))
	return nil
}

func (w *batchWriterStub) BackupTopicSeq(context.Context, string, uint64) error {
	w.backups++
	return nil
}

type recordingConversationQueue struct {
	single  []ConversationUpdate
	batches []ConversationBatchUpdate
}

func (q *recordingConversationQueue) Enqueue(update ConversationUpdate) {
	q.single = append(q.single, update)
}

func (q *recordingConversationQueue) EnqueueBatch(update ConversationBatchUpdate) {
	q.batches = append(q.batches, update)
}

func TestHandleIncomingGroupBatchEnqueuesOneConversationBatch(t *testing.T) {
	writer := &batchWriterStub{inserted: 2}
	queue := &recordingConversationQueue{}
	svc := &MessageService{
		Writer: writer, IDs: &countingIDStub{}, Seqs: &countingSeqStub{},
		GroupMembers: memberReaderStub{members: []int64{1, 2}}, ConversationQueue: queue,
	}
	results, err := svc.HandleIncomingGroupBatch(context.Background(), []domain.Message{
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, ClientMsgID: "a"},
		{Topic: "grp_7", SenderID: 2, Type: domain.MessageTypeText, ClientMsgID: "b"},
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, ClientMsgID: "c"},
	})
	if err != nil {
		t.Fatalf("batch handle: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("results=%d want 3", len(results))
	}
	if len(queue.single) != 0 {
		t.Fatalf("single enqueues=%d want 0 for a group batch", len(queue.single))
	}
	if len(queue.batches) != 1 {
		t.Fatalf("batch enqueues=%d want 1", len(queue.batches))
	}
	got := queue.batches[0]
	if !got.IsGroup || len(got.Messages) != 3 || len(got.Inserted) != 3 {
		t.Fatalf("batch=%+v want 3 group messages", got)
	}
	if !got.Inserted[0] || !got.Inserted[1] || got.Inserted[2] {
		t.Fatalf("inserted flags=%v want [true true false]", got.Inserted)
	}
	if len(got.GroupMembers) != 2 || got.GroupMembers[0] != 1 || got.GroupMembers[1] != 2 {
		t.Fatalf("group members=%v want [1 2]", got.GroupMembers)
	}
	if got.Messages[2].TopicSeq != 3 {
		t.Fatalf("latest seq=%d want 3", got.Messages[2].TopicSeq)
	}
}

func TestHandleIncomingUsesSingleConversationEnqueue(t *testing.T) {
	queue := &recordingConversationQueue{}
	svc := &MessageService{
		Writer: &mentionWriterStub{}, IDs: fixedIDStub{}, Seqs: fixedSeqStub{},
		GroupMembers: memberReaderStub{members: []int64{1, 2}}, ConversationQueue: queue,
	}
	if _, err := svc.HandleIncoming(context.Background(), domain.Message{
		Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, Content: []byte("a"), ClientMsgID: "a",
	}); err != nil {
		t.Fatalf("handle incoming: %v", err)
	}
	if len(queue.single) != 1 {
		t.Fatalf("single enqueues=%d want 1", len(queue.single))
	}
	if len(queue.batches) != 0 {
		t.Fatalf("batch enqueues=%d want 0", len(queue.batches))
	}
}

func TestHandleIncomingGroupBatchUsesOneInsertMany(t *testing.T) {
	writer := &batchWriterStub{}
	svc := &MessageService{
		Writer:       writer,
		IDs:          &countingIDStub{},
		Seqs:         &countingSeqStub{},
		GroupMembers: memberReaderStub{members: []int64{1, 2}},
	}
	msgs := []domain.Message{
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, Content: []byte("a"), ClientMsgID: "c1", MentionedUserIDs: []int64{2, 3}},
		{Topic: "grp_7", SenderID: 2, Type: domain.MessageTypeText, Content: []byte("b"), ClientMsgID: "c2"},
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, Content: []byte("c"), ClientMsgID: "c3"},
	}
	results, err := svc.HandleIncomingGroupBatch(context.Background(), msgs)
	if err != nil {
		t.Fatalf("batch handle: %v", err)
	}
	if len(writer.batches) != 1 || len(writer.batches[0]) != 3 {
		t.Fatalf("SaveGroupBatch calls = %d, want one call with 3 messages", len(writer.batches))
	}
	if len(results) != 3 {
		t.Fatalf("results = %d, want 3", len(results))
	}
	for i, result := range results {
		if !result.IsGroup || result.Message.TopicSeq != uint64(i+1) || result.Message.ID != int64(i+1) {
			t.Fatalf("result[%d] = %+v, want group with seq/id %d", i, result, i+1)
		}
	}
	if len(writer.mentions) != 1 || len(writer.mentions[0]) != 1 || writer.mentions[0][0] != 2 {
		t.Fatalf("mention inbox = %v, want one filtered mention [2]", writer.mentions)
	}
	if results[0].Message.MentionedUserIDs[0] != 2 {
		t.Fatalf("result mentions = %v, want [2]", results[0].Message.MentionedUserIDs)
	}
}

func TestHandleIncomingGroupBatchKeepsInsertedSubsetOfMixedBatch(t *testing.T) {
	writer := &batchWriterStub{inserted: 1}
	svc := &MessageService{
		Writer: writer, IDs: &countingIDStub{}, Seqs: &countingSeqStub{},
		GroupMembers: memberReaderStub{members: []int64{1}},
	}
	results, err := svc.HandleIncomingGroupBatch(context.Background(), []domain.Message{
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, ClientMsgID: "a"},
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, ClientMsgID: "b"},
	})
	if err != nil {
		t.Fatalf("mixed batch should keep the inserted subset: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	if results[0].Duplicate {
		t.Fatal("first message was inserted and must be pushed")
	}
	if !results[1].Duplicate {
		t.Fatal("second message was a duplicate and must not be pushed")
	}
}

func TestHandleIncomingGroupBatchFansOutInsertedSubsetOnPartialFailure(t *testing.T) {
	writer := &batchWriterStub{
		partialInserted: []int{0},
		batchErr:        errors.New("insert row 1 failed"),
	}
	queue := &recordingConversationQueue{}
	svc := &MessageService{
		Writer: writer, IDs: &countingIDStub{}, Seqs: &countingSeqStub{},
		GroupMembers: memberReaderStub{members: []int64{1, 2}}, ConversationQueue: queue,
	}
	results, err := svc.HandleIncomingGroupBatch(context.Background(), []domain.Message{
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, ClientMsgID: "a", MentionedUserIDs: []int64{2}},
		{Topic: "grp_7", SenderID: 2, Type: domain.MessageTypeText, ClientMsgID: "b"},
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, ClientMsgID: "c"},
	})
	if err == nil {
		t.Fatal("partial batch failure must still be reported for retry")
	}
	if len(results) != 1 {
		t.Fatalf("results=%d want only the inserted row", len(results))
	}
	if results[0].Duplicate || results[0].ReceiptOnly || results[0].Message.ClientMsgID != "a" {
		t.Fatalf("inserted result = %+v, want live fan-out for client id a", results[0])
	}
	if len(queue.batches) != 1 {
		t.Fatalf("conversation batches=%d want 1", len(queue.batches))
	}
	batch := queue.batches[0]
	if len(batch.Messages) != 1 || len(batch.Inserted) != 1 || !batch.Inserted[0] {
		t.Fatalf("conversation batch=%+v want only the inserted message", batch)
	}
	if len(writer.mentions) != 1 || len(writer.mentions[0]) != 1 || writer.mentions[0][0] != 2 {
		t.Fatalf("mention inbox=%v want only filtered inserted mention [2]", writer.mentions)
	}
}

func TestHandleIncomingGroupBatchRejectsMixedTopics(t *testing.T) {
	svc := &MessageService{Writer: &batchWriterStub{}, IDs: &countingIDStub{}, Seqs: &countingSeqStub{}}
	_, err := svc.HandleIncomingGroupBatch(context.Background(), []domain.Message{
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText},
		{Topic: "grp_8", SenderID: 1, Type: domain.MessageTypeText},
	})
	if err == nil {
		t.Fatal("mixed-topic batch should be rejected")
	}
}

func TestMessageServiceRejectsTooManyMentions(t *testing.T) {
	svc := &MessageService{Authorizer: testAuthorizer{}}
	_, err := svc.Send(context.Background(), SendRequest{
		ActorID: 1, Topic: "p2p_1_2", ClientMsgID: "too-many-mentions",
		Type: domain.MessageTypeText, Content: []byte("x"),
		MentionedIDs: make([]int64, maxMentionedUsers+1),
	})
	if !errors.Is(err, ErrTooManyMentions) {
		t.Fatalf("Send error = %v, want ErrTooManyMentions", err)
	}
}

type canonicalP2PWriter struct {
	MessageWriter
	canonicalID  int64
	canonicalSeq uint64
	duplicate    bool
	err          error
}

func (w *canonicalP2PWriter) SaveP2P(_ context.Context, msg *domain.Message, _ *domain.OutboxEvent) ([]int64, bool, error) {
	if w.err != nil {
		return nil, false, w.err
	}
	msg.ID = w.canonicalID
	msg.TopicSeq = w.canonicalSeq
	return []int64{msg.SenderID, 2}, w.duplicate, nil
}

func TestHandleIncomingDuplicateUsesCanonicalMessageAndReceiptOnly(t *testing.T) {
	writer := &canonicalP2PWriter{canonicalID: 501, canonicalSeq: 42, duplicate: true}
	svc := &MessageService{Writer: writer, IDs: fixedIDStub{}, Seqs: fixedSeqStub{}}
	result, err := svc.HandleIncoming(context.Background(), domain.Message{
		Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("hello"), ClientMsgID: "dup-1",
	})
	if err != nil {
		t.Fatalf("handle duplicate: %v", err)
	}
	if !result.Duplicate || !result.ReceiptOnly {
		t.Fatalf("result = %+v, want duplicate receipt-only", result)
	}
	if result.Message.ID != 501 || result.Message.TopicSeq != 42 {
		t.Fatalf("canonical message = %+v, want id/seq 501/42", result.Message)
	}
}

type conflictWriter struct{ MessageWriter }

func (w *conflictWriter) SaveP2P(context.Context, *domain.Message, *domain.OutboxEvent) ([]int64, bool, error) {
	return nil, false, fmt.Errorf("save p2p: %w", domain.ErrIdempotencyConflict)
}

func TestHandleIncomingWrapsIdempotencyConflict(t *testing.T) {
	m := metrics.NewMetrics()
	svc := &MessageService{Writer: &conflictWriter{}, IDs: fixedIDStub{}, Seqs: fixedSeqStub{}, Metrics: m}
	_, err := svc.HandleIncoming(context.Background(), domain.Message{
		Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText, Content: []byte("x"), ClientMsgID: "c",
	})
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("error = %v, want ErrIdempotencyConflict", err)
	}
	if got := testutil.ToFloat64(m.IdempotencyConflict); got != 1 {
		t.Fatalf("idempotency conflict counter = %v, want 1", got)
	}
}

type batchConflictWriter struct{ MessageWriter }

func (w *batchConflictWriter) SaveGroupBatch(context.Context, []*domain.Message) ([]int, bool, error) {
	return nil, false, fmt.Errorf("save group batch: %w", domain.ErrIdempotencyConflict)
}

func TestHandleIncomingGroupBatchDoesNotCountFallbackConflict(t *testing.T) {
	m := metrics.NewMetrics()
	svc := &MessageService{
		Writer: &batchConflictWriter{}, IDs: &countingIDStub{}, Seqs: &countingSeqStub{}, Metrics: m,
	}
	_, err := svc.HandleIncomingGroupBatch(context.Background(), []domain.Message{
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, ClientMsgID: "a"},
	})
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("batch error = %v, want ErrIdempotencyConflict", err)
	}
	// The consumer retries through the per-message path, which owns the
	// counter, so the batch attempt must not count the same conflict.
	if got := testutil.ToFloat64(m.IdempotencyConflict); got != 0 {
		t.Fatalf("idempotency conflict counter = %v after batch failure, want 0", got)
	}
}

type canonicalBatchWriter struct {
	MessageWriter
	inserted []int
}

func (w *canonicalBatchWriter) SaveGroupBatch(_ context.Context, msgs []*domain.Message) ([]int, bool, error) {
	if len(msgs) > 1 {
		msgs[1].ID = 900
		msgs[1].TopicSeq = 5
	}
	return w.inserted, false, nil
}

func (w *canonicalBatchWriter) BackupTopicSeq(context.Context, string, uint64) error { return nil }

func TestHandleIncomingGroupBatchDuplicateIsReceiptOnlyAndCanonical(t *testing.T) {
	writer := &canonicalBatchWriter{inserted: []int{0}}
	svc := &MessageService{
		Writer: writer, IDs: &countingIDStub{}, Seqs: &countingSeqStub{},
		GroupMembers: memberReaderStub{members: []int64{1, 2}},
	}
	results, err := svc.HandleIncomingGroupBatch(context.Background(), []domain.Message{
		{Topic: "grp_7", SenderID: 1, Type: domain.MessageTypeText, ClientMsgID: "a"},
		{Topic: "grp_7", SenderID: 2, Type: domain.MessageTypeText, ClientMsgID: "b"},
	})
	if err != nil {
		t.Fatalf("batch: %v", err)
	}
	if results[0].Duplicate || results[0].ReceiptOnly {
		t.Fatalf("new result = %+v, want push", results[0])
	}
	if !results[1].Duplicate || !results[1].ReceiptOnly {
		t.Fatalf("duplicate result = %+v, want receipt-only", results[1])
	}
	if results[1].Message.ID != 900 || results[1].Message.TopicSeq != 5 {
		t.Fatalf("duplicate message = %+v, want canonical 900/5", results[1].Message)
	}
}

type recordingReadStatusReader struct {
	MessageReader
	topic string
}

func (r *recordingReadStatusReader) UpdateReadStatus(_ context.Context, _ int64, topic string, _ uint64) error {
	r.topic = topic
	return nil
}

func (r *recordingReadStatusReader) CountUnreadMessages(context.Context, int64, string, uint64, uint64) (int32, error) {
	return 0, nil
}

type recordingConversationRepo struct {
	ConversationRepository
	topic string
}

func (r *recordingConversationRepo) MarkRead(_ context.Context, _ int64, topic string, _ uint64) error {
	r.topic = topic
	return nil
}

func (r *recordingConversationRepo) ReadCursor(context.Context, int64, string) (uint64, error) {
	return 0, nil
}

func (r *recordingConversationRepo) AdvanceRead(_ context.Context, _ int64, topic string, _, _ uint64, _ int32) (bool, error) {
	r.topic = topic
	return true, nil
}

func TestQueryServiceMarkReadNormalizesAndUpdatesConversation(t *testing.T) {
	reader := &recordingReadStatusReader{}
	conversations := &recordingConversationRepo{}
	svc := &QueryService{Reader: reader, Conversations: conversations}
	if err := svc.MarkRead(context.Background(), 2, "p2p_2_1", 7); err != nil {
		t.Fatalf("mark read: %v", err)
	}
	if reader.topic != "p2p_1_2" {
		t.Fatalf("reader topic = %q, want normalized p2p_1_2", reader.topic)
	}
	if conversations.topic != "p2p_1_2" {
		t.Fatalf("conversation topic = %q, want normalized p2p_1_2", conversations.topic)
	}
}
