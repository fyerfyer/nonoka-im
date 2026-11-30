package app

import (
	"context"
	"sync"
	"testing"

	"nonoka-im/internal/im/domain"
)

type batchRecordingPusher struct {
	mu sync.Mutex

	batchCalls      [][]*domain.PushMessage
	batchRecipients [][]int64
	perMessageCalls []uint64
}

func (p *batchRecordingPusher) BatchPushToUsers(_ context.Context, userIDs []int64, msg *domain.PushMessage) (int32, []int64, error) {
	p.mu.Lock()
	p.perMessageCalls = append(p.perMessageCalls, msg.TopicSeq)
	p.mu.Unlock()
	return int32(len(userIDs)), nil, nil
}

func (p *batchRecordingPusher) BatchPushMessages(_ context.Context, _ string, msgs []*domain.PushMessage, userIDs []int64) (int32, []int64, error) {
	p.mu.Lock()
	p.batchCalls = append(p.batchCalls, msgs)
	p.batchRecipients = append(p.batchRecipients, append([]int64(nil), userIDs...))
	p.mu.Unlock()
	return int32(len(msgs) * len(userIDs)), nil, nil
}

func (p *batchRecordingPusher) PushReceiptToUser(context.Context, int64, *domain.SendReceipt) (int32, error) {
	return 1, nil
}

func (p *batchRecordingPusher) BatchPushReceiptsToUsers(context.Context, []domain.ReceiptBatchItem) (int32, []domain.ReceiptFailure, error) {
	return 0, nil, nil
}

func (p *batchRecordingPusher) Close() error { return nil }

func batchResults(topic string, recipients []int64, seqs ...uint64) []HandleResult {
	results := make([]HandleResult, len(seqs))
	for i, seq := range seqs {
		results[i] = HandleResult{
			IsGroup:      true,
			RecipientIDs: recipients,
			Message: domain.Message{
				ID: int64(seq), Topic: topic, SenderID: 1, Type: domain.MessageTypeText,
				Content: []byte("x"), TopicSeq: seq, ClientMsgID: "c",
			},
		}
	}
	return results
}

// TestDeliverBatch_SameRecipientsUsesOneRPC verifies the core win: consecutive
// group messages with an unchanged membership snapshot share one internal RPC
// and preserve topic_seq order.
func TestDeliverBatch_SameRecipientsUsesOneRPC(t *testing.T) {
	pusher := &batchRecordingPusher{}
	svc := &PushService{Pusher: pusher}
	recipients := []int64{1, 2, 3}
	svc.DeliverBatch(context.Background(), batchResults("grp_1", recipients, 1, 2, 3))

	pusher.mu.Lock()
	defer pusher.mu.Unlock()
	if len(pusher.batchCalls) != 1 {
		t.Fatalf("batch calls = %d, want 1", len(pusher.batchCalls))
	}
	if got := len(pusher.batchCalls[0]); got != 3 {
		t.Fatalf("batched messages = %d, want 3", got)
	}
	for i, msg := range pusher.batchCalls[0] {
		if msg.TopicSeq != uint64(i+1) {
			t.Fatalf("batch message %d seq = %d, want %d", i, msg.TopicSeq, i+1)
		}
	}
	if len(pusher.batchRecipients[0]) != 3 {
		t.Fatalf("batch recipients = %v, want 3 users", pusher.batchRecipients[0])
	}
}

// TestDeliverBatch_RecipientChangeFlushesInOrder verifies that a membership
// snapshot change cannot reorder earlier messages for a user.
func TestDeliverBatch_RecipientChangeFlushesInOrder(t *testing.T) {
	pusher := &batchRecordingPusher{}
	svc := &PushService{Pusher: pusher}
	first := []int64{1, 2}
	second := []int64{1, 2, 3}
	results := append(batchResults("grp_1", first, 1, 2), batchResults("grp_1", second, 3, 4)...)
	svc.DeliverBatch(context.Background(), results)

	pusher.mu.Lock()
	defer pusher.mu.Unlock()
	if len(pusher.batchCalls) != 2 {
		t.Fatalf("batch calls = %d, want 2", len(pusher.batchCalls))
	}
	if got := len(pusher.batchCalls[0]); got != 2 {
		t.Fatalf("first batch size = %d, want 2", got)
	}
	if got := len(pusher.batchCalls[1]); got != 2 {
		t.Fatalf("second batch size = %d, want 2", got)
	}
	if pusher.batchCalls[0][0].TopicSeq != 1 || pusher.batchCalls[1][0].TopicSeq != 3 {
		t.Fatalf("batches are not in topic order: %d then %d",
			pusher.batchCalls[0][0].TopicSeq, pusher.batchCalls[1][0].TopicSeq)
	}
}

// TestDeliverBatch_FallsBackForLegacyPusher covers rolling upgrades: a pusher
// without BatchPushMessages must still get each message, in order.
func TestDeliverBatch_FallsBackForLegacyPusher(t *testing.T) {
	pusher := &recordingPusher{}
	svc := &PushService{Pusher: pusher}
	svc.DeliverBatch(context.Background(), batchResults("grp_1", []int64{1, 2}, 1, 2, 3))

	pusher.mu.Lock()
	defer pusher.mu.Unlock()
	if len(pusher.users) != 6 {
		t.Fatalf("legacy pusher got %d user deliveries, want 6 (3 messages x 2 users)", len(pusher.users))
	}
}

// TestDeliverBatch_UnsupportedSentinelFallsBack covers a transport adapter that
// implements the optional method but signals that its backend cannot batch.
func TestDeliverBatch_UnsupportedSentinelFallsBack(t *testing.T) {
	pusher := &unsupportedBatchPusher{recordingPusher: &recordingPusher{}}
	svc := &PushService{Pusher: pusher}
	svc.DeliverBatch(context.Background(), batchResults("grp_1", []int64{1, 2}, 1, 2))

	pusher.recordingPusher.mu.Lock()
	defer pusher.recordingPusher.mu.Unlock()
	if len(pusher.recordingPusher.users) != 4 {
		t.Fatalf("fallback got %d user deliveries, want 4", len(pusher.recordingPusher.users))
	}
}

type unsupportedBatchPusher struct {
	*recordingPusher
}

func (p *unsupportedBatchPusher) BatchPushMessages(context.Context, string, []*domain.PushMessage, []int64) (int32, []int64, error) {
	return 0, nil, ErrBatchPushUnsupported
}
