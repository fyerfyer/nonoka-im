package app

import (
	"context"
	"sync"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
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

// TestDeliverBatch_OrderedLanesSplitRecipients verifies that lanes partition
// disjoint recipient sets, preserve message order inside every lane, and never
// duplicate a user across lanes.
func TestDeliverBatch_OrderedLanesSplitRecipients(t *testing.T) {
	pusher := &batchRecordingPusher{}
	svc := &PushService{Pusher: pusher}
	svc.ConfigureGroupFanout(4, 1)
	recipients := []int64{1, 2, 3, 4, 5, 6, 7, 8}
	svc.DeliverBatch(context.Background(), batchResults("grp_1", recipients, 1, 2, 3))

	pusher.mu.Lock()
	defer pusher.mu.Unlock()
	if len(pusher.batchCalls) != 4 {
		t.Fatalf("lane calls = %d, want 4", len(pusher.batchCalls))
	}
	seen := make(map[int64]int, len(recipients))
	for i := range pusher.batchCalls {
		if got := len(pusher.batchCalls[i]); got != 3 {
			t.Fatalf("lane %d message count = %d, want 3", i, got)
		}
		for j, msg := range pusher.batchCalls[i] {
			if msg.TopicSeq != uint64(j+1) {
				t.Fatalf("lane %d message %d seq = %d, want %d", i, j, msg.TopicSeq, j+1)
			}
		}
		for _, uid := range pusher.batchRecipients[i] {
			seen[uid]++
		}
	}
	if len(seen) != len(recipients) {
		t.Fatalf("lanes covered %d users, want %d", len(seen), len(recipients))
	}
	for uid, count := range seen {
		if count != 1 {
			t.Fatalf("user %d appeared in %d lanes, want 1", uid, count)
		}
	}
}

// TestChunkGroupResults_SplitsByBytes verifies that large content cannot build
// a notify batch above the gateway's payload ceiling.
func TestChunkGroupResults_SplitsByBytes(t *testing.T) {
	results := batchResults("grp_1", []int64{1}, 1, 2, 3, 4)
	for i := range results {
		results[i].Message.Content = make([]byte, maxBatchPushBytes/2)
	}
	chunks := chunkGroupResults(results)
	if len(chunks) < 3 {
		t.Fatalf("chunks = %d, want at least 3 for four half-limit messages", len(chunks))
	}
	total := 0
	for _, chunk := range chunks {
		total += len(chunk)
	}
	if total != len(results) {
		t.Fatalf("chunked messages = %d, want %d", total, len(results))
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
