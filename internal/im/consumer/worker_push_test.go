package consumer

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/app"
	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/go-kratos/kratos/v2/log"
)

type recordingBatchPusher struct {
	mu       sync.Mutex
	calls    [][]*domain.PushMessage
	receipts []domain.SendReceipt
}

func (p *recordingBatchPusher) BatchPushToUsers(context.Context, []int64, *domain.PushMessage) (int32, []int64, error) {
	return 1, nil, nil
}

func (p *recordingBatchPusher) BatchPushMessages(_ context.Context, _ string, msgs []*domain.PushMessage, userIDs []int64) (int32, []int64, error) {
	p.mu.Lock()
	p.calls = append(p.calls, msgs)
	p.mu.Unlock()
	return int32(len(msgs) * len(userIDs)), nil, nil
}

func (p *recordingBatchPusher) PushReceiptToUser(_ context.Context, _ int64, receipt *domain.SendReceipt) (int32, error) {
	p.mu.Lock()
	p.receipts = append(p.receipts, *receipt)
	p.mu.Unlock()
	return 1, nil
}

func (p *recordingBatchPusher) BatchPushReceiptsToUsers(context.Context, []domain.ReceiptBatchItem) (int32, []domain.ReceiptFailure, error) {
	return 0, nil, nil
}

func (p *recordingBatchPusher) Close() error { return nil }

func pushBatchResults(topic string, seqs ...uint64) []app.HandleResult {
	results := make([]app.HandleResult, len(seqs))
	for i, seq := range seqs {
		results[i] = app.HandleResult{
			IsGroup:      true,
			RecipientIDs: []int64{1, 2},
			Message: domain.Message{
				ID: int64(seq), Topic: topic, SenderID: 1, Type: domain.MessageTypeText,
				Content: []byte("x"), TopicSeq: seq, ClientMsgID: "c",
			},
		}
	}
	return results
}

// TestPushLoopDrainsQueuedTasksPerTopic verifies the zero-wait opportunistic
// drain: a backlog of same-topic tasks becomes one BatchPushMessages call, and
// unrelated topics stay separate.
func TestPushLoopDrainsQueuedTasksPerTopic(t *testing.T) {
	pusher := &recordingBatchPusher{}
	pushSvc := &app.PushService{Pusher: pusher}
	w := NewWorker(nil, nil, pushSvc, nil, log.NewStdLogger(io.Discard))

	shard := make(chan deliveryTask, 8)
	w.pushShards = []chan deliveryTask{shard}
	// Queue all tasks before starting the loop so the drain is deterministic.
	shard <- deliveryTask{results: pushBatchResults("grp_a", 1, 2)}
	shard <- deliveryTask{results: pushBatchResults("grp_a", 3, 4)}
	shard <- deliveryTask{results: pushBatchResults("grp_b", 1, 2)}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.pushWg.Add(1)
	go w.pushLoop(ctx, shard)

	deadline := time.Now().Add(3 * time.Second)
	for {
		pusher.mu.Lock()
		calls := len(pusher.calls)
		pusher.mu.Unlock()
		if calls >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("push loop made %d batch calls, want 2", calls)
		}
		time.Sleep(10 * time.Millisecond)
	}

	pusher.mu.Lock()
	if len(pusher.calls) != 2 {
		pusher.mu.Unlock()
		t.Fatalf("batch calls = %d, want 2", len(pusher.calls))
	}
	if got := len(pusher.calls[0]); got != 4 {
		pusher.mu.Unlock()
		t.Fatalf("first batch size = %d, want 4 messages from grp_a", got)
	}
	if got := len(pusher.calls[1]); got != 2 {
		pusher.mu.Unlock()
		t.Fatalf("second batch size = %d, want 2 messages from grp_b", got)
	}
	pusher.mu.Unlock()
	cancel()
	w.pushWg.Wait()
}

// TestEnqueuePushBatchSendsCanonicalReceiptForDuplicate verifies that a
// duplicate repair is not silently dropped: it skips the fan-out but still
// reaches the sender as a receipt-only task on the topic-ordered shard.
func TestEnqueuePushBatchSendsCanonicalReceiptForDuplicate(t *testing.T) {
	pusher := &recordingBatchPusher{}
	pushSvc := &app.PushService{Pusher: pusher}
	w := NewWorker(nil, nil, pushSvc, nil, log.NewStdLogger(io.Discard))
	shard := make(chan deliveryTask, 4)
	w.pushShards = []chan deliveryTask{shard}

	w.enqueuePushBatch([]app.HandleResult{{
		IsGroup: true, Duplicate: true, ReceiptOnly: true,
		RecipientIDs: []int64{1, 2},
		Message: domain.Message{
			ID: 77, Topic: "grp_a", SenderID: 1, Type: domain.MessageTypeText,
			Content: []byte("x"), TopicSeq: 5, ClientMsgID: "dup",
		},
	}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.pushWg.Add(1)
	go w.pushLoop(ctx, shard)

	deadline := time.Now().Add(3 * time.Second)
	for {
		pusher.mu.Lock()
		n := len(pusher.receipts)
		calls := len(pusher.calls)
		pusher.mu.Unlock()
		if n > 0 {
			if calls != 0 {
				t.Fatalf("duplicate repair fanned out %d batch calls", calls)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("duplicate repair did not emit a send receipt")
		}
		time.Sleep(10 * time.Millisecond)
	}
	pusher.mu.Lock()
	receipt := pusher.receipts[0]
	pusher.mu.Unlock()
	if receipt.MsgID != 77 || receipt.TopicSeq != 5 || receipt.ClientMsgID != "dup" {
		t.Fatalf("receipt = %+v, want canonical id/seq", receipt)
	}
	cancel()
	w.pushWg.Wait()
}
