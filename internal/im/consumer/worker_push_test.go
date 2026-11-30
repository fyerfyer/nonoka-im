package consumer

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"nonoka-im/internal/im/app"
	"nonoka-im/internal/im/domain"
)

type recordingBatchPusher struct {
	mu    sync.Mutex
	calls [][]*domain.PushMessage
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

func (p *recordingBatchPusher) PushReceiptToUser(context.Context, int64, *domain.SendReceipt) (int32, error) {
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
