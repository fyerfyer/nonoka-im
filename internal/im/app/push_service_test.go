package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type recordingPusher struct {
	mu    sync.Mutex
	users []int64
}

func (p *recordingPusher) BatchPushToUsers(_ context.Context, userIDs []int64, _ *domain.PushMessage) (int32, []int64, error) {
	p.mu.Lock()
	p.users = append(p.users, userIDs...)
	p.mu.Unlock()
	return int32(len(userIDs)), nil, nil
}
func (p *recordingPusher) PushReceiptToUser(context.Context, int64, *domain.SendReceipt) (int32, error) {
	return 1, nil
}
func (p *recordingPusher) BatchPushReceiptsToUsers(context.Context, []domain.ReceiptBatchItem) (int32, []domain.ReceiptFailure, error) {
	return 0, nil, nil
}
func (p *recordingPusher) Close() error { return nil }

func TestPushServiceIncludesSenderForMultiDevice(t *testing.T) {
	pusher := &recordingPusher{}
	svc := &PushService{Pusher: pusher}
	svc.deliverP2POrSystem(context.Background(), &domain.Message{
		ID: 1, Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("hi"), TopicSeq: 1, ClientMsgID: "c1",
	}, []int64{2, 1})
	if len(pusher.users) != 2 || pusher.users[0] != 2 || pusher.users[1] != 1 {
		t.Fatalf("sender device was not included: %v", pusher.users)
	}
}

type staticGroupMembers struct{ ids []int64 }

func (s staticGroupMembers) GetGroupMembers(context.Context, string) ([]int64, error) {
	return append([]int64(nil), s.ids...), nil
}

func TestPushServiceGroupFanoutBucketsDeduplicatesRecipients(t *testing.T) {
	pusher := &recordingPusher{}
	members := make([]int64, 0, 100)
	for id := int64(1); id <= 100; id++ {
		members = append(members, id)
	}
	svc := &PushService{Pusher: pusher, GroupMembers: staticGroupMembers{ids: members}}
	svc.ConfigureGroupFanout(4, 32)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.Start(ctx)
	defer svc.Stop()

	msg := &domain.Message{
		ID: 1, Topic: "grp_abc", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("hello"), TopicSeq: 5, ClientMsgID: "c1",
		MentionedUserIDs: []int64{2, 3},
	}
	svc.deliverGroupLegacy(ctx, msg)
	deadline := time.Now().Add(5 * time.Second)
	for {
		pusher.mu.Lock()
		n := len(pusher.users)
		pusher.mu.Unlock()
		if n >= len(members) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fan-out delivered %d users, want %d", n, len(members))
		}
		time.Sleep(10 * time.Millisecond)
	}
	pusher.mu.Lock()
	defer pusher.mu.Unlock()
	seen := make(map[int64]int, len(pusher.users))
	for _, id := range pusher.users {
		seen[id]++
	}
	for _, id := range members {
		if seen[id] != 1 {
			t.Fatalf("user %d delivered %d times, want once", id, seen[id])
		}
	}
}

type seqRecordingPusher struct {
	mu      sync.Mutex
	perUser map[int64][]uint64
}

func (p *seqRecordingPusher) BatchPushToUsers(_ context.Context, userIDs []int64, msg *domain.PushMessage) (int32, []int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.perUser == nil {
		p.perUser = make(map[int64][]uint64)
	}
	for _, id := range userIDs {
		p.perUser[id] = append(p.perUser[id], msg.TopicSeq)
	}
	return int32(len(userIDs)), nil, nil
}
func (p *seqRecordingPusher) PushReceiptToUser(context.Context, int64, *domain.SendReceipt) (int32, error) {
	return 1, nil
}
func (p *seqRecordingPusher) BatchPushReceiptsToUsers(context.Context, []domain.ReceiptBatchItem) (int32, []domain.ReceiptFailure, error) {
	return 0, nil, nil
}
func (p *seqRecordingPusher) Close() error { return nil }

type failedRecipientPusher struct {
	failed []int64
	err    error
}

func (p *failedRecipientPusher) BatchPushToUsers(_ context.Context, userIDs []int64, _ *domain.PushMessage) (int32, []int64, error) {
	if p.err != nil {
		return 0, nil, p.err
	}
	return int32(len(userIDs) - len(p.failed)), p.failed, nil
}
func (p *failedRecipientPusher) PushReceiptToUser(context.Context, int64, *domain.SendReceipt) (int32, error) {
	return 1, nil
}
func (p *failedRecipientPusher) BatchPushReceiptsToUsers(context.Context, []domain.ReceiptBatchItem) (int32, []domain.ReceiptFailure, error) {
	return 0, nil, nil
}
func (p *failedRecipientPusher) Close() error { return nil }

type recordingRetryQueue struct {
	users []int64
	calls int
}

func (q *recordingRetryQueue) ScheduleRetry(_ context.Context, userID int64, _ *domain.PushMessage) error {
	q.users = append(q.users, userID)
	q.calls++
	return nil
}

func (q *recordingRetryQueue) ScheduleRetries(_ context.Context, userIDs []int64, _ *domain.PushMessage) error {
	q.users = append(q.users, userIDs...)
	q.calls++
	return nil
}

func TestPushServiceCountsP2PFailureAndScheduledRetry(t *testing.T) {
	m := metrics.NewMetrics()
	retries := &recordingRetryQueue{}
	svc := &PushService{
		Pusher:     &failedRecipientPusher{failed: []int64{2}},
		RetryQueue: retries,
		Metrics:    m,
	}
	svc.deliverP2POrSystem(context.Background(), &domain.Message{
		ID: 1, Topic: "p2p_1_2", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("hi"), TopicSeq: 1, ClientMsgID: "c1",
	}, []int64{2})

	if got := testutil.ToFloat64(m.PushFailedTotal); got != 1 {
		t.Fatalf("push failed counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.PushRetryTotal); got != 1 {
		t.Fatalf("push retry counter = %v, want 1", got)
	}
	if retries.calls != 1 || len(retries.users) != 1 || retries.users[0] != 2 {
		t.Fatalf("scheduled retries = %+v, want one retry for user 2", retries)
	}
}

func TestPushServiceCountsDuplicateReceiptRepair(t *testing.T) {
	m := metrics.NewMetrics()
	svc := &PushService{Pusher: &recordingPusher{}, Metrics: m}
	msg := domain.Message{
		ID: 7, Topic: "p2p_1_2", SenderID: 1, TopicSeq: 3, ClientMsgID: "dup-1",
	}
	svc.DeliverSendReceipt(context.Background(), HandleResult{Message: msg, ReceiptOnly: true, Duplicate: true})
	if got := testutil.ToFloat64(m.DuplicateReceiptRepair); got != 1 {
		t.Fatalf("duplicate receipt repair counter = %v, want 1", got)
	}

	// A non-duplicate receipt push must not be counted as a repair.
	svc.DeliverSendReceipt(context.Background(), HandleResult{Message: msg})
	if got := testutil.ToFloat64(m.DuplicateReceiptRepair); got != 1 {
		t.Fatalf("duplicate receipt repair counter = %v after normal receipt, want 1", got)
	}
}

func TestPushServiceGroupFanoutPreservesPerUserOrder(t *testing.T) {
	pusher := &seqRecordingPusher{}
	members := []int64{1, 2, 3, 4, 5, 6, 7, 8}
	svc := &PushService{Pusher: pusher, GroupMembers: staticGroupMembers{ids: members}}
	svc.ConfigureGroupFanout(4, 16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.Start(ctx)
	defer svc.Stop()

	for seq := uint64(1); seq <= 2; seq++ {
		svc.deliverGroupLegacy(ctx, &domain.Message{
			ID: int64(seq), Topic: "grp_order", SenderID: 1, Type: domain.MessageTypeText,
			Content: []byte("x"), TopicSeq: seq, ClientMsgID: "c",
		})
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		pusher.mu.Lock()
		ready := true
		for _, id := range members {
			if len(pusher.perUser[id]) < 2 {
				ready = false
				break
			}
		}
		pusher.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for ordered fan-out")
		}
		time.Sleep(10 * time.Millisecond)
	}
	pusher.mu.Lock()
	defer pusher.mu.Unlock()
	for _, id := range members {
		got := pusher.perUser[id]
		if len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Fatalf("user %d seq order=%v want [1 2]", id, got)
		}
	}
}
