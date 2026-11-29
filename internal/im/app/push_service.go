package app

import (
	"context"
	"sync"
	"time"

	"nonoka-im/internal/im/domain"
	"nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
)

// PushService owns online delivery, receipts, bot filtering and retry
// scheduling. It is deliberately independent of the gateway transport.
type PushService struct {
	Pusher       Pusher
	RetryQueue   RetryQueue
	GroupMembers GroupMemberReader
	Bots         BotDirectory
	Metrics      *metrics.Metrics
	Log          *log.Helper

	receiptBatchSize    int
	receiptBatchTimeout time.Duration
	batcher             *receiptBatcher

	groupBuckets int
	groupQueue   int
	bucketChs    []chan groupDelivery
	bucketStopCh chan struct{}
	bucketOnce   sync.Once
	bucketWg     sync.WaitGroup
}

type groupDelivery struct {
	msg        *domain.PushMessage
	recipients []int64
}

func (s *PushService) log() *log.Helper {
	if s.Log != nil {
		return s.Log
	}
	return log.NewHelper(log.DefaultLogger)
}

// ConfigureReceipts sets the receipt batch size and flush interval. Must be
// called before Start.
func (s *PushService) ConfigureReceipts(batchSize int, timeout time.Duration) {
	if batchSize > 0 {
		s.receiptBatchSize = batchSize
	}
	if timeout > 0 {
		s.receiptBatchTimeout = timeout
	}
}

// ConfigureGroupFanout sets the number of recipient buckets used to parallelize
// one group message's fan-out. A topic's messages are enqueued to the buckets in
// order, and a user always maps to one bucket, so per-user delivery order is
// preserved. Must be called before Start.
//
// Bucketing does not divide the message rate: every bucket contains some of a
// message's recipients, so N buckets means N gRPC calls per message on the same
// hot topic. The gateway's BatchPushToUsers already parallelizes inside one
// call. Keep this at 1 unless a measured large-group fan-out says otherwise.
func (s *PushService) ConfigureGroupFanout(buckets, queue int) {
	if buckets > 0 {
		s.groupBuckets = buckets
	}
	if queue > 0 {
		s.groupQueue = queue
	}
}

func (s *PushService) Start(ctx context.Context) {
	if s.Pusher == nil {
		return
	}
	if s.batcher == nil {
		size, timeout := s.receiptBatchSize, s.receiptBatchTimeout
		if size <= 0 {
			size = 32
		}
		if timeout <= 0 {
			timeout = 10 * time.Millisecond
		}
		s.batcher = newReceiptBatcher(s, size, timeout, s.log().Logger())
		s.batcher.Start(ctx)
	}
	s.startGroupBuckets(ctx)
}

func (s *PushService) Stop() {
	if s.bucketStopCh != nil {
		s.bucketOnce.Do(func() { close(s.bucketStopCh) })
		s.bucketWg.Wait()
	}
	if s.batcher != nil {
		s.batcher.Stop()
		s.batcher = nil
	}
}

func (s *PushService) startGroupBuckets(ctx context.Context) {
	if s.groupBuckets <= 0 {
		s.groupBuckets = 16
	}
	if s.groupQueue <= 0 {
		s.groupQueue = 256
	}
	if len(s.bucketChs) == s.groupBuckets {
		return
	}
	s.bucketStopCh = make(chan struct{})
	s.bucketChs = make([]chan groupDelivery, s.groupBuckets)
	for i := range s.bucketChs {
		ch := make(chan groupDelivery, s.groupQueue)
		s.bucketChs[i] = ch
		s.bucketWg.Add(1)
		go func() {
			defer s.bucketWg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case <-s.bucketStopCh:
					return
				case task := <-ch:
					s.runBucketTask(task)
				}
			}
		}()
	}
}

// Deliver pushes one persisted message to recipients and sends the sender a
// persistence receipt.
func (s *PushService) Deliver(ctx context.Context, result HandleResult) {
	start := time.Now()
	defer func() {
		if s.Metrics != nil {
			s.Metrics.ObserveGrpcPushLatency(time.Since(start).Seconds())
		}
	}()
	msg := result.Message
	if result.IsGroup {
		s.deliverGroup(ctx, &msg)
	} else {
		s.deliverP2POrSystem(ctx, &msg, result.RecipientIDs)
	}
}

func (s *PushService) deliverP2POrSystem(ctx context.Context, msg *domain.Message, recipientIDs []int64) {
	push := buildPushMessage(msg)
	if len(recipientIDs) > 0 && s.Pusher != nil {
		// Include the sender: the sender may have another device connected.
		// The originating client deduplicates its local echo by client_msg_id.
		recipients := uniqueUserIDs(recipientIDs)
		recipients = s.humanRecipients(ctx, recipients)
		if len(recipients) > 0 {
			if _, failed, err := s.Pusher.BatchPushToUsers(ctx, recipients, push); err != nil {
				s.log().Warnf("push to online users failed: %v", err)
				s.handleFailedPushes(ctx, recipients, push)
			} else {
				s.handleFailedPushes(ctx, failed, push)
			}
		}
	}
	s.pushSendReceipt(msg)
}

func (s *PushService) deliverGroup(ctx context.Context, msg *domain.Message) {
	push := buildPushMessage(msg)
	// Mentioned users and ordinary group members receive the same message; the
	// mention metadata is carried on the payload. Union them once instead of
	// making two RPCs per message.
	recipients := append([]int64(nil), msg.MentionedUserIDs...)
	if s.GroupMembers != nil {
		groupID, err := domain.ExtractGroupID(msg.Topic)
		if err != nil {
			s.log().Warnf("extract group id failed: %v", err)
		} else if memberIDs, err := s.GroupMembers.GetGroupMembers(ctx, groupID); err != nil {
			s.log().Warnf("get group members failed: %v", err)
		} else {
			recipients = append(recipients, memberIDs...)
		}
	}
	recipients = uniqueUserIDs(recipients)
	recipients = s.humanRecipients(ctx, recipients)
	if len(recipients) > 0 && s.Pusher != nil {
		s.enqueueGroup(ctx, push, recipients)
	}
	s.pushSendReceipt(msg)
}

// enqueueGroup splits one group fan-out across recipient buckets. The per-topic
// push shard calls this in sequence, so a given user's messages enter the same
// bucket in topic_seq order. A full bucket drops the push (the message is
// durable and pull/gap-sync recovers it) rather than blocking every other topic
// on the shard.
func (s *PushService) runBucketTask(task groupDelivery) {
	defer func() {
		if r := recover(); r != nil {
			s.log().Errorf("group fan-out panic recovered: topic=%s users=%d err=%v", task.msg.Topic, len(task.recipients), r)
		}
	}()
	pushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s.pushRecipients(pushCtx, task.msg, task.recipients)
}

func (s *PushService) enqueueGroup(ctx context.Context, msg *domain.PushMessage, recipients []int64) {
	if s.groupBuckets <= 1 || len(s.bucketChs) != s.groupBuckets {
		s.pushRecipients(ctx, msg, recipients)
		return
	}
	bucketed := make([][]int64, s.groupBuckets)
	for _, uid := range recipients {
		idx := int(uint64(uid) % uint64(s.groupBuckets))
		bucketed[idx] = append(bucketed[idx], uid)
	}
	for i, ids := range bucketed {
		if len(ids) == 0 {
			continue
		}
		task := groupDelivery{msg: msg, recipients: ids}
		select {
		case s.bucketChs[i] <- task:
			continue
		default:
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case s.bucketChs[i] <- task:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			if s.Metrics != nil {
				s.Metrics.IncPushDropped()
			}
			s.log().Warnf("group fan-out bucket full; dropping push: topic=%s bucket=%d users=%d", msg.Topic, i, len(ids))
		}
	}
}

// pushRecipients delivers one message to a subset of recipients.
func (s *PushService) pushRecipients(ctx context.Context, msg *domain.PushMessage, recipients []int64) {
	if len(recipients) == 0 || s.Pusher == nil {
		return
	}
	if _, failed, err := s.Pusher.BatchPushToUsers(ctx, recipients, msg); err != nil {
		s.log().Warnf("push group message to online users failed: %v", err)
		s.handleFailedPushes(ctx, recipients, msg)
	} else {
		s.handleFailedPushes(ctx, failed, msg)
	}
}

func (s *PushService) pushSendReceipt(msg *domain.Message) {
	receipt := &domain.SendReceipt{
		ClientMsgID: msg.ClientMsgID, MsgID: msg.ID, Topic: msg.Topic,
		TopicSeq: msg.TopicSeq, Timestamp: time.Now().Unix(),
	}
	if s.batcher != nil {
		s.batcher.Add(msg.SenderID, receipt)
		return
	}
	if s.Pusher == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := s.Pusher.PushReceiptToUser(ctx, msg.SenderID, receipt); err != nil {
		s.log().Warnf("push send receipt to sender %d failed: %v", msg.SenderID, err)
	}
}

func buildPushMessage(msg *domain.Message) *domain.PushMessage {
	return &domain.PushMessage{
		MsgID: msg.ID, Topic: msg.Topic, SenderID: msg.SenderID, MsgType: int32(msg.Type),
		Content: msg.Content, Timestamp: msg.Timestamp, TopicSeq: msg.TopicSeq,
		ClientMsgID: msg.ClientMsgID, MentionedUserIDs: msg.MentionedUserIDs, Recalled: msg.Recalled,
	}
}

func uniqueUserIDs(ids []int64) []int64 {
	out := make([]int64, 0, len(ids))
	seen := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func (s *PushService) humanRecipients(ctx context.Context, ids []int64) []int64 {
	if s.Bots == nil || !s.Bots.Ready() || len(ids) == 0 {
		return ids
	}
	// Group fan-out is the hot path: use the batched filter when the bot
	// directory provides one, instead of one query per recipient.
	if filter, ok := s.Bots.(interface {
		FilterHumans(context.Context, []int64) ([]int64, error)
	}); ok {
		if humans, err := filter.FilterHumans(ctx, ids); err == nil {
			return humans
		}
	}
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		bot, err := s.Bots.IsBot(ctx, id)
		if err != nil || !bot {
			out = append(out, id)
		}
	}
	return out
}

func (s *PushService) handleFailedPushes(ctx context.Context, failed []int64, msg *domain.PushMessage) {
	if len(failed) == 0 || s.RetryQueue == nil {
		return
	}
	if err := s.RetryQueue.ScheduleRetries(ctx, failed, msg); err != nil {
		s.log().Warnf("schedule push retries failed: users=%d err=%v", len(failed), err)
	}
}

// receiptBatcher aggregates per-user send receipts to reduce gateway RPCs.
type receiptBatcher struct {
	push         *PushService
	batchSize    int
	batchTimeout time.Duration
	log          *log.Helper

	mu           sync.Mutex
	pending      map[int64][]*domain.SendReceipt
	pendingCount int
	stopCh       chan struct{}
	stopOnce     sync.Once
	wg           sync.WaitGroup
}

func newReceiptBatcher(push *PushService, batchSize int, batchTimeout time.Duration, logger log.Logger) *receiptBatcher {
	return &receiptBatcher{
		push: push, batchSize: batchSize, batchTimeout: batchTimeout,
		pending: make(map[int64][]*domain.SendReceipt),
		stopCh:  make(chan struct{}),
		log:     log.NewHelper(logger),
	}
}

func (b *receiptBatcher) Start(ctx context.Context) {
	b.wg.Add(1)
	go b.loop(ctx)
}

func (b *receiptBatcher) Stop() {
	b.stopOnce.Do(func() { close(b.stopCh) })
	b.wg.Wait()
	b.flush()
}

func (b *receiptBatcher) loop(ctx context.Context) {
	defer b.wg.Done()
	ticker := time.NewTicker(b.batchTimeout)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.stopCh:
			return
		case <-ticker.C:
			b.flush()
		}
	}
}

func (b *receiptBatcher) Add(userID int64, receipt *domain.SendReceipt) {
	if receipt == nil {
		return
	}
	b.mu.Lock()
	b.pending[userID] = append(b.pending[userID], receipt)
	b.pendingCount++
	count := b.pendingCount
	b.mu.Unlock()
	if count >= b.batchSize {
		b.flush()
	}
}

func (b *receiptBatcher) flush() {
	b.mu.Lock()
	if len(b.pending) == 0 {
		b.mu.Unlock()
		return
	}
	pending := b.pending
	b.pending = make(map[int64][]*domain.SendReceipt)
	b.pendingCount = 0
	b.mu.Unlock()

	items := make([]domain.ReceiptBatchItem, 0, len(pending))
	for uid, receipts := range pending {
		for _, receipt := range receipts {
			items = append(items, domain.ReceiptBatchItem{UserID: uid, Receipt: *receipt})
		}
	}
	if len(items) == 0 || b.push.Pusher == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, failed, err := b.push.Pusher.BatchPushReceiptsToUsers(ctx, items); err != nil {
		b.log.Warnf("batch push receipts failed: count=%d err=%v", len(items), err)
	} else if len(failed) > 0 {
		for _, item := range failed {
			receipt := item.Receipt
			if _, err := b.push.Pusher.PushReceiptToUser(ctx, item.UserID, &receipt); err != nil {
				b.log.Warnf("fallback push receipt to user %d failed: %v", item.UserID, err)
			}
		}
	}
}
