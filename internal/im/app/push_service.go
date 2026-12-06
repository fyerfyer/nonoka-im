package app

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
)

// maxBatchPushMessagesPerRPC bounds one internal batch-push call. The gateway
// enforces the same ceiling; splitting here keeps retry/DLQ payloads bounded.
const maxBatchPushMessagesPerRPC = 64

// maxBatchPushBytes approximates the marshaled batch payload. The gateway
// rejects requests above the same ceiling, so the app must split by bytes as
// well as by message count for large messages.
const maxBatchPushBytes = 1 << 20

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

	groupLanes    int
	groupMinUsers int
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

// ConfigureGroupFanout sets the maximum number of ordered delivery lanes for
// one group message batch and the minimum recipients per lane. Recipients are
// split by user ID, so a user always maps to one lane and per-user topic_seq
// order is preserved. Must be called before Start.
func (s *PushService) ConfigureGroupFanout(maxLanes, minUsersPerLane int) {
	if maxLanes > 0 {
		s.groupLanes = maxLanes
	}
	if minUsersPerLane > 0 {
		s.groupMinUsers = minUsersPerLane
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
}

func (s *PushService) Stop() {
	if s.batcher != nil {
		s.batcher.Stop()
		s.batcher = nil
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
	if result.ReceiptOnly {
		s.DeliverSendReceipt(ctx, result)
		return
	}
	msg := result.Message
	if result.IsGroup {
		s.deliverGroupResult(ctx, result)
	} else {
		s.deliverP2POrSystem(ctx, &msg, result.RecipientIDs)
	}
}

// DeliverSendReceipt sends only the sender's canonical persistence receipt.
// It is used for duplicate repairs: the message was already fanned out once,
// but the original send receipt may have been lost, so it must not be resent
// to every recipient.
func (s *PushService) DeliverSendReceipt(_ context.Context, result HandleResult) {
	if result.ReceiptOnly && s.Metrics != nil {
		s.Metrics.IncDuplicateReceiptRepair()
	}
	s.pushSendReceipt(&result.Message)
}

// DeliverBatch pushes a same-topic ordered batch. Consecutive group messages
// with the same recipient set are sent through one BatchPushMessages RPC; a
// recipient-set change flushes the run in message order so per-user order is
// never reordered. P2P/system results stay on the per-message path because
// their recipients differ per message.
func (s *PushService) DeliverBatch(ctx context.Context, results []HandleResult) {
	if len(results) == 0 {
		return
	}
	start := time.Now()
	defer func() {
		if s.Metrics != nil {
			s.Metrics.ObserveGrpcPushLatency(time.Since(start).Seconds())
		}
	}()

	for i := 0; i < len(results); {
		result := results[i]
		if result.ReceiptOnly {
			s.DeliverSendReceipt(ctx, result)
			i++
			continue
		}
		if !result.IsGroup {
			msg := result.Message
			s.deliverP2POrSystem(ctx, &msg, result.RecipientIDs)
			i++
			continue
		}

		j := i + 1
		for j < len(results) {
			next := results[j]
			if !next.IsGroup || next.Message.Topic != result.Message.Topic || !sameRecipients(result.RecipientIDs, next.RecipientIDs) {
				break
			}
			j++
		}
		s.deliverGroupRun(ctx, results[i:j])
		i = j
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

// deliverGroupResult uses the membership snapshot persisted with the message
// (HandleResult.RecipientIDs) instead of re-reading the group on the hot path.
// The legacy fetch remains for callers/tests that do not populate it.
func (s *PushService) deliverGroupResult(ctx context.Context, result HandleResult) {
	if len(result.RecipientIDs) == 0 {
		msg := result.Message
		s.deliverGroupLegacy(ctx, &msg)
		return
	}
	s.deliverGroupRun(ctx, []HandleResult{result})
}

// deliverGroupRun pushes a run of group messages that share one recipient
// snapshot. It filters bots once, chunks oversized runs by message count and
// bytes, then fans each chunk out through ordered recipient lanes.
func (s *PushService) deliverGroupRun(ctx context.Context, results []HandleResult) {
	if len(results) == 0 {
		return
	}
	recipients := results[0].RecipientIDs
	if len(recipients) == 0 {
		for i := range results {
			s.deliverGroupResult(ctx, results[i])
		}
		return
	}
	recipients = uniqueUserIDs(recipients)
	recipients = s.humanRecipients(ctx, recipients)
	if len(recipients) > 0 && s.Pusher != nil {
		for _, chunk := range chunkGroupResults(results) {
			s.pushGroupRun(ctx, chunk, recipients)
		}
	}
	for i := range results {
		s.pushSendReceipt(&results[i].Message)
	}
}

// chunkGroupResults splits by both the gateway message limit and a conservative
// byte budget. A notify batch is marshaled once per gateway call, so a large
// content payload must not create a request the gateway rejects.
func chunkGroupResults(results []HandleResult) [][]HandleResult {
	if len(results) == 0 {
		return nil
	}
	chunks := make([][]HandleResult, 0, (len(results)+maxBatchPushMessagesPerRPC-1)/maxBatchPushMessagesPerRPC)
	for start := 0; start < len(results); {
		end := start
		bytes := 0
		for end < len(results) && end-start < maxBatchPushMessagesPerRPC {
			size := len(results[end].Message.Content) + 256
			if end > start && bytes+size > maxBatchPushBytes {
				break
			}
			bytes += size
			end++
		}
		chunks = append(chunks, results[start:end])
		start = end
	}
	return chunks
}

// pushGroupRun sends one chunk through N ordered lanes. A user always maps to
// one lane, and chunks are processed sequentially by the caller, so each user
// observes topic_seq order. Lanes only parallelize disjoint recipient sets.
func (s *PushService) pushGroupRun(ctx context.Context, results []HandleResult, recipients []int64) {
	if len(results) == 0 || len(recipients) == 0 {
		return
	}
	msgs := make([]*domain.PushMessage, len(results))
	for i := range results {
		msgs[i] = buildPushMessage(&results[i].Message)
	}

	batchPusher, ok := s.Pusher.(BatchMessagePusher)
	if !ok {
		if s.Metrics != nil {
			s.Metrics.IncPushBatchFallback()
		}
		s.fallbackGroupRun(ctx, results, recipients)
		return
	}

	lanes := s.groupLaneCount(len(recipients))
	if lanes <= 1 {
		s.pushLane(ctx, batchPusher, results[0].Message.Topic, msgs, recipients)
		return
	}

	var wg sync.WaitGroup
	for lane, ids := range splitRecipients(recipients, lanes) {
		if len(ids) == 0 {
			continue
		}
		wg.Add(1)
		go func(lane int, ids []int64) {
			defer wg.Done()
			s.pushLane(ctx, batchPusher, results[0].Message.Topic, msgs, ids)
		}(lane, ids)
	}
	wg.Wait()
}

func (s *PushService) groupLaneCount(recipients int) int {
	maxLanes := s.groupLanes
	if maxLanes <= 0 {
		maxLanes = 1
	}
	minUsers := s.groupMinUsers
	if minUsers <= 0 {
		minUsers = 250
	}
	lanes := (recipients + minUsers - 1) / minUsers
	if lanes < 1 {
		lanes = 1
	}
	if lanes > maxLanes {
		lanes = maxLanes
	}
	if lanes > recipients {
		lanes = recipients
	}
	return lanes
}

func splitRecipients(recipients []int64, lanes int) [][]int64 {
	if lanes <= 1 {
		return [][]int64{recipients}
	}
	out := make([][]int64, lanes)
	for _, uid := range recipients {
		idx := int(uint64(uid) % uint64(lanes))
		out[idx] = append(out[idx], uid)
	}
	return out
}

func (s *PushService) pushLane(ctx context.Context, batchPusher BatchMessagePusher, topic string, msgs []*domain.PushMessage, recipients []int64) {
	if len(recipients) == 0 {
		return
	}
	start := time.Now()
	_, failed, err := batchPusher.BatchPushMessages(ctx, topic, msgs, recipients)
	if errors.Is(err, ErrBatchPushUnsupported) {
		if s.Metrics != nil {
			s.Metrics.IncPushBatchFallback()
		}
		s.fallbackGroupRun(ctx, resultsFromPushMessages(msgs), recipients)
		return
	}
	if s.Metrics != nil {
		s.Metrics.ObserveGroupPushLane(len(recipients), time.Since(start).Seconds())
	}
	if err != nil {
		if s.Metrics != nil {
			s.Metrics.IncGroupPushLaneFailure()
		}
		s.log().Warnf("batch push group lane failed: topic=%s messages=%d recipients=%d err=%v",
			topic, len(msgs), len(recipients), err)
		for i := range msgs {
			s.handleFailedPushes(ctx, recipients, msgs[i])
		}
		return
	}
	if len(failed) > 0 {
		for i := range msgs {
			s.handleFailedPushes(ctx, failed, msgs[i])
		}
	}
}

// resultsFromPushMessages adapts a lane fallback back to HandleResult. Only the
// message payload and recipient set are needed by fallbackGroupRun.
func resultsFromPushMessages(msgs []*domain.PushMessage) []HandleResult {
	out := make([]HandleResult, len(msgs))
	for i, msg := range msgs {
		out[i] = HandleResult{
			Message: domain.Message{
				ID: msg.MsgID, Topic: msg.Topic, SenderID: msg.SenderID,
				Type: domain.MessageType(msg.MsgType), Content: msg.Content,
				Timestamp: msg.Timestamp, TopicSeq: msg.TopicSeq,
				ClientMsgID: msg.ClientMsgID, MentionedUserIDs: msg.MentionedUserIDs,
				Recalled: msg.Recalled,
			},
			IsGroup: true,
		}
	}
	return out
}

// fallbackGroupRun is the compatibility path for a pusher that does not
// implement BatchPushMessages. Messages are sent sequentially, preserving the
// per-user order guaranteed by the caller's push shard.
func (s *PushService) fallbackGroupRun(ctx context.Context, results []HandleResult, recipients []int64) {
	for i := range results {
		s.pushRecipients(ctx, buildPushMessage(&results[i].Message), recipients)
	}
}

// deliverGroupLegacy is the pre-RecipientIDs path: resolve membership and
// mentions before pushing. New code should use deliverGroupResult.
func (s *PushService) deliverGroupLegacy(ctx context.Context, msg *domain.Message) {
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
		s.pushGroupRun(ctx, []HandleResult{{Message: *msg, RecipientIDs: recipients, IsGroup: true}}, recipients)
	}
	s.pushSendReceipt(msg)
}

// sameRecipients compares two recipient snapshots. Batch results produced by
// HandleIncomingGroupBatch share one slice, so the common case is O(1).
func sameRecipients(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	if &a[0] == &b[0] {
		return true
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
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
	if len(failed) == 0 {
		return
	}
	// Group messages are durable and recoverable through pull/gap sync. A
	// failed fan-out must not enqueue one full message payload per recipient per
	// message; at 1000 members this is both a Redis memory and retry-storm risk.
	// The failure counter is therefore scoped to P2P/system delivery too.
	if domain.ParseTopicType(msg.Topic) == domain.TopicTypeGroup {
		return
	}
	if s.Metrics != nil {
		for range failed {
			s.Metrics.IncPushFailed()
		}
	}
	if s.RetryQueue == nil {
		return
	}
	if err := s.RetryQueue.ScheduleRetries(ctx, failed, msg); err != nil {
		s.log().Warnf("schedule push retries failed: users=%d err=%v", len(failed), err)
		return
	}
	if s.Metrics != nil {
		for range failed {
			s.Metrics.IncPushRetry()
		}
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
