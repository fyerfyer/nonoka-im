package gateway

import (
	"context"
	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	domain "github.com/fyerfyer/nonoka-im/internal/im/domain"
	"strconv"
	"strings"
	"time"
)

// handleAck handles client ACKs for delivered messages.
// Updates the delivery status in MongoDB and pushes a DeliveryReceipt to the sender.
func (h *Handler) handleAck(ctx context.Context, c *Connection, packet *v1.Packet) {
	if c.State() != ConnStateAuthed {
		return
	}
	if !h.allowReceiptPacket(c) {
		return
	}

	req := packet.GetAckReq()
	if req == nil {
		return
	}

	// Group ACKs are read-fan-out: they do not touch MongoDB and are cheap
	// enough to handle inline. Only the first ACK per (topic, seq) schedules a
	// delivery receipt. P2P/system ACKs still go through the bounded async
	// worker because they update inbox rows in MongoDB.
	if domain.ParseTopicType(req.GetTopic()) == domain.TopicTypeGroup {
		if !c.KnowsTopic(req.GetTopic()) {
			h.log.Warnf("group ack for a topic this socket never received ignored: user_id=%d topic=%s", c.UserID(), req.GetTopic())
			return
		}
		// A client cannot acknowledge a seq it was never sent (or pulled).
		// This rejects forged seqs before they reach the receipt fan-out.
		if !c.IsKnownPushedSeq(req.GetTopic(), req.GetTopicSeq()) {
			h.log.Warnf("group ack above pushed high-water mark ignored: user_id=%d topic=%s seq=%d",
				c.UserID(), req.GetTopic(), req.GetTopicSeq())
			return
		}
		h.processGroupAck(ctx, c, req)
		return
	}

	// ACK processing touches MongoDB. Keep it off the read loop so a slow
	// database cannot head-of-line block heartbeats and subsequent packets
	// from the same connection.
	h.runReceiptTask(func(taskCtx context.Context) { h.processAck(taskCtx, c.UserID(), req) })
}

// handleAckBatch processes one CMD_ACK_BATCH frame. A hot group produces one
// batch ACK per notify frame instead of one ACK frame per message; group acks
// are claimed under one dedup lock and P2P/system acks share one receipt task.
func (h *Handler) handleAckBatch(ctx context.Context, c *Connection, packet *v1.Packet) {
	if c.State() != ConnStateAuthed {
		return
	}
	if !h.allowReceiptPacket(c) {
		return
	}
	req := packet.GetAckBatchReq()
	if req == nil || len(req.GetAcks()) == 0 {
		return
	}
	// One notify batch carries at most 64 messages. Bound the ACK batch to
	// keep a malicious frame from monopolizing the connection read loop.
	const maxAckBatch = 256
	if len(req.GetAcks()) > maxAckBatch {
		h.log.Warnf("ack batch too large ignored: user_id=%d count=%d", c.UserID(), len(req.GetAcks()))
		return
	}

	groupAcks := make(map[string][]*v1.AckRequest)
	var otherAcks []*v1.AckRequest
	for _, ack := range req.GetAcks() {
		if ack == nil {
			continue
		}
		if domain.ParseTopicType(ack.GetTopic()) == domain.TopicTypeGroup {
			groupAcks[ack.GetTopic()] = append(groupAcks[ack.GetTopic()], ack)
			continue
		}
		otherAcks = append(otherAcks, ack)
	}

	// Validate every group seq before claiming any receipt. A batch that mixes
	// plausible and forged seqs is rejected as a whole; partially trusting a
	// frame would let an attacker probe the high-water mark.
	for topic, acks := range groupAcks {
		if !c.KnowsTopic(topic) {
			h.log.Warnf("group ack batch for a topic this socket never received ignored: user_id=%d topic=%s", c.UserID(), topic)
			return
		}
		for _, ack := range acks {
			if !c.IsKnownPushedSeq(topic, ack.GetTopicSeq()) {
				h.log.Warnf("group ack batch rejected: implausible seq: user_id=%d topic=%s seq=%d count=%d",
					c.UserID(), topic, ack.GetTopicSeq(), len(req.GetAcks()))
				return
			}
		}
	}

	for topic, acks := range groupAcks {
		h.processGroupAckBatch(ctx, c, topic, acks)
	}
	if len(otherAcks) > 0 {
		h.runReceiptTask(func(taskCtx context.Context) {
			for _, ack := range otherAcks {
				h.processAck(taskCtx, c.UserID(), ack)
			}
		})
	}
}

func (h *Handler) processGroupAck(ctx context.Context, c *Connection, req *v1.AckRequest) {
	if req == nil {
		return
	}
	h.processGroupAckBatch(ctx, c, req.GetTopic(), []*v1.AckRequest{req})
}

// processGroupAckBatch claims all delivery receipts for one topic under a
// single lock acquisition. Only the first ACK per (topic, seq) on this gateway
// schedules a receipt; the remaining 999 recipients are cheap map hits.
func (h *Handler) processGroupAckBatch(ctx context.Context, c *Connection, topic string, acks []*v1.AckRequest) {
	userID := c.UserID()
	defer func() {
		if r := recover(); r != nil {
			h.log.Errorf("group ack batch processing panic recovered: user_id=%d topic=%s count=%d err=%v", userID, topic, len(acks), r)
		}
	}()
	if !h.topicMember(ctx, userID, topic) {
		h.log.Warnf("ack for non-member topic ignored: user_id=%d topic=%s", userID, topic)
		return
	}
	seqs := make([]uint64, 0, len(acks))
	for _, ack := range acks {
		if ack == nil || ack.GetTopic() != topic {
			continue
		}
		seqs = append(seqs, ack.GetTopicSeq())
	}
	claimed := h.claimDeliveryReceipts(topic, seqs)
	if len(claimed) == 0 {
		return
	}
	h.runReceiptTask(func(taskCtx context.Context) {
		for _, seq := range claimed {
			// The receipt always carries the msg_id observed on the pushed
			// frame. The client's ack.msg_id is never forwarded.
			msgID, ok := c.PushedMsgID(topic, seq)
			if !ok {
				continue
			}
			h.pushDeliveryReceipt(taskCtx, topic, seq, msgID)
		}
	})
}

func (h *Handler) processAck(ctx context.Context, userID int64, req *v1.AckRequest) {
	defer func() {
		if r := recover(); r != nil {
			h.log.Errorf("ack processing panic recovered: %v", r)
		}
	}()
	if req == nil || req.GetTopicSeq() == 0 {
		h.log.Warnf("ack without topic_seq ignored: user_id=%d topic=%s", userID, req.GetTopic())
		return
	}
	topic, err := domain.NormalizeTopic(req.GetTopic())
	if err != nil || !h.topicMember(ctx, userID, topic) {
		h.log.Warnf("ack for non-member topic ignored: user_id=%d topic=%s", userID, req.GetTopic())
		return
	}
	if h.query == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	// topic_seq is the authoritative lookup key. The client-supplied Snowflake
	// msg_id is intentionally ignored: JavaScript cannot represent it exactly,
	// and the canonical id is always sourced from storage.
	msg, err := h.query.MessageForUserBySeq(ctx, userID, topic, req.GetTopicSeq())
	if err != nil {
		h.log.Warnf("ack message lookup failed: user_id=%d topic=%s seq=%d err=%v",
			userID, topic, req.GetTopicSeq(), err)
		return
	}
	if msg.SenderID == userID {
		// The sender's own device auto-ACKs its own echo. There is no delivery
		// receipt to send back and no need to rewrite its inbox row.
		return
	}
	if err := h.query.AckDelivery(ctx, userID, topic, msg.TopicSeq); err != nil {
		h.log.Warnf("update delivery status failed: user_id=%d, topic=%s, seq=%d, err=%v",
			userID, topic, msg.TopicSeq, err)
		return
	}
	h.log.Debugf("ack received: user_id=%d, topic=%s, msg_id=%d, seq=%d",
		userID, topic, msg.ID, msg.TopicSeq)
	h.pushDeliveryReceiptTo(ctx, msg.SenderID, topic, msg.TopicSeq, msg.ID)
}

// pushDeliveryReceipt resolves the sender and pushes a delivery receipt.
func (h *Handler) pushDeliveryReceipt(ctx context.Context, topic string, topicSeq uint64, msgID int64) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	senderID, err := h.query.MessageSender(ctx, topic, topicSeq)
	if err != nil {
		h.log.Debugf("get message sender for delivery receipt failed: topic=%s, seq=%d, err=%v",
			topic, topicSeq, err)
		return
	}
	h.pushDeliveryReceiptTo(ctx, senderID, topic, topicSeq, msgID)
}

// pushDeliveryReceiptTo pushes a receipt to an already-resolved sender.
func (h *Handler) pushDeliveryReceiptTo(ctx context.Context, senderID int64, topic string, topicSeq uint64, msgID int64) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	receipt := &v1.Packet{
		Cmd: v1.Command_CMD_DELIVERY_RECEIPT,
		Payload: &v1.Packet_DeliveryReceipt{
			DeliveryReceipt: &v1.DeliveryReceipt{
				Topic:    topic,
				TopicSeq: topicSeq,
				MsgId:    msgID,
			},
		},
	}

	h.fanoutToUsers(ctx, []int64{senderID}, receipt)
	h.log.Debugf("delivery receipt pushed: sender_id=%d, topic=%s, seq=%d",
		senderID, topic, topicSeq)
}

// handleReadReceipt processes client read receipts.
// Updates the read status in MongoDB and pushes a ReadReceipt to the other party.
func (h *Handler) handleReadReceipt(ctx context.Context, c *Connection, packet *v1.Packet) {
	if c.State() != ConnStateAuthed {
		return
	}
	if !h.allowReceiptPacket(c) {
		return
	}

	req := packet.GetReadReceipt()
	if req == nil {
		return
	}

	// Group read positions must not run ahead of what this socket knows.
	// up_to_seq == 0 retains the existing "mark everything durable" meaning
	// and is resolved by the query service.
	if domain.ParseTopicType(req.GetTopic()) == domain.TopicTypeGroup {
		if !c.KnowsTopic(req.GetTopic()) {
			h.log.Warnf("read receipt for a group topic this socket never received ignored: user_id=%d topic=%s", c.UserID(), req.GetTopic())
			return
		}
		if upTo := req.GetUpToSeq(); upTo != 0 && !c.IsKnownPushedSeq(req.GetTopic(), upTo) {
			h.log.Warnf("read receipt above pushed high-water mark ignored: user_id=%d topic=%s up_to_seq=%d",
				c.UserID(), req.GetTopic(), upTo)
			return
		}
	}

	// Read status persistence is best-effort and must not block the socket.
	h.runReceiptTask(func(taskCtx context.Context) { h.processReadReceipt(taskCtx, c.UserID(), req) })
}

func (h *Handler) processReadReceipt(ctx context.Context, readerID int64, req *v1.ReadReceipt) {
	defer func() {
		if r := recover(); r != nil {
			h.log.Errorf("read receipt panic recovered: %v", r)
		}
	}()
	topic, upToSeq := req.GetTopic(), req.GetUpToSeq()
	if !h.topicMember(ctx, readerID, topic) {
		h.log.Warnf("read receipt for non-member topic ignored: user_id=%d topic=%s", readerID, topic)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resolved := upToSeq
	if resolved == 0 {
		var err error
		resolved, err = h.query.TopicMaxSeq(ctx, readerID, topic)
		if err != nil {
			h.log.Warnf("resolve read cursor failed: user_id=%d topic=%s err=%v", readerID, topic, err)
			return
		}
	}
	if err := h.query.MarkRead(ctx, readerID, topic, resolved); err != nil {
		h.log.Warnf("update read status failed: user_id=%d, topic=%s, up_to_seq=%d, err=%v",
			readerID, topic, resolved, err)
		return
	}
	h.log.Debugf("read receipt received: user_id=%d, topic=%s, up_to_seq=%d",
		readerID, topic, resolved)
	h.pushReadReceipt(ctx, readerID, topic, resolved)
}

// runReceiptTask bounds receipt-processing goroutines. ACKs are sent for every
// delivered message, so an unbounded goroutine per packet is a trivial DoS.
// Tasks are admitted only while the handler is serving; after BeginShutdown
// they are dropped and the drain waits for already accepted tasks.
// Drop logging is sampled: a saturated receipt queue can produce tens of
// thousands of drops per second, and logging each one makes the overload worse.
func (h *Handler) runReceiptTask(task func(context.Context)) {
	select {
	case h.receiptSem <- struct{}{}:
	default:
		n := h.receiptDrops.Add(1)
		if h.metrics != nil {
			h.metrics.IncGatewayReceiptDropped()
		}
		if n == 1 || n%1000 == 0 {
			h.log.Warnf("receipt processing queue is full; dropped=%d", n)
		}
		return
	}
	ctx, ok := h.beginTask()
	if !ok {
		<-h.receiptSem
		return
	}
	go func() {
		defer func() { <-h.receiptSem }()
		defer h.endTask()
		task(ctx)
	}()
}

// topicMember authorizes the receipt paths that fan a packet out to another
// user. P2P/system topics encode their members, so the check is free. Group
// ACK/read-receipt paths are gated by Connection.KnowsTopic and the pushed
// sequence high-water mark before this function; group membership itself is
// re-checked by the QueryService read path.
func (h *Handler) topicMember(ctx context.Context, userID int64, topic string) bool {
	switch domain.ParseTopicType(topic) {
	case domain.TopicTypeP2P:
		uid1, uid2, err := domain.ExtractUserIDsFromP2PTopic(topic)
		return err == nil && (userID == uid1 || userID == uid2)
	case domain.TopicTypeSystem:
		target, err := strconv.ParseInt(strings.TrimPrefix(topic, "sys_"), 10, 64)
		return err == nil && userID == target
	case domain.TopicTypeGroup:
		return true
	default:
		return false
	}
}

// pushReadReceipt pushes a read receipt to the other party in a conversation.
func (h *Handler) pushReadReceipt(ctx context.Context, readerID int64, topic string, upToSeq uint64) {
	// Determine recipient(s) based on topic type.
	// For P2P, the other user is the recipient.
	// For Group, broadcast to all online members (simplified: skip for now).
	topicType := domain.ParseTopicType(topic)

	var recipientIDs []int64
	switch topicType {
	case domain.TopicTypeP2P:
		uid1, uid2, err := domain.ExtractUserIDsFromP2PTopic(topic)
		if err != nil {
			h.log.Debugf("parse p2p topic for read receipt failed: topic=%s, err=%v", topic, err)
			return
		}
		if readerID == uid1 {
			recipientIDs = append(recipientIDs, uid2)
		} else {
			recipientIDs = append(recipientIDs, uid1)
		}
	case domain.TopicTypeGroup:
		// For groups, we could broadcast to all online members.
		// Simplified: skip group read receipts in Phase 2.
		return
	case domain.TopicTypeSystem:
		// System messages: no read receipt needed.
		return
	default:
		return
	}

	receipt := &v1.Packet{
		Cmd: v1.Command_CMD_READ_RECEIPT,
		Payload: &v1.Packet_ReadReceipt{
			ReadReceipt: &v1.ReadReceipt{
				Topic:    topic,
				UpToSeq:  upToSeq,
				ReaderId: readerID,
			},
		},
	}

	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	h.fanoutToUsers(ctx, recipientIDs, receipt)
	h.log.Debugf("read receipt pushed: recipients=%v, topic=%s, up_to_seq=%d", recipientIDs, topic, upToSeq)
}

// claimDeliveryReceipt deduplicates group delivery receipts on this gateway.
// Multiple gateways may each emit one receipt for a message; the UI matches by
// (topic, seq), so two copies are harmless. The bounded map never becomes an
// unbounded per-message cache.
func (h *Handler) claimDeliveryReceipt(topic string, seq uint64) bool {
	return len(h.claimDeliveryReceipts(topic, []uint64{seq})) == 1
}

// claimDeliveryReceipts is the batch form used by CMD_ACK_BATCH. It takes the
// dedup lock once per notify batch instead of once per recipient ACK, which
// keeps a 100k ACK/s hot group from turning the map mutex into a bottleneck.
func (h *Handler) claimDeliveryReceipts(topic string, seqs []uint64) []uint64 {
	if topic == "" || len(seqs) == 0 {
		return nil
	}
	now := time.Now()

	h.receiptDedupMu.Lock()
	defer h.receiptDedupMu.Unlock()
	if h.receiptDedup == nil {
		h.receiptDedup = make(map[string]time.Time)
	}
	if len(h.receiptDedup) > 10000 {
		for k, expires := range h.receiptDedup {
			if now.After(expires) {
				delete(h.receiptDedup, k)
			}
		}
		// Pathological traffic with >10k live message keys: reset rather than
		// grow without bound. A duplicate receipt is cheaper than memory loss.
		if len(h.receiptDedup) > 20000 {
			clear(h.receiptDedup)
		}
	}

	claimed := make([]uint64, 0, len(seqs))
	expires := now.Add(2 * time.Minute)
	seen := make(map[uint64]struct{}, len(seqs))
	for _, seq := range seqs {
		if _, dup := seen[seq]; dup {
			continue
		}
		seen[seq] = struct{}{}
		key := topic + "\x00" + strconv.FormatUint(seq, 10)
		if until, ok := h.receiptDedup[key]; ok && now.Before(until) {
			continue
		}
		h.receiptDedup[key] = expires
		claimed = append(claimed, seq)
	}
	return claimed
}
