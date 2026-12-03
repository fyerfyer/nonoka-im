package sdk

import (
	"container/list"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
)

type topicSeqCacheEntry struct {
	topic string
}

// initTopicSeqLocked prepares the bounded LRU behind lastTopicSeq. It keeps a
// manually seeded map usable by rebuilding the order index on first use.
func (c *RealtimeClient) initTopicSeqLocked() {
	if c.lastTopicSeq == nil {
		c.lastTopicSeq = make(map[string]uint64)
	}
	if c.seqOrder == nil {
		c.seqOrder = list.New()
	}
	if c.seqOrderEntries == nil {
		c.seqOrderEntries = make(map[string]*list.Element, len(c.lastTopicSeq))
		for topic := range c.lastTopicSeq {
			c.seqOrderEntries[topic] = c.seqOrder.PushBack(&topicSeqCacheEntry{topic: topic})
		}
	}
}

// setTopicSeqLocked records the newest seq for a topic and refreshes its LRU
// position. The caller must hold seqMu. The least recently pushed topic is
// evicted when the configured bound is reached; its next push only re-seeds
// the tracker and emits no gap.
func (c *RealtimeClient) setTopicSeqLocked(topic string, seq uint64) {
	c.initTopicSeqLocked()
	if element, ok := c.seqOrderEntries[topic]; ok {
		c.lastTopicSeq[topic] = seq
		c.seqOrder.MoveToBack(element)
		return
	}
	maxTopics := c.maxTopicSeq
	if maxTopics <= 0 {
		maxTopics = DefaultTopicSeqCacheSize
	}
	for len(c.lastTopicSeq) >= maxTopics {
		oldest := c.seqOrder.Front()
		if oldest == nil {
			break
		}
		evicted := oldest.Value.(*topicSeqCacheEntry)
		c.seqOrder.Remove(oldest)
		delete(c.seqOrderEntries, evicted.topic)
		delete(c.lastTopicSeq, evicted.topic)
	}
	c.lastTopicSeq[topic] = seq
	c.seqOrderEntries[topic] = c.seqOrder.PushBack(&topicSeqCacheEntry{topic: topic})
}

func (c *RealtimeClient) handlePacket(packet *v1.Packet) {
	if packet.GetCmd() == v1.Command_CMD_HEARTBEAT {
		return
	}
	switch packet.GetCmd() {
	case v1.Command_CMD_NOTIFY_BATCH:
		batch := packet.GetNotifyBatch()
		if batch == nil {
			return
		}
		acks := make([]*v1.AckRequest, 0, len(batch.GetMessages()))
		for _, push := range batch.GetMessages() {
			if push == nil {
				continue
			}
			message := &Message{
				ID: push.GetMsgId(), Topic: push.GetTopic(), SenderID: push.GetSenderId(),
				Type: MessageType(push.GetMsgType()), Content: push.GetContent(),
				Timestamp: push.GetTimestamp(), TopicSeq: push.GetTopicSeq(),
				ClientMessageID: push.GetClientMsgId(), MentionedUserIDs: push.GetMentionedUserIds(),
				Recalled: push.GetRecalled(), Status: MessageStatusDelivered,
			}
			if !c.cfg.Realtime.DisableAutoAck {
				acks = append(acks, &v1.AckRequest{
					MsgId: message.ID, Topic: message.Topic, TopicSeq: message.TopicSeq,
				})
			}
			c.stats.receivedMessages.Add(1)
			expectedSeq, gap := c.observePushSeq(message.Topic, message.TopicSeq)
			c.emit(RealtimeEvent{Type: RealtimeMessage, Message: message})
			if gap {
				// The app can recover by calling Messages.Sync(ctx, topic,
				// expectedSeq-1, N); the SDK does not pull on its own.
				c.stats.gaps.Add(1)
				event := RealtimeEvent{
					Type: RealtimeGap, Topic: message.Topic,
					ExpectedSeq: expectedSeq, GotSeq: message.TopicSeq,
				}
				c.emit(event)
				c.callOnGap(event)
			}
		}
		if len(acks) > 0 {
			c.sendAckBatch(acks)
		}
	case v1.Command_CMD_SEND_RECEIPT:
		receipt := packet.GetSendReceipt()
		if receipt != nil {
			c.stats.sendReceipts.Add(1)
			event := &SendReceipt{
				ClientMessageID: receipt.GetClientMsgId(), MessageID: receipt.GetMsgId(),
				Topic: receipt.GetTopic(), TopicSeq: receipt.GetTopicSeq(), Timestamp: receipt.GetTimestamp(),
			}
			c.resolveSendReceipt(event)
			c.emit(RealtimeEvent{Type: RealtimeSendReceipt, SendReceipt: event})
		}
	case v1.Command_CMD_DELIVERY_RECEIPT:
		receipt := packet.GetDeliveryReceipt()
		if receipt != nil {
			c.emit(RealtimeEvent{Type: RealtimeDeliveryReceipt, DeliveryReceipt: &DeliveryReceipt{
				Topic: receipt.GetTopic(), TopicSeq: receipt.GetTopicSeq(), MessageID: receipt.GetMsgId(),
			}})
		}
	case v1.Command_CMD_READ_RECEIPT:
		receipt := packet.GetReadReceipt()
		if receipt != nil {
			c.emit(RealtimeEvent{Type: RealtimeReadReceipt, ReadReceipt: &ReadReceipt{
				Topic: receipt.GetTopic(), UpToSeq: receipt.GetUpToSeq(), ReaderID: receipt.GetReaderId(),
			}})
		}
	case v1.Command_CMD_RECALL:
		notice := packet.GetRecallNotice()
		if notice != nil {
			c.emit(RealtimeEvent{Type: RealtimeRecall, Recall: &RecallNotice{
				Topic: notice.GetTopic(), TopicSeq: notice.GetTopicSeq(), MessageID: notice.GetMsgId(),
				SenderID: notice.GetSenderId(), RecalledAt: notice.GetRecalledAt(),
			}})
		}
	case v1.Command_CMD_AGENT_RUN_EVENT_BATCH:
		batch := packet.GetAgentRunEventBatch()
		if batch == nil {
			return
		}
		// Emit one event per batch item so the RunStream contract is
		// unchanged; batching is purely a wire-level optimization.
		for _, event := range batch.GetEvents() {
			if event == nil {
				continue
			}
			c.emit(RealtimeEvent{Type: RealtimeAgentRunEvent, RunEvent: runEventFromProto(event)})
		}
	case v1.Command_CMD_BOT_STREAM_EVENT:
		event := packet.GetBotStreamEvent()
		if event == nil {
			return
		}
		c.emit(RealtimeEvent{Type: RealtimeBotStream, BotStream: botStreamEventFromProto(event)})
	}
}

// observePushSeq records the highest push seq seen for a topic and reports
// whether this push skipped any seq. The first push only seeds the tracker: the
// client cannot distinguish a fresh subscription that starts mid-topic from a
// real gap. Duplicates and out-of-order pushes never regress the tracker and
// never report a gap.
func (c *RealtimeClient) observePushSeq(topic string, seq uint64) (expected uint64, gap bool) {
	if topic == "" {
		return 0, false
	}
	c.seqMu.Lock()
	defer c.seqMu.Unlock()
	c.initTopicSeqLocked()
	last, ok := c.lastTopicSeq[topic]
	if !ok {
		c.setTopicSeqLocked(topic, seq)
		return 0, false
	}
	if seq <= last {
		return 0, false
	}
	c.setTopicSeqLocked(topic, seq)
	if seq > last+1 {
		return last + 1, true
	}
	return 0, false
}

// MarkSynced advances the per-topic push tracker after the application has
// applied messages from a pull (for example Messages.Sync). Pass the highest
// seq actually applied, not the next pull cursor. The update is monotonic:
// lower values are ignored, the map is initialized on demand, and no event is
// emitted.
func (c *RealtimeClient) MarkSynced(topic string, upToSeq uint64) {
	if topic == "" {
		return
	}
	c.seqMu.Lock()
	defer c.seqMu.Unlock()
	c.initTopicSeqLocked()
	if last, ok := c.lastTopicSeq[topic]; ok && upToSeq <= last {
		return
	}
	c.setTopicSeqLocked(topic, upToSeq)
}

func runEventFromProto(event *v1.AgentRunEvent) *RunEvent {
	typeMap := map[v1.AgentRunEventType]RunEventType{
		v1.AgentRunEventType_AGENT_RUN_STARTED:           RunEventStarted,
		v1.AgentRunEventType_AGENT_RUN_DELTA:             RunEventDelta,
		v1.AgentRunEventType_AGENT_RUN_TOOL_STARTED:      RunEventToolStarted,
		v1.AgentRunEventType_AGENT_RUN_TOOL_FINISHED:     RunEventToolFinished,
		v1.AgentRunEventType_AGENT_RUN_APPROVAL_REQUIRED: RunEventApprovalRequired,
		v1.AgentRunEventType_AGENT_RUN_APPROVAL_RESOLVED: RunEventApprovalResolved,
		v1.AgentRunEventType_AGENT_RUN_COMPLETED:         RunEventCompleted,
		v1.AgentRunEventType_AGENT_RUN_FAILED:            RunEventFailed,
		v1.AgentRunEventType_AGENT_RUN_CANCELLED:         RunEventCancelled,
		v1.AgentRunEventType_AGENT_RUN_HEARTBEAT:         RunEventHeartbeat,
	}
	var retryAfterAt string
	if ms := event.GetRetryAfterAtMs(); ms > 0 {
		retryAfterAt = time.UnixMilli(ms).UTC().Format(time.RFC3339)
	}
	return &RunEvent{
		RunID: event.GetRunId(), Seq: event.GetSeq(), Type: typeMap[event.GetType()],
		Topic: event.GetTopic(), AgentID: event.GetAgentId(), BotUserID: event.GetBotUserId(),
		ActorUserID: event.GetActorUserId(), TriggerMsgID: event.GetTriggerMsgId(),
		Delta: event.GetDelta(), Tool: event.GetTool(), ToolCallID: event.GetToolCallId(),
		Summary: event.GetSummary(), Status: event.GetStatus(), ApprovalID: event.GetApprovalId(),
		ReplyMsgID: event.GetReplyMsgId(), ClientMessageID: event.GetClientMsgId(),
		ErrorCode: event.GetErrorCode(), ErrorClass: event.GetErrorClass(),
		ErrorMessage: event.GetErrorMessage(), RetryAfterAt: retryAfterAt,
		Retryable: event.GetRetryable(), InputTokens: int(event.GetInputTokens()),
		OutputTokens: int(event.GetOutputTokens()), TimestampMs: event.GetTimestampMs(),
		Citations: runCitationsFromProto(event.GetCitations()),
	}
}

func runCitationsFromProto(citations []*v1.AgentRunCitation) []RunCitation {
	if len(citations) == 0 {
		return nil
	}
	out := make([]RunCitation, 0, len(citations))
	for _, citation := range citations {
		if citation == nil {
			continue
		}
		out = append(out, RunCitation{
			MsgID: citation.GetMsgId(), Topic: citation.GetTopic(),
			TopicSeq: citation.GetTopicSeq(), SenderID: citation.GetSenderId(),
			Snippet: citation.GetSnippet(),
		})
	}
	return out
}

func botStreamEventFromProto(event *v1.BotStreamEvent) *BotStreamEvent {
	typeMap := map[v1.BotStreamEventType]BotStreamEventType{
		v1.BotStreamEventType_BOT_STREAM_STARTED: BotStreamStarted,
		v1.BotStreamEventType_BOT_STREAM_DELTA:   BotStreamDelta,
		v1.BotStreamEventType_BOT_STREAM_FINAL:   BotStreamFinal,
		v1.BotStreamEventType_BOT_STREAM_ABORTED: BotStreamAborted,
	}
	return &BotStreamEvent{
		StreamID: event.GetStreamId(), Seq: event.GetSeq(), Type: typeMap[event.GetType()],
		Topic: event.GetTopic(), BotID: event.GetBotId(), BotUserID: event.GetBotUserId(),
		Delta: event.GetDelta(), ClientMsgID: event.GetClientMsgId(),
		ReplyMsgID: event.GetReplyMsgId(), TimestampMs: event.GetTimestampMs(),
	}
}
