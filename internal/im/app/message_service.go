package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/messaging"
	"github.com/fyerfyer/nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
	"go.opentelemetry.io/otel/trace"
)

const maxContentSize = 64 * 1024

// maxMentionedUsers bounds per-message mention fan-out and mention inbox
// writes. The Web client mentions individual members, not @all.
const maxMentionedUsers = 100

// SendRequest is the transport-neutral input for sending a client message.
type SendRequest struct {
	ActorID      int64
	Topic        string
	Type         domain.MessageType
	Content      []byte
	ClientMsgID  string
	Timestamp    int64
	MentionedIDs []int64
	// AllowServerTypes is set only by trusted internal senders (Agent bot
	// credentials). Ordinary clients must never be able to create AgentCard
	// or other platform-only messages.
	AllowServerTypes bool
}

// SendResult is returned after Kafka accepted the message.
type SendResult struct {
	ClientMsgID string
	Timestamp   int64
}

// HandleResult describes one persisted Kafka message.
type HandleResult struct {
	Message      domain.Message
	RecipientIDs []int64
	IsGroup      bool
	Duplicate    bool
	// ReceiptOnly is set for a duplicate whose canonical message was repaired
	// in storage. The message must not be fanned out again, but the sender
	// still needs a canonical send receipt (the original may have been lost).
	ReceiptOnly bool
}

// MessageService owns the write side of the IM bounded context: validation,
// topic sequencing, durable persistence and conversation fan-out.
type MessageService struct {
	Writer        MessageWriter
	IDs           IDGenerator
	Seqs          SeqGenerator
	Conversations ConversationRepository
	// ConversationQueue, when set, asynchronously coalesces summary updates.
	// Conversations remains the synchronous fallback used by tests/embedders.
	ConversationQueue ConversationQueue
	GroupMembers      GroupMemberReader
	// MemberChecker is the durable membership fallback for group sends, the
	// same guard reads already use. OpenFGA positive caches can outlive a
	// revoke, so a send must re-check PostgreSQL before accepting a group
	// message.
	MemberChecker GroupMembershipChecker
	Bots          BotDirectory
	Authorizer    TopicAuthorizer
	Producer      MessageProducer
	Attachments   AttachmentSharer
	AgentEvents   bool
	Metrics       *metrics.Metrics
	Log           *log.Helper
}

// shouldBackupTopicSeq is true only for the Redis fallback. The Mongo
// allocator updates topic_seqs atomically as part of allocation.
func (s *MessageService) shouldBackupTopicSeq() bool {
	if durable, ok := s.Seqs.(interface{ Durable() bool }); ok {
		return !durable.Durable()
	}
	return true
}

func (s *MessageService) log() *log.Helper {
	if s.Log != nil {
		return s.Log
	}
	return log.NewHelper(log.DefaultLogger)
}

// Send validates and forwards a client message to Kafka. Both the WebSocket
// gateway and the HTTP fallback call this method so their behavior cannot drift.
func (s *MessageService) Send(ctx context.Context, req SendRequest) (SendResult, error) {
	if req.ActorID <= 0 {
		return SendResult{}, ErrAuthRequired
	}
	if req.ClientMsgID == "" {
		return SendResult{}, ErrClientMsgIDReq
	}
	if err := validateClientMsgID(req.ClientMsgID); err != nil {
		return SendResult{}, err
	}
	if !req.Type.IsValid() {
		return SendResult{}, fmt.Errorf("%w: %d", ErrUnsupportedMessageType, req.Type)
	}
	if !req.Type.IsClientSendable() {
		if !(req.AllowServerTypes && req.Type.IsServerOnly()) {
			return SendResult{}, fmt.Errorf("%w: %d", ErrUnsupportedMessageType, req.Type)
		}
	}
	normalized, err := domain.NormalizeTopic(req.Topic)
	if err != nil {
		return SendResult{}, fmt.Errorf("%w: %v", ErrInvalidTopic, err)
	}
	if err := validateTopicBounds(normalized); err != nil {
		return SendResult{}, err
	}
	if len(req.Content) > maxContentSize {
		return SendResult{}, ErrMessageTooLarge
	}
	if req.Type == domain.MessageTypeImage || req.Type == domain.MessageTypeFile {
		if err := validateMediaContent(req.Content); err != nil {
			return SendResult{}, err
		}
		if validator, ok := s.Attachments.(interface {
			ValidateMedia(context.Context, int64, domain.MessageType, []byte) error
		}); ok {
			if err := validator.ValidateMedia(ctx, req.ActorID, req.Type, req.Content); err != nil {
				return SendResult{}, err
			}
		}
	}
	if len(req.MentionedIDs) > maxMentionedUsers {
		return SendResult{}, ErrTooManyMentions
	}
	if allowed, handled := domain.AuthorizeTopicDirect(req.ActorID, normalized); handled {
		if !allowed {
			return SendResult{}, ErrTopicDenied
		}
	} else {
		if s.Authorizer == nil {
			return SendResult{}, fmt.Errorf("%w: authorizer not configured", ErrAuthzUnavailable)
		}
		if err := s.Authorizer.CanAccessTopic(ctx, req.ActorID, normalized); err != nil {
			return SendResult{}, mapAuthzError(s.Authorizer, err)
		}
		if domain.ParseTopicType(normalized) == domain.TopicTypeGroup {
			groupID, gerr := domain.ExtractGroupID(normalized)
			if gerr != nil {
				return SendResult{}, fmt.Errorf("%w: %v", ErrInvalidTopic, gerr)
			}
			if s.MemberChecker == nil {
				return SendResult{}, fmt.Errorf("%w: durable group membership checker not configured", ErrAuthzUnavailable)
			}
			member, merr := s.MemberChecker.IsGroupMember(ctx, groupID, req.ActorID)
			if merr != nil {
				return SendResult{}, fmt.Errorf("%w: %v", ErrAuthzUnavailable, merr)
			}
			if !member {
				return SendResult{}, ErrTopicDenied
			}
		}
	}

	now := req.Timestamp
	if now == 0 {
		now = time.Now().Unix()
	}
	msg := &domain.Message{
		Topic: normalized, SenderID: req.ActorID, Type: req.Type,
		Content: req.Content, ClientMsgID: req.ClientMsgID, Timestamp: now,
		MentionedUserIDs: req.MentionedIDs,
	}
	if s.Producer == nil {
		return SendResult{}, ErrDeliveryFailed
	}
	// Establish attachment authorization before the message is accepted, so a
	// recipient who receives the push can open the file immediately. The
	// consumer repeats this idempotently to repair a crash between the share
	// and the Kafka write.
	if s.Attachments != nil {
		s.Attachments.ShareToTopic(ctx, req.ActorID, req.Type, req.Content, normalized)
	}
	if err := s.Producer.Produce(ctx, msg); err != nil {
		s.log().Errorf("produce to kafka failed: user_id=%d client_msg_id=%s err=%v", req.ActorID, req.ClientMsgID, err)
		return SendResult{}, fmt.Errorf("%w: %v", ErrDeliveryFailed, err)
	}
	return SendResult{ClientMsgID: req.ClientMsgID, Timestamp: now}, nil
}

// mapAuthzError separates a policy denial from an authorization dependency
// outage. Adapters that can classify denials implement IsDenied(error) bool;
// everything else is treated as retryable infrastructure failure.
func mapAuthzError(authorizer TopicAuthorizer, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %v", ErrAuthzUnavailable, err)
	}
	if classifier, ok := authorizer.(interface{ IsDenied(error) bool }); ok {
		if classifier.IsDenied(err) {
			return fmt.Errorf("%w: %v", ErrTopicDenied, err)
		}
		return fmt.Errorf("%w: %v", ErrAuthzUnavailable, err)
	}
	// Custom authorizers that do not expose denial classification retain the
	// historical policy-denial behavior. Production OpenFGA implements IsDenied.
	return fmt.Errorf("%w: %v", ErrTopicDenied, err)
}

// observeIdempotencyConflict counts a storage-level client_msg_id conflict.
// Batch writes are deliberately not counted here: the consumer falls back to
// the per-message path, which counts the conflict exactly once when the
// single-message Save* call reports it.
func (s *MessageService) observeIdempotencyConflict(err error) {
	if err != nil && s.Metrics != nil && errors.Is(err, domain.ErrIdempotencyConflict) {
		s.Metrics.IncIdempotencyConflict()
	}
}

// HandleIncoming persists one message consumed from Kafka and returns the
// delivery task for the async push pipeline.
func (s *MessageService) HandleIncoming(ctx context.Context, in domain.Message) (HandleResult, error) {
	start := time.Now()
	if s.Metrics != nil {
		s.Metrics.IncMessagesConsumed()
	}
	if s.IDs == nil || s.Seqs == nil || s.Writer == nil {
		return HandleResult{}, fmt.Errorf("message service dependencies unavailable")
	}

	msgID, err := s.IDs.NextID()
	if err != nil {
		return HandleResult{}, fmt.Errorf("generate message id: %w", err)
	}
	topicSeq, err := s.Seqs.NextSeq(ctx, in.Topic)
	if err != nil {
		return HandleResult{}, fmt.Errorf("generate topic seq: %w", err)
	}
	in.ID = msgID
	in.TopicSeq = topicSeq
	if in.CreatedAt.IsZero() {
		in.CreatedAt = time.Now()
	}

	topicType := domain.ParseTopicType(in.Topic)
	// A group message may mention arbitrary user IDs supplied by the client.
	// Only actual group members may receive a mention notification or a
	// mention inbox copy; otherwise any member could leak the message content
	// to an outsider by @-mentioning them. Filter before the agent outbox so
	// non-member agent mentions cannot trigger a run either.
	var groupMembers []int64
	if topicType == domain.TopicTypeGroup {
		var mentionsErr error
		groupMembers, in.MentionedUserIDs, mentionsErr = s.groupMentions(ctx, &in)
		if mentionsErr != nil {
			return HandleResult{}, fmt.Errorf("load group membership: %w", mentionsErr)
		}
	}

	outbox, err := s.agentOutbox(ctx, &in)
	if err != nil {
		return HandleResult{}, err
	}

	var recipients []int64
	var duplicate bool
	result := HandleResult{IsGroup: topicType == domain.TopicTypeGroup}
	switch topicType {
	case domain.TopicTypeP2P:
		recipients, duplicate, err = s.Writer.SaveP2P(ctx, &in, outbox)
		if err != nil {
			s.observeIdempotencyConflict(err)
			return HandleResult{}, fmt.Errorf("save p2p message: %w", err)
		}
	case domain.TopicTypeGroup:
		duplicate, err = s.Writer.SaveGroup(ctx, &in, outbox)
		if err != nil {
			s.observeIdempotencyConflict(err)
			return HandleResult{}, fmt.Errorf("save group message: %w", err)
		}
		if len(in.MentionedUserIDs) > 0 {
			if err := s.Writer.SaveMentionInbox(ctx, &in, in.MentionedUserIDs); err != nil {
				s.observeIdempotencyConflict(err)
				return HandleResult{}, fmt.Errorf("save mention inbox: %w", err)
			}
		}
		// Reuse the membership snapshot already loaded for mention filtering.
		// Push delivery then does not need a second GetGroupMembers call on the
		// hot path, and delivery matches the persisted membership view.
		recipients = groupMembers
	case domain.TopicTypeSystem:
		recipients, duplicate, err = s.Writer.SaveSystem(ctx, &in)
		if err != nil {
			s.observeIdempotencyConflict(err)
			return HandleResult{}, fmt.Errorf("save system message: %w", err)
		}
	default:
		return HandleResult{}, fmt.Errorf("unknown topic type: %s", in.Topic)
	}

	// Attachment authorization is derived from the persisted message. Doing it
	// in the consumer (not the publish request) means a client disconnect after
	// Kafka acceptance cannot lose the topic share. Re-applying it on a
	// duplicate also repairs a share from an earlier partial attempt.
	if s.Attachments != nil {
		s.Attachments.ShareToTopic(ctx, in.SenderID, in.Type, in.Content, in.Topic)
	}

	// Persistence normalizes every duplicate to its canonical id/seq before
	// returning, so a replay may safely repair a summary that was lost between
	// persistence and enqueue. Duplicate=true suppresses the unread increment.
	s.upsertConversations(ctx, &in, recipients, topicType == domain.TopicTypeGroup, groupMembers, duplicate)

	if duplicate {
		if s.Metrics != nil {
			s.Metrics.IncMessagesDuplicate()
			s.Metrics.ObserveProcessingLatency(time.Since(start).Seconds())
		}
		result.Message = in
		result.RecipientIDs = recipients
		result.Duplicate = true
		result.ReceiptOnly = true
		return result, nil
	}

	if s.shouldBackupTopicSeq() && (in.TopicSeq <= 1 || in.TopicSeq%100 == 0) {
		if err := s.Writer.BackupTopicSeq(ctx, in.Topic, in.TopicSeq); err != nil {
			s.log().Warnf("backup topic seq failed: %v", err)
		}
	}
	if s.Metrics != nil {
		s.Metrics.IncMessagesProcessed()
		s.Metrics.ObserveProcessingLatency(time.Since(start).Seconds())
	}
	result.Message = in
	result.RecipientIDs = recipients
	return result, nil
}

// HandleIncomingGroupBatch persists several group messages for one topic with
// a single Mongo InsertMany. The caller must only pass messages with the same
// group topic; the keyed dispatcher guarantees that because it batches per
// Kafka key. Any condition that needs the transactional single-message path
// (an agent outbox event, a partial/duplicate write) returns an error so the
// consumer can fall back to HandleIncoming per message.
func (s *MessageService) HandleIncomingGroupBatch(ctx context.Context, ins []domain.Message) ([]HandleResult, error) {
	if len(ins) == 0 {
		return nil, nil
	}
	start := time.Now()
	if s.IDs == nil || s.Seqs == nil || s.Writer == nil {
		return nil, fmt.Errorf("message service dependencies unavailable")
	}
	topic := ins[0].Topic
	if domain.ParseTopicType(topic) != domain.TopicTypeGroup {
		return nil, fmt.Errorf("group batch requires a group topic, got %s", topic)
	}
	for i := range ins {
		if ins[i].Topic != topic {
			return nil, fmt.Errorf("group batch mixed topics: %s and %s", topic, ins[i].Topic)
		}
	}

	var members []int64
	if s.GroupMembers != nil {
		groupID, err := domain.ExtractGroupID(topic)
		if err != nil {
			return nil, fmt.Errorf("extract group id: %w", err)
		}
		members, err = s.GroupMembers.GetGroupMembers(ctx, groupID)
		if err != nil {
			return nil, fmt.Errorf("load group members: %w", err)
		}
	}

	seqs, err := s.Seqs.NextSeqBatch(ctx, topic, len(ins))
	if err != nil {
		return nil, fmt.Errorf("generate topic seq batch: %w", err)
	}
	if len(seqs) != len(ins) {
		return nil, fmt.Errorf("generate topic seq batch: got %d sequences for %d messages", len(seqs), len(ins))
	}
	msgs := make([]*domain.Message, len(ins))
	for i := range ins {
		msg := &ins[i]
		id, err := s.IDs.NextID()
		if err != nil {
			return nil, fmt.Errorf("generate message id: %w", err)
		}
		msg.ID = id
		msg.TopicSeq = seqs[i]
		if msg.CreatedAt.IsZero() {
			msg.CreatedAt = time.Now()
		}
		// A group message may mention arbitrary user IDs; only members may
		// receive the mention. Filter before the agent outbox check so a
		// non-member mention cannot trigger a run.
		if s.GroupMembers != nil {
			msg.MentionedUserIDs = filterMentions(members, msg.MentionedUserIDs)
		}
		outbox, err := s.agentOutbox(ctx, msg)
		if err != nil {
			return nil, err
		}
		if outbox != nil {
			// Keep the message+outbox transaction semantics; the consumer
			// falls back to per-message HandleIncoming.
			return nil, fmt.Errorf("group batch contains an agent trigger")
		}
		msgs[i] = msg
	}

	inserted, duplicate, saveErr := s.Writer.SaveGroupBatch(ctx, msgs)
	insertedSet := make(map[int]struct{}, len(inserted))
	for _, idx := range inserted {
		if idx >= 0 && idx < len(msgs) {
			insertedSet[idx] = struct{}{}
		}
	}
	if duplicate && len(insertedSet) != 0 {
		return nil, fmt.Errorf("group batch reported duplicate with inserted rows")
	}
	// A partial write is not a duplicate-only batch: storage returns the
	// indexes that were actually inserted together with the failure. Fan those
	// rows out now; returning immediately would make the Kafka retry see them
	// as duplicates and suppress live delivery forever.
	partial := saveErr != nil
	if partial && len(insertedSet) == 0 {
		return nil, fmt.Errorf("save group message batch: %w", saveErr)
	}
	if !partial && !duplicate && len(insertedSet) == 0 {
		return nil, fmt.Errorf("group batch was not inserted")
	}

	// Fold the whole batch into one summary update when it is fully accounted
	// for. On a partial write only the committed subset may advance summary
	// cursors/unread; failed rows are retried individually by the consumer.
	indexes := make([]int, 0, len(msgs))
	if partial {
		indexes = append(indexes, inserted...)
	} else {
		for i := range msgs {
			indexes = append(indexes, i)
		}
	}
	conversationBatch := ConversationBatchUpdate{
		Messages:     make([]domain.Message, 0, len(indexes)),
		Inserted:     make([]bool, 0, len(indexes)),
		RecipientIDs: members,
		IsGroup:      true,
		GroupMembers: members,
	}
	for _, i := range indexes {
		if i < 0 || i >= len(msgs) {
			continue
		}
		msg := msgs[i]
		_, isNew := insertedSet[i]
		conversationBatch.Messages = append(conversationBatch.Messages, *msg)
		conversationBatch.Inserted = append(conversationBatch.Inserted, isNew)
	}
	// Membership is already resolved above, so the coalescer does not rebuild
	// the same recipient set for every message in the batch. Enqueue before
	// the best-effort mention writes: the messages are already durable, and a
	// retry of this batch is marked duplicate so it cannot double-count unread.
	s.upsertConversationsBatch(ctx, conversationBatch)

	results := make([]HandleResult, 0, len(indexes))
	var sideErr error
	for _, i := range indexes {
		if i < 0 || i >= len(msgs) {
			continue
		}
		msg := msgs[i]
		_, isNew := insertedSet[i]
		// Duplicates are canonicalized in storage. Re-running the idempotent
		// side effects repairs a share/mention/summary lost between the
		// original insert and its enqueue; the batch's Inserted flag suppresses
		// the unread increment.
		if s.Attachments != nil {
			s.Attachments.ShareToTopic(ctx, msg.SenderID, msg.Type, msg.Content, msg.Topic)
		}
		if len(msg.MentionedUserIDs) > 0 {
			if err := s.Writer.SaveMentionInbox(ctx, msg, msg.MentionedUserIDs); err != nil {
				// The message itself is durable and still needs live fan-out.
				// Report the mention failure so the batch is retried; the retry
				// sees the message as a duplicate and only repairs the mention.
				sideErr = errors.Join(sideErr, fmt.Errorf("save mention inbox: %w", err))
			}
		}
		if isNew {
			if s.shouldBackupTopicSeq() && (msg.TopicSeq <= 1 || msg.TopicSeq%100 == 0) {
				if err := s.Writer.BackupTopicSeq(ctx, msg.Topic, msg.TopicSeq); err != nil {
					s.log().Warnf("backup topic seq failed: %v", err)
				}
			}
			if s.Metrics != nil {
				s.Metrics.IncMessagesConsumed()
				s.Metrics.IncMessagesProcessed()
				s.Metrics.ObserveProcessingLatency(time.Since(start).Seconds())
			}
			results = append(results, HandleResult{Message: *msg, RecipientIDs: members, IsGroup: true})
			continue
		}
		if s.Metrics != nil {
			s.Metrics.IncMessagesDuplicate()
			s.Metrics.ObserveProcessingLatency(time.Since(start).Seconds())
		}
		results = append(results, HandleResult{Message: *msg, RecipientIDs: members, IsGroup: true, Duplicate: true, ReceiptOnly: true})
	}
	if partial {
		return results, errors.Join(fmt.Errorf("save group message batch: %w", saveErr), sideErr)
	}
	if sideErr != nil {
		return results, sideErr
	}
	return results, nil
}

// agentOutbox decides whether this message can trigger an agent and builds the
// transactional outbox row with the shared messaging event contract.
func (s *MessageService) agentOutbox(ctx context.Context, msg *domain.Message) (*domain.OutboxEvent, error) {
	if !s.AgentEvents {
		return nil, nil
	}
	// A group message with no mention cannot target an agent. Check this before
	// the bot-index readiness gate so a not-ready index does not put every
	// ordinary group message on the transactional agent-outbox path.
	if domain.ParseTopicType(msg.Topic) == domain.TopicTypeGroup && len(msg.MentionedUserIDs) == 0 {
		return nil, nil
	}
	if s.Bots == nil {
		// Agent events are enabled without a bot directory. Treat every message
		// as non-triggering rather than turning all P2P traffic into agent runs.
		return nil, nil
	}
	if !s.Bots.Ready() {
		// A cold/failed bot index must not turn every P2P message into an
		// agent outbox row. Agent triggers are best-effort until the index
		// is ready; the next matching message will be classified correctly.
		return nil, nil
	}
	trigger, err := s.messageCanTriggerAgent(ctx, msg)
	if err != nil {
		s.log().Warnf("bot lookup failed (topic=%s): %v", msg.Topic, err)
		trigger = true // fail open; the agent worker still re-checks authorization
	}
	if !trigger {
		return nil, nil
	}
	ev := messaging.NewMessageEvent(msg.ID, msg.Topic, msg.SenderID, int32(msg.Type), msg.Timestamp, msg.MentionedUserIDs, msg.ClientMsgID)
	ev.TopicSeq = msg.TopicSeq
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		ev.TraceParent = fmt.Sprintf("00-%s-%s-%s", sc.TraceID(), sc.SpanID(), sc.TraceFlags())
	}
	payload, err := ev.Marshal()
	if err != nil {
		return nil, fmt.Errorf("marshal agent event: %w", err)
	}
	return &domain.OutboxEvent{
		EventID: ev.EventID, MsgID: msg.ID, Topic: msg.Topic, TopicSeq: msg.TopicSeq,
		Payload: payload, Status: domain.OutboxPending, NextAttemptAt: time.Now(), CreatedAt: time.Now(),
	}, nil
}

func (s *MessageService) messageCanTriggerAgent(ctx context.Context, msg *domain.Message) (bool, error) {
	switch domain.ParseTopicType(msg.Topic) {
	case domain.TopicTypeP2P:
		uid1, uid2, err := domain.ExtractUserIDsFromP2PTopic(msg.Topic)
		if err != nil {
			return false, nil
		}
		peer := uid1
		if msg.SenderID == uid1 {
			peer = uid2
		} else if msg.SenderID != uid2 {
			return false, nil
		}
		senderBot, err := s.Bots.IsBot(ctx, msg.SenderID)
		if err != nil {
			return false, err
		}
		if senderBot {
			return false, nil
		}
		return s.Bots.IsBot(ctx, peer)
	case domain.TopicTypeGroup:
		return s.Bots.AnyBot(ctx, msg.MentionedUserIDs)
	default:
		return false, nil
	}
}

func (s *MessageService) upsertConversations(ctx context.Context, msg *domain.Message, recipientIDs []int64, isGroup bool, groupMembers []int64, duplicate bool) {
	if s.ConversationQueue != nil {
		s.ConversationQueue.Enqueue(ConversationUpdate{
			Message: *msg, RecipientIDs: recipientIDs, IsGroup: isGroup, GroupMembers: groupMembers, Duplicate: duplicate,
		})
		return
	}
	if s.Conversations == nil || duplicate {
		return
	}
	var userIDs []int64
	if isGroup {
		userIDs = append(userIDs, groupMembers...)
		// The sender may have left the group after publishing; keep their own
		// conversation summary consistent as well.
		userIDs = append(userIDs, msg.SenderID)
	} else {
		userIDs = append(userIDs, msg.SenderID)
		userIDs = append(userIDs, recipientIDs...)
	}
	if err := s.Conversations.UpsertConversations(ctx, userIDs, msg, msg.TopicSeq); err != nil {
		s.log().Warnf("upsert conversations failed: topic=%s users=%d err=%v", msg.Topic, len(userIDs), err)
	}
}

// upsertConversationsBatch enqueues one coalesced update for a persisted group
// batch. The synchronous fallback (tests/simple embedders) has no per-topic
// pending entry, so it replays the new messages one by one; duplicates are
// skipped exactly like the single-message fallback.
func (s *MessageService) upsertConversationsBatch(ctx context.Context, update ConversationBatchUpdate) {
	if len(update.Messages) == 0 {
		return
	}
	if s.ConversationQueue != nil {
		s.ConversationQueue.EnqueueBatch(update)
		return
	}
	if s.Conversations == nil {
		return
	}
	allNew := len(update.Inserted) != len(update.Messages)
	for i := range update.Messages {
		if !allNew && !update.Inserted[i] {
			continue
		}
		msg := &update.Messages[i]
		var userIDs []int64
		if update.IsGroup {
			userIDs = append(userIDs, update.GroupMembers...)
			userIDs = append(userIDs, msg.SenderID)
		} else {
			userIDs = append(userIDs, msg.SenderID)
			userIDs = append(userIDs, update.RecipientIDs...)
		}
		if err := s.Conversations.UpsertConversations(ctx, userIDs, msg, msg.TopicSeq); err != nil {
			s.log().Warnf("upsert conversations failed: topic=%s users=%d err=%v", msg.Topic, len(userIDs), err)
		}
	}
}

// groupMentions fetches the current member list once and filters mentions to
// members. It fails closed: if membership cannot be resolved, no mention
// notification is delivered. The returned member list is reused by the
// conversation fan-out so a group message triggers only one membership read.
func (s *MessageService) groupMentions(ctx context.Context, msg *domain.Message) ([]int64, []int64, error) {
	groupID, err := domain.ExtractGroupID(msg.Topic)
	if err != nil {
		return nil, nil, fmt.Errorf("extract group id for mention filtering: %w", err)
	}
	if s.GroupMembers == nil {
		// Tests and simple embedders may not provide a membership reader. The
		// production msgworker always wires one; without it we cannot verify
		// mentions, so preserve the legacy pass-through instead of silently
		// dropping notifications.
		return nil, msg.MentionedUserIDs, nil
	}
	members, err := s.GroupMembers.GetGroupMembers(ctx, groupID)
	if err != nil {
		return nil, nil, fmt.Errorf("get group members for mention filtering: %w", err)
	}
	return members, filterMentions(members, msg.MentionedUserIDs), nil
}

type mediaContentPayload struct {
	FileID string `json:"file_id"`
	URL    string `json:"url"`
	Name   string `json:"name"`
	Mime   string `json:"mime"`
	Size   int64  `json:"size"`
}

// validateMediaContent enforces the JSON media contract before Kafka accepts a
// message. Without it a client can push an invalid image/file payload that
// every recipient fails to render, and a malformed file_id could become a path
// or query fragment in clients.
func validateMediaContent(content []byte) error {
	if len(bytes.TrimSpace(content)) == 0 {
		return fmt.Errorf("%w: image/file content is required", ErrInvalidMessageContent)
	}
	var media mediaContentPayload
	decoder := json.NewDecoder(bytes.NewReader(content))
	if err := decoder.Decode(&media); err != nil {
		return fmt.Errorf("%w: media content must be a JSON object", ErrInvalidMessageContent)
	}
	fileID := strings.TrimSpace(media.FileID)
	rawURL := strings.TrimSpace(media.URL)
	if fileID == "" && rawURL == "" {
		return fmt.Errorf("%w: file_id or url is required", ErrInvalidMessageContent)
	}
	if fileID != "" {
		if len(fileID) > 128 || strings.ContainsAny(fileID, "/?#\\\x00\r\n\t ") {
			return fmt.Errorf("%w: invalid file_id", ErrInvalidMessageContent)
		}
	}
	if rawURL != "" {
		if strings.HasPrefix(rawURL, "/") {
			return nil
		}
		parsed, err := url.Parse(rawURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("%w: url must be http(s) or an absolute server path", ErrInvalidMessageContent)
		}
	}
	return nil
}

// filterMentions keeps only IDs present in members, preserving order and
// removing duplicates.
func filterMentions(members, mentioned []int64) []int64 {
	if len(mentioned) == 0 {
		return nil
	}
	memberSet := make(map[int64]struct{}, len(members))
	for _, id := range members {
		if id > 0 {
			memberSet[id] = struct{}{}
		}
	}
	out := make([]int64, 0, len(mentioned))
	seen := make(map[int64]struct{}, len(mentioned))
	for _, id := range mentioned {
		if id <= 0 {
			continue
		}
		if _, ok := memberSet[id]; !ok {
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
