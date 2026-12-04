package app

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"

	"github.com/go-kratos/kratos/v2/log"
)

// PullRequest describes the two pull modes supported by the protocol.
type PullRequest struct {
	UserID  int64
	Topic   string
	LastSeq uint64
	EndSeq  uint64
	Limit   int
	// Forward forces incremental mode even when LastSeq is zero. Without it
	// both zero means "latest backward history page".
	Forward bool
}

// PullResult is the transport-neutral result of a pull.
type PullResult struct {
	Messages []domain.InboxMessage
	HasMore  bool
	NextSeq  uint64
}

// QueryService owns the authorized read side of the IM bounded context.
type QueryService struct {
	Reader        MessageReader
	Search        SearchIndex
	Authorizer    TopicAuthorizer
	Conversations ConversationRepository
	// MemberChecker is the durable group-membership fallback. OpenFGA remains
	// the primary ACL, but a failed revoke must not leave a removed member
	// able to pull the group's history.
	MemberChecker GroupMembershipChecker
	// Bots optionally recognizes bot identities. A mentioned bot is not a
	// durable group member, so membership is allowed only after OpenFGA granted
	// topic access and the reader identity is confirmed to be a bot.
	Bots interface {
		IsBotUser(ctx context.Context, userID int64) (bool, error)
	}
	Log *log.Helper
}

func (s *QueryService) log() *log.Helper {
	if s.Log != nil {
		return s.Log
	}
	return log.NewHelper(log.DefaultLogger)
}

func (s *QueryService) authorize(ctx context.Context, userID int64, topic string) (string, error) {
	if userID <= 0 {
		return "", ErrAuthRequired
	}
	normalized, err := domain.NormalizeTopic(topic)
	if err != nil {
		return "", ErrInvalidTopic
	}
	if err := validateTopicBounds(normalized); err != nil {
		return "", err
	}
	if allowed, handled := domain.AuthorizeTopicDirect(userID, normalized); handled {
		if !allowed {
			return "", ErrTopicDenied
		}
		return normalized, nil
	}
	if s.Authorizer == nil {
		return "", fmt.Errorf("%w: authorizer unavailable", ErrAuthzUnavailable)
	}
	if err := s.Authorizer.CanAccessTopic(ctx, userID, normalized); err != nil {
		return "", mapAuthzError(s.Authorizer, err)
	}
	// Authorizer caches positive checks and its revoke can fail independently
	// of PostgreSQL. Re-check durable membership for group reads so a removed
	// member cannot keep pulling messages until the ACL write is repaired.
	if domain.ParseTopicType(normalized) == domain.TopicTypeGroup {
		groupID, err := domain.ExtractGroupID(normalized)
		if err != nil {
			return "", ErrInvalidTopic
		}
		if s.MemberChecker == nil {
			return "", fmt.Errorf("%w: durable group membership checker not configured", ErrAuthzUnavailable)
		}
		member, err := s.MemberChecker.IsGroupMember(ctx, groupID, userID)
		if err != nil {
			return "", fmt.Errorf("%w: %v", ErrAuthzUnavailable, err)
		}
		if !member {
			if s.Bots == nil {
				return "", ErrTopicDenied
			}
			isBot, berr := s.Bots.IsBotUser(ctx, userID)
			if berr != nil {
				return "", fmt.Errorf("%w: %v", ErrAuthzUnavailable, berr)
			}
			if !isBot {
				return "", ErrTopicDenied
			}
		}
	}
	return normalized, nil
}

// Pull returns a forward incremental page or a backward history page.
func (s *QueryService) Pull(ctx context.Context, req PullRequest) (PullResult, error) {
	if s.Reader == nil {
		return PullResult{}, errors.New("message reader unavailable")
	}
	topic, err := s.authorize(ctx, req.UserID, req.Topic)
	if err != nil {
		return PullResult{}, err
	}
	limit := req.Limit
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	topicType := domain.ParseTopicType(topic)
	backward := !req.Forward && (req.EndSeq > 0 || req.LastSeq == 0)

	var messages []domain.InboxMessage
	var hasMore bool
	if backward {
		messages, hasMore, err = s.Reader.GetHistoryMessages(ctx, req.UserID, topic, req.EndSeq, limit)
		if err != nil {
			return PullResult{}, err
		}
	} else {
		switch topicType {
		case domain.TopicTypeP2P, domain.TopicTypeSystem:
			messages, err = s.Reader.GetOfflineMessages(ctx, req.UserID, topic, req.LastSeq, limit)
			if err != nil {
				return PullResult{}, err
			}
			hasMore = len(messages) >= limit
		case domain.TopicTypeGroup:
			groupMsgs, err := s.Reader.GetGroupMessages(ctx, topic, req.LastSeq, limit)
			if err != nil {
				return PullResult{}, err
			}
			mentionMsgs, err := s.Reader.GetMentionMessages(ctx, req.UserID, topic, req.LastSeq, limit)
			if err != nil {
				s.log().Warnf("get mention messages failed: user_id=%d topic=%s err=%v", req.UserID, topic, err)
				mentionMsgs = nil
			}
			messages = mergeGroupMessages(req.UserID, groupMsgs, mentionMsgs)
			if len(messages) > limit {
				messages = messages[:limit]
			}
			hasMore = len(messages) >= limit
		default:
			return PullResult{}, ErrInvalidTopic
		}
	}

	var nextSeq uint64
	if len(messages) > 0 {
		if backward {
			nextSeq = messages[0].TopicSeq
		} else {
			nextSeq = messages[len(messages)-1].TopicSeq + 1
		}
	}
	return PullResult{Messages: messages, HasMore: hasMore, NextSeq: nextSeq}, nil
}

func mergeGroupMessages(userID int64, groupMsgs []domain.Message, mentions []domain.MentionMessage) []domain.InboxMessage {
	merged := make(map[uint64]domain.InboxMessage, len(groupMsgs)+len(mentions))
	for _, msg := range groupMsgs {
		merged[msg.TopicSeq] = domain.InboxMessage{Message: msg, UserID: userID}
	}
	for _, mention := range mentions {
		if _, exists := merged[mention.TopicSeq]; !exists {
			merged[mention.TopicSeq] = domain.InboxMessage{Message: mention.Message, UserID: userID, Read: mention.Read, DeliveredAt: mention.DeliveredAt}
		}
	}
	out := make([]domain.InboxMessage, 0, len(merged))
	for _, msg := range merged {
		out = append(out, msg)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TopicSeq < out[j].TopicSeq })
	return out
}

// RecentMessages returns a bounded recent window for agent tools.
func (s *QueryService) RecentMessages(ctx context.Context, userID int64, topic string, limit int) ([]domain.InboxMessage, error) {
	topic, err := s.authorize(ctx, userID, topic)
	if err != nil {
		return nil, err
	}
	return s.Reader.GetRecentMessages(ctx, userID, topic, limit)
}

// SearchMessages performs an authorized keyword search inside one topic.
// Topic is mandatory: cross-conversation search is intentionally deferred.
func (s *QueryService) SearchMessages(ctx context.Context, userID int64, topic, query string, filter domain.SearchFilter, limit, offset int) ([]domain.SearchHit, bool, error) {
	if userID <= 0 {
		return nil, false, ErrAuthRequired
	}
	if s.Search == nil {
		return nil, false, ErrSearchUnavailable
	}
	query = strings.TrimSpace(query)
	if query == "" && !filter.HasFile {
		return nil, false, ErrInvalidSearchQuery
	}
	topic, err := s.authorize(ctx, userID, topic)
	if err != nil {
		return nil, false, err
	}
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	if offset < 0 || offset > 1000 {
		offset = 0
	}
	return s.Search.Search(ctx, topic, query, filter, limit, offset)
}

// TopicMaxSeq returns the highest durable topic sequence for an authorized
// user. Read receipts with an omitted cursor use it so the peer receives the
// resolved position rather than 0.
func (s *QueryService) TopicMaxSeq(ctx context.Context, userID int64, topic string) (uint64, error) {
	normalized, err := s.authorize(ctx, userID, topic)
	if err != nil {
		return 0, err
	}
	return s.Reader.GetTopicMaxSeq(ctx, normalized)
}

// MessageForUser loads one message after authorization.
func (s *QueryService) MessageForUser(ctx context.Context, userID int64, topic string, msgID int64) (domain.InboxMessage, error) {
	topic, err := s.authorize(ctx, userID, topic)
	if err != nil {
		return domain.InboxMessage{}, err
	}
	return s.Reader.GetMessageForUser(ctx, userID, topic, msgID)
}

// MessageByClientID loads one message by its sender idempotency key after
// authorization. It is used by bot send receipts.
// MessageForUserBySeq loads one message by canonical topic sequence after
// authorization. Gateway ACKs use it so the client never has to send a 64-bit
// Snowflake ID through JavaScript.
func (s *QueryService) MessageForUserBySeq(ctx context.Context, userID int64, topic string, topicSeq uint64) (domain.InboxMessage, error) {
	topic, err := s.authorize(ctx, userID, topic)
	if err != nil {
		return domain.InboxMessage{}, err
	}
	return s.Reader.GetMessageForUserBySeq(ctx, userID, topic, topicSeq)
}

func (s *QueryService) MessageByClientID(ctx context.Context, userID int64, topic, clientMsgID string) (domain.InboxMessage, error) {
	topic, err := s.authorize(ctx, userID, topic)
	if err != nil {
		return domain.InboxMessage{}, err
	}
	return s.Reader.GetMessageByClientID(ctx, userID, topic, clientMsgID)
}

// MessageHistory returns an authorized backward page for bot history APIs.
func (s *QueryService) MessageHistory(ctx context.Context, userID int64, topic string, limit int, beforeSeq uint64) ([]domain.InboxMessage, error) {
	result, err := s.Pull(ctx, PullRequest{
		UserID: userID, Topic: topic, EndSeq: beforeSeq, Limit: limit,
	})
	if err != nil {
		return nil, err
	}
	return result.Messages, nil
}

// Recall removes a message within the configured window.
func (s *QueryService) Recall(ctx context.Context, userID int64, topic string, topicSeq uint64, msgID int64, window time.Duration) error {
	topic, err := s.authorize(ctx, userID, topic)
	if err != nil {
		return err
	}
	return s.Reader.RecallMessage(ctx, topic, topicSeq, msgID, userID, window)
}

// AckDelivery records a client delivery acknowledgement.
func (s *QueryService) AckDelivery(ctx context.Context, userID int64, topic string, topicSeq uint64) error {
	if userID <= 0 {
		return ErrAuthRequired
	}
	normalized, err := domain.NormalizeTopic(topic)
	if err != nil {
		return ErrInvalidTopic
	}
	return s.Reader.UpdateDeliveryStatus(ctx, userID, normalized, topicSeq)
}

// MarkRead updates the per-topic read position. The conversation unread badge
// is decremented by the number of messages actually covered by the new cursor,
// not by the sequence delta: the allocator leaves gaps, so seq subtraction
// would mark unrelated future messages as read. The cursor advance is a CAS
// loop so a concurrently flushed message cannot be lost from the badge.
func (s *QueryService) MarkRead(ctx context.Context, userID int64, topic string, upToSeq uint64) error {
	if userID <= 0 {
		return ErrAuthRequired
	}
	normalized, err := domain.NormalizeTopic(topic)
	if err != nil {
		return ErrInvalidTopic
	}
	// Read receipts are user-authored writes. Authorize the topic before
	// touching read flags or the conversation counter; P2P/system topics are
	// checked locally and group topics use the shared authorizer.
	if _, err := s.authorize(ctx, userID, normalized); err != nil {
		return err
	}
	if s.Reader == nil {
		return errors.New("message reader unavailable")
	}
	if upToSeq == 0 {
		// An omitted cursor means "everything currently durable". Resolve it
		// against the actual message rows, not the coarse backup watermark.
		upToSeq, err = s.Reader.GetTopicMaxSeq(ctx, normalized)
		if err != nil {
			return fmt.Errorf("resolve topic max seq: %w", err)
		}
		if upToSeq == 0 {
			return nil
		}
	}
	if s.Conversations == nil {
		return s.Reader.UpdateReadStatus(ctx, userID, normalized, upToSeq)
	}
	switch domain.ParseTopicType(normalized) {
	case domain.TopicTypeP2P, domain.TopicTypeGroup:
	default:
		// System topics do not have conversation summaries; only their inbox
		// read flags need updating.
		return s.Reader.UpdateReadStatus(ctx, userID, normalized, upToSeq)
	}

	// Count unread before writing the Mongo read flags: the inbox counter
	// treats read=true rows as already consumed, so reversing the order would
	// always count zero for P2P/system.
	const maxAttempts = 5
	for attempt := 0; attempt < maxAttempts; attempt++ {
		lastRead, err := s.Conversations.ReadCursor(ctx, userID, normalized)
		if err != nil {
			return fmt.Errorf("read conversation cursor: %w", err)
		}
		if upToSeq <= lastRead {
			// Duplicate/out-of-order receipt: the watermark must never move
			// backwards. Run the repair path so a stale unread counter left by
			// an old send-side cursor advance can still be cleared; the Mongo
			// read flags may also need repair.
			if err := s.Conversations.MarkRead(ctx, userID, normalized, upToSeq); err != nil {
				return fmt.Errorf("repair conversation unread: %w", err)
			}
			return s.Reader.UpdateReadStatus(ctx, userID, normalized, upToSeq)
		}
		marked, err := s.Reader.CountUnreadMessages(ctx, userID, normalized, lastRead, upToSeq)
		if err != nil {
			return fmt.Errorf("count unread messages: %w", err)
		}
		advanced, err := s.Conversations.AdvanceRead(ctx, userID, normalized, lastRead, upToSeq, marked)
		if err != nil {
			return fmt.Errorf("advance conversation read position: %w", err)
		}
		if advanced {
			return s.Reader.UpdateReadStatus(ctx, userID, normalized, upToSeq)
		}
	}
	return fmt.Errorf("advance conversation read position: cursor changed after %d attempts", maxAttempts)
}

// MessageSender resolves the sender for a delivery/read receipt.
func (s *QueryService) MessageSender(ctx context.Context, topic string, topicSeq uint64) (int64, error) {
	if normalized, err := domain.NormalizeTopic(topic); err == nil {
		topic = normalized
	}
	return s.Reader.GetMessageSender(ctx, topic, topicSeq)
}

// GetUserPresence is intentionally not part of this service; presence is a
// gateway/session concern.
