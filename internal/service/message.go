package service

import (
	"context"
	"errors"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/authn"
	"github.com/fyerfyer/nonoka-im/internal/im/app"
	"github.com/fyerfyer/nonoka-im/internal/im/domain"

	kerrors "github.com/go-kratos/kratos/v2/errors"
	"github.com/go-kratos/kratos/v2/log"
	jwtMiddleware "github.com/go-kratos/kratos/v2/middleware/auth/jwt"
	jwt5 "github.com/golang-jwt/jwt/v5"
)

// MessageService exposes the HTTP message fallback. All business logic lives
// in internal/im/app so the WebSocket gateway and HTTP API cannot drift.
type MessageService struct {
	v1.UnimplementedMessageServiceServer

	sender *app.MessageService
	query  *app.QueryService
	log    *log.Helper
}

func NewMessageService(sender *app.MessageService, query *app.QueryService, logger log.Logger) *MessageService {
	return &MessageService{sender: sender, query: query, log: log.NewHelper(logger)}
}

func (s *MessageService) SendMessage(ctx context.Context, req *v1.SendMessageRequest) (*v1.SendMessageReply, error) {
	if req.Topic == "" {
		return nil, kerrors.BadRequest("TOPIC_REQUIRED", "topic is required")
	}
	if req.ClientMsgId == "" {
		return nil, kerrors.BadRequest("CLIENT_MSG_ID_REQUIRED", "client_msg_id is required")
	}
	userID := extractUserIDFromContext(ctx)
	result, err := s.sender.Send(ctx, app.SendRequest{
		ActorID: userID, Topic: req.Topic, Type: domain.MessageType(req.MsgType),
		Content: req.Content, ClientMsgID: req.ClientMsgId, MentionedIDs: req.MentionedUserIds,
		AllowServerTypes: isAgentBotContext(ctx),
	})
	if err != nil {
		return nil, messageError(err)
	}
	return &v1.SendMessageReply{ClientMsgId: result.ClientMsgID, Timestamp: result.Timestamp}, nil
}

func (s *MessageService) GetMessageByClientID(ctx context.Context, req *v1.GetMessageByClientIDRequest) (*v1.SendMessageReply, error) {
	if req.GetTopic() == "" {
		return nil, kerrors.BadRequest("TOPIC_REQUIRED", "topic is required")
	}
	if req.GetClientMsgId() == "" {
		return nil, kerrors.BadRequest("CLIENT_MSG_ID_REQUIRED", "client_msg_id is required")
	}
	msg, err := s.query.MessageByClientID(ctx, extractUserIDFromContext(ctx), req.GetTopic(), req.GetClientMsgId())
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrNotFound):
			return nil, kerrors.NotFound("MESSAGE_NOT_FOUND", "message not found")
		case errors.Is(err, app.ErrAuthRequired):
			return nil, kerrors.Unauthorized("AUTH_REQUIRED", "authentication required")
		case errors.Is(err, app.ErrTopicDenied), errors.Is(err, app.ErrInvalidTopic):
			return nil, kerrors.Forbidden("FORBIDDEN", "topic access denied")
		case errors.Is(err, app.ErrAuthzUnavailable):
			return nil, kerrors.ServiceUnavailable("AUTHZ_UNAVAILABLE", "authorization temporarily unavailable")
		case errors.Is(err, app.ErrIdempotencyConflict):
			return nil, kerrors.Conflict("CLIENT_MSG_ID_CONFLICT", "client_msg_id conflicts with an existing message")
		default:
			s.log.Warnf("get message by client id failed: user_id=%d topic=%s err=%v",
				extractUserIDFromContext(ctx), req.GetTopic(), err)
			return nil, kerrors.InternalServer("MESSAGE_LOOKUP_FAILED", "failed to load message")
		}
	}
	return &v1.SendMessageReply{
		ClientMsgId: msg.ClientMsgID,
		MsgId:       msg.ID,
		TopicSeq:    msg.TopicSeq,
		Timestamp:   msg.Timestamp,
	}, nil
}

func (s *MessageService) PullMessages(ctx context.Context, req *v1.PullRequest) (*v1.PullReply, error) {
	if req.Topic == "" {
		return &v1.PullReply{}, nil
	}
	result, err := s.query.Pull(ctx, app.PullRequest{
		UserID: extractUserIDFromContext(ctx), Topic: req.Topic,
		LastSeq: req.LastSeq, EndSeq: req.EndSeq, Limit: int(req.Limit),
		Forward: req.GetForward(),
	})
	if err != nil {
		if errors.Is(err, app.ErrAuthRequired) {
			return nil, kerrors.Unauthorized("AUTH_REQUIRED", "authentication required")
		}
		if errors.Is(err, app.ErrTopicDenied) || errors.Is(err, app.ErrInvalidTopic) {
			return nil, kerrors.Forbidden("FORBIDDEN", "topic access denied")
		}
		if errors.Is(err, app.ErrAuthzUnavailable) {
			return nil, kerrors.ServiceUnavailable("AUTHZ_UNAVAILABLE", "authorization temporarily unavailable")
		}
		s.log.Warnf("pull messages failed: user_id=%d topic=%s err=%v", extractUserIDFromContext(ctx), req.Topic, err)
		return nil, kerrors.InternalServer("PULL_FAILED", "failed to fetch messages")
	}
	messages := make([]*v1.PullMessage, len(result.Messages))
	for i, msg := range result.Messages {
		messages[i] = &v1.PullMessage{
			MsgId: msg.ID, Topic: msg.Topic, SenderId: msg.SenderID, MsgType: int32(msg.Type),
			Content: msg.Content, Timestamp: msg.Timestamp, TopicSeq: msg.TopicSeq,
			ClientMsgId: msg.ClientMsgID, Recalled: msg.Recalled,
		}
	}
	return &v1.PullReply{Messages: messages, HasMore: result.HasMore, NextSeq: result.NextSeq}, nil
}

func (s *MessageService) SearchMessages(ctx context.Context, req *v1.SearchMessagesRequest) (*v1.SearchMessagesReply, error) {
	if req.Topic == "" {
		return nil, kerrors.BadRequest("TOPIC_REQUIRED", "topic is required for search")
	}
	hits, hasMore, err := s.query.SearchMessages(ctx, extractUserIDFromContext(ctx), req.Topic, req.Query, domain.SearchFilter{
		SenderID: req.SenderId, Since: req.Since, Until: req.Until, HasFile: req.HasFile,
	}, int(req.Limit), int(req.Offset))
	if err != nil {
		switch {
		case errors.Is(err, app.ErrSearchUnavailable):
			return nil, kerrors.ServiceUnavailable("SEARCH_UNAVAILABLE", "search is not configured")
		case errors.Is(err, app.ErrInvalidSearchQuery):
			return nil, kerrors.BadRequest("INVALID_SEARCH_QUERY", "query or has_file filter is required")
		case errors.Is(err, app.ErrTopicDenied), errors.Is(err, app.ErrInvalidTopic):
			return nil, kerrors.Forbidden("FORBIDDEN", "topic access denied")
		case errors.Is(err, app.ErrAuthzUnavailable):
			return nil, kerrors.ServiceUnavailable("AUTHZ_UNAVAILABLE", "authorization temporarily unavailable")
		case errors.Is(err, app.ErrAuthRequired):
			return nil, kerrors.Unauthorized("AUTH_REQUIRED", "authentication required")
		default:
			s.log.Warnf("search messages failed: user_id=%d topic=%s err=%v", extractUserIDFromContext(ctx), req.Topic, err)
			return nil, kerrors.InternalServer("SEARCH_FAILED", "search failed")
		}
	}
	messages := make([]*v1.SearchMessage, 0, len(hits))
	for _, hit := range hits {
		messages = append(messages, &v1.SearchMessage{
			MsgId: hit.MsgID, Topic: hit.Topic, TopicSeq: hit.TopicSeq, SenderId: hit.SenderID,
			Timestamp: hit.Timestamp, MsgType: hit.MsgType, HasFile: hit.HasFile, Snippet: hit.Snippet,
		})
	}
	return &v1.SearchMessagesReply{Messages: messages, HasMore: hasMore}, nil
}

func messageError(err error) error {
	switch {
	case errors.Is(err, app.ErrAuthRequired):
		return kerrors.Unauthorized("AUTH_REQUIRED", "authentication required")
	case errors.Is(err, app.ErrClientMsgIDReq):
		return kerrors.BadRequest("CLIENT_MSG_ID_REQUIRED", "client_msg_id is required")
	case errors.Is(err, app.ErrInvalidTopic):
		return kerrors.BadRequest("INVALID_TOPIC", "invalid topic")
	case errors.Is(err, app.ErrTopicDenied):
		return kerrors.Forbidden("FORBIDDEN", "topic access denied")
	case errors.Is(err, app.ErrAuthzUnavailable):
		return kerrors.ServiceUnavailable("AUTHZ_UNAVAILABLE", "authorization temporarily unavailable")
	case errors.Is(err, app.ErrMessageTooLarge):
		return kerrors.BadRequest("MESSAGE_TOO_LARGE", "message too large")
	case errors.Is(err, app.ErrTooManyMentions):
		return kerrors.BadRequest("TOO_MANY_MENTIONS", "too many mentioned users")
	case errors.Is(err, app.ErrUnsupportedMessageType):
		return kerrors.BadRequest("UNSUPPORTED_MESSAGE_TYPE", "message type is not accepted from clients")
	case errors.Is(err, app.ErrInvalidMessageContent):
		return kerrors.BadRequest("INVALID_MESSAGE_CONTENT", "invalid media message content")
	case errors.Is(err, app.ErrDeliveryFailed):
		return kerrors.InternalServer("DELIVERY_FAILED", "message delivery failed")
	case errors.Is(err, app.ErrIdempotencyConflict):
		return kerrors.Conflict("CLIENT_MSG_ID_CONFLICT", "client_msg_id conflicts with an existing message")
	default:
		return kerrors.InternalServer("INTERNAL", err.Error())
	}
}

// isAgentBotContext reports whether the request is authenticated with the
// short-lived Agent bot credential. Only that trusted path may emit
// platform-only message types such as approval cards.
func isAgentBotContext(ctx context.Context) bool {
	claims, ok := jwtMiddleware.FromContext(ctx)
	if !ok {
		return false
	}
	mapped, ok := claims.(jwt5.MapClaims)
	if !ok {
		return false
	}
	scope, _ := mapped["scope"].(string)
	return scope == "agent:send"
}

// extractUserIDFromContext extracts user_id from JWT claims in context.
func extractUserIDFromContext(ctx context.Context) int64 {
	claims, ok := jwtMiddleware.FromContext(ctx)
	if !ok {
		return 0
	}
	if mapClaims, ok := claims.(jwt5.MapClaims); ok {
		if uid, ok := authn.Int64(mapClaims, "user_id"); ok {
			return uid
		}
	}
	return 0
}
