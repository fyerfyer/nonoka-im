package gateway

import (
	"context"
	"errors"
	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	imapp "github.com/fyerfyer/nonoka-im/internal/im/app"
	domain "github.com/fyerfyer/nonoka-im/internal/im/domain"
	"time"
)

// handlePublish validates a client publish, forwards it through the IM
// application service and ACKs the client.
func (h *Handler) handlePublish(ctx context.Context, c *Connection, packet *v1.Packet) {
	if !h.limiterFor(c.ConnID()).Allow() {
		h.log.Warnf("publish rate limited: conn %s", c.ConnID())
		h.sendError(c, packet.Seq, v1.Command_CMD_PUBLISH, errCodeRateLimited, "rate limit exceeded, slow down")
		return
	}
	if c.State() != ConnStateAuthed {
		h.sendError(c, packet.Seq, v1.Command_CMD_PUBLISH, 4001, "authentication required")
		return
	}
	req := packet.GetSendReq()
	if req == nil {
		h.sendError(c, packet.Seq, v1.Command_CMD_PUBLISH, 4001, "invalid message format")
		return
	}
	if req.Topic == "" {
		h.sendError(c, packet.Seq, v1.Command_CMD_PUBLISH, 4006, "topic required")
		return
	}
	if req.ClientMsgId == "" {
		h.sendError(c, packet.Seq, v1.Command_CMD_PUBLISH, 4007, "client_msg_id required")
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	result, err := h.messages.Send(ctx, imapp.SendRequest{
		ActorID: c.UserID(), Topic: req.Topic, Type: domain.MessageType(req.MsgType),
		Content: req.Content, ClientMsgID: req.ClientMsgId, MentionedIDs: req.MentionedUserIds,
	})
	if err != nil {
		h.log.Warnf("publish failed: user_id=%d topic=%s err=%v", c.UserID(), req.Topic, err)
		h.sendError(c, packet.Seq, v1.Command_CMD_PUBLISH, publishErrorCode(err), publishErrorMessage(err))
		return
	}
	h.metrics.ObservePublishLatency(time.Since(start).Seconds())
	h.metrics.IncMessagesPublished()
	_ = c.SendWithTimeout(&v1.Packet{
		Cmd: v1.Command_CMD_PUBLISH, Seq: packet.Seq,
		Payload: &v1.Packet_SendReply{SendReply: &v1.SendMessageReply{
			ClientMsgId: result.ClientMsgID, Timestamp: result.Timestamp,
		}},
	}, h.sendTimeout)
}

func publishErrorCode(err error) int32 {
	switch {
	case errors.Is(err, imapp.ErrAuthRequired):
		return 4001
	case errors.Is(err, imapp.ErrInvalidTopic):
		return 4009
	case errors.Is(err, imapp.ErrTopicDenied):
		return 4030
	case errors.Is(err, imapp.ErrAuthzUnavailable):
		return 5030
	case errors.Is(err, imapp.ErrMessageTooLarge):
		return 4008
	case errors.Is(err, imapp.ErrTooManyMentions):
		return 4010
	case errors.Is(err, imapp.ErrUnsupportedMessageType):
		return 4011
	case errors.Is(err, imapp.ErrInvalidMessageContent):
		return 4012
	case errors.Is(err, imapp.ErrClientMsgIDReq):
		return 4007
	case errors.Is(err, imapp.ErrIdempotencyConflict):
		return 4090
	default:
		return 5001
	}
}

func publishErrorMessage(err error) string {
	switch {
	case errors.Is(err, imapp.ErrAuthRequired):
		return "authentication required"
	case errors.Is(err, imapp.ErrInvalidTopic):
		return "invalid topic"
	case errors.Is(err, imapp.ErrTopicDenied):
		return "topic access denied"
	case errors.Is(err, imapp.ErrAuthzUnavailable):
		return "authorization temporarily unavailable"
	case errors.Is(err, imapp.ErrMessageTooLarge):
		return "message too large"
	case errors.Is(err, imapp.ErrTooManyMentions):
		return "too many mentioned users"
	case errors.Is(err, imapp.ErrUnsupportedMessageType):
		return "message type is not accepted from clients"
	case errors.Is(err, imapp.ErrInvalidMessageContent):
		return "invalid media message content"
	case errors.Is(err, imapp.ErrClientMsgIDReq):
		return "client_msg_id required"
	case errors.Is(err, imapp.ErrIdempotencyConflict):
		return "client_msg_id conflicts with an existing message"
	default:
		return "message delivery failed"
	}
}
