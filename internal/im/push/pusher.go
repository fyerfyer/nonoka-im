// Package push adapts realtime gateway pushers to the IM application ports.
package push

import (
	"context"

	"github.com/fyerfyer/nonoka-im/internal/im/app"
	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/realtime"

	pb "github.com/fyerfyer/nonoka-im/api/im/v1"
)

// Pusher maps domain push payloads to the protobuf wire contract.
type Pusher struct{ Impl realtime.Pusher }

func NewPusher(impl realtime.Pusher) *Pusher { return &Pusher{Impl: impl} }

func (p *Pusher) BatchPushToUsers(ctx context.Context, userIDs []int64, msg *domain.PushMessage) (int32, []int64, error) {
	return p.Impl.BatchPushToUsers(ctx, userIDs, toProtoPush(msg))
}

// protoBatchPusher is the optional transport extension implemented by
// GatewayPusher. Keeping it separate from realtime.Pusher lets tests and
// older adapters omit it without breaking the core contract.
type protoBatchPusher interface {
	BatchPushMessages(ctx context.Context, topic string, msgs []*pb.MessagePush, userIDs []int64) (int32, []int64, error)
}

// BatchPushMessages forwards a same-topic ordered batch to the realtime
// transport. It returns ErrBatchPushUnsupported when the configured pusher
// predates the batch RPC so PushService can fall back to per-message delivery.
func (p *Pusher) BatchPushMessages(ctx context.Context, topic string, msgs []*domain.PushMessage, userIDs []int64) (int32, []int64, error) {
	impl, ok := p.Impl.(protoBatchPusher)
	if !ok {
		return 0, userIDs, app.ErrBatchPushUnsupported
	}
	protoMsgs := make([]*pb.MessagePush, len(msgs))
	for i := range msgs {
		protoMsgs[i] = toProtoPush(msgs[i])
	}
	return impl.BatchPushMessages(ctx, topic, protoMsgs, userIDs)
}

func (p *Pusher) PushReceiptToUser(ctx context.Context, userID int64, receipt *domain.SendReceipt) (int32, error) {
	return p.Impl.PushReceiptToUser(ctx, userID, toProtoReceipt(receipt))
}

func (p *Pusher) BatchPushReceiptsToUsers(ctx context.Context, items []domain.ReceiptBatchItem) (int32, []domain.ReceiptFailure, error) {
	protoItems := make([]*pb.ReceiptBatchItem, 0, len(items))
	for i := range items {
		protoItems = append(protoItems, &pb.ReceiptBatchItem{UserId: items[i].UserID, Receipt: toProtoReceipt(&items[i].Receipt)})
	}
	delivered, failed, err := p.Impl.BatchPushReceiptsToUsers(ctx, protoItems)
	out := make([]domain.ReceiptFailure, 0, len(failed))
	for _, item := range failed {
		out = append(out, domain.ReceiptFailure{
			UserID: item.GetUserId(),
			Receipt: domain.SendReceipt{
				ClientMsgID: item.GetReceipt().GetClientMsgId(), MsgID: item.GetReceipt().GetMsgId(),
				Topic: item.GetReceipt().GetTopic(), TopicSeq: item.GetReceipt().GetTopicSeq(), Timestamp: item.GetReceipt().GetTimestamp(),
			},
		})
	}
	return delivered, out, err
}

func (p *Pusher) Close() error { return p.Impl.Close() }

func toProtoPush(msg *domain.PushMessage) *pb.MessagePush {
	if msg == nil {
		return nil
	}
	return &pb.MessagePush{
		MsgId: msg.MsgID, Topic: msg.Topic, SenderId: msg.SenderID, MsgType: msg.MsgType,
		Content: msg.Content, Timestamp: msg.Timestamp, TopicSeq: msg.TopicSeq,
		ClientMsgId: msg.ClientMsgID, MentionedUserIds: msg.MentionedUserIDs, Recalled: msg.Recalled,
	}
}

func toProtoReceipt(receipt *domain.SendReceipt) *pb.SendReceipt {
	if receipt == nil {
		return nil
	}
	return &pb.SendReceipt{
		ClientMsgId: receipt.ClientMsgID, MsgId: receipt.MsgID, Topic: receipt.Topic,
		TopicSeq: receipt.TopicSeq, Timestamp: receipt.Timestamp,
	}
}

var (
	_ app.Pusher             = (*Pusher)(nil)
	_ app.BatchMessagePusher = (*Pusher)(nil)
)
