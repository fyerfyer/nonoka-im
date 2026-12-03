package gateway

import (
	"context"
	"runtime"
	"sync"
	"time"

	pb "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/go-kratos/kratos/v2/log"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	// pushWorkerCount is the number of goroutines used for concurrent push.
	// It defaults to 2 * CPU cores, capped between 4 and 64, to adapt
	// to different hardware while avoiding excessive gRPC overhead (#21).
	pushWorkerCountMin = 4
	pushWorkerCountMax = 64

	// maxBatchPushMessages bounds one internal batch-push RPC. The producer
	// splits larger queues; rejecting here is preferable to silently dropping.
	maxBatchPushMessages = 64
	// maxBatchPushBytes approximates the marshaled payload to keep one gRPC
	// message well below the default receive limit.
	maxBatchPushBytes = 1 << 20
	// maxRunEventBatchEvents bounds one internal agent run event push. The
	// agent worker's batcher splits larger queues.
	maxRunEventBatchEvents = 64
	// maxRunEventBatchBytes caps one AgentRunEventBatch frame. Stream frames
	// are transient; an oversized batch is rejected so one user cannot force
	// the gateway to marshal a multi-megabyte frame.
	maxRunEventBatchBytes = 256 << 10
)

// getPushWorkerCount returns a dynamic worker count based on CPU cores.
func getPushWorkerCount() int {
	n := runtime.NumCPU() * 2
	if n < pushWorkerCountMin {
		return pushWorkerCountMin
	}
	if n > pushWorkerCountMax {
		return pushWorkerCountMax
	}
	return n
}

// PushService is exposed by the Gateway for MsgWorker to push messages to online users.
type PushService struct {
	pb.UnimplementedPushServiceServer
	manager *Manager
	log     *log.Helper
}

// NewPushService creates a new PushService with the connection manager.
func NewPushService(manager *Manager, logger log.Logger) *PushService {
	return &PushService{
		manager: manager,
		log:     log.NewHelper(logger),
	}
}

// PushToUser delivers a message to all online devices of a user.
func (s *PushService) PushToUser(ctx context.Context, req *pb.PushToUserRequest) (*pb.PushToUserReply, error) {
	msg := req.GetMessage()
	if msg == nil {
		return &pb.PushToUserReply{Success: false, DeliveredCount: 0}, nil
	}

	packet := notifyBatchPacket(msg.GetTopic(), []*pb.MessagePush{msg})

	for _, c := range s.manager.GetAll(req.GetUserId()) {
		c.MarkPushedMessages(msg.GetTopic(), []*pb.MessagePush{msg})
	}
	delivered := s.manager.BroadcastToUser(req.GetUserId(), packet)
	s.log.Debugf("push to user: user_id=%d, delivered=%d", req.GetUserId(), delivered)

	return &pb.PushToUserReply{
		Success:        delivered > 0,
		DeliveredCount: int32(delivered),
	}, nil
}

// BatchPushToUsers delivers messages to multiple users concurrently.
// It pre-serializes the packet once and uses a worker pool to parallelize
// delivery across users, significantly reducing latency for large batches.
func (s *PushService) BatchPushToUsers(ctx context.Context, req *pb.BatchPushToUsersRequest) (*pb.BatchPushToUsersReply, error) {
	msg := req.GetMessage()
	if msg == nil {
		return &pb.BatchPushToUsersReply{TotalDelivered: 0}, nil
	}

	userIDs := req.GetUserIds()
	if len(userIDs) == 0 {
		return &pb.BatchPushToUsersReply{TotalDelivered: 0}, nil
	}

	// Pre-serialize the packet once to avoid repeated protobuf marshaling.
	// A single-message push uses the same batch envelope as a hot-group batch
	// so clients only implement one notification path.
	marshaled, err := marshalNotifyBatch(msg.GetTopic(), []*pb.MessagePush{msg})
	if err != nil {
		s.log.Errorf("marshal packet for batch push failed: %v", err)
		return &pb.BatchPushToUsersReply{TotalDelivered: 0}, nil
	}

	// Use worker pool for concurrent delivery
	totalDelivered, failedUserIDs := s.batchPushConcurrent(ctx, userIDs, msg.GetTopic(), marshaled, sendLaneData, []*pb.MessagePush{msg})

	s.log.Debugf("batch push: users=%d, total_delivered=%d, failed=%d",
		len(userIDs), totalDelivered, len(failedUserIDs))

	return &pb.BatchPushToUsersReply{
		TotalDelivered: int32(totalDelivered),
		FailedUserIds:  failedUserIDs,
	}, nil
}

// BatchPushMessages delivers an ordered batch of messages from one topic to a
// shared recipient set. Each recipient's devices receive the frames in slice
// order, which preserves topic_seq order without any per-user locking.
func (s *PushService) BatchPushMessages(ctx context.Context, req *pb.BatchPushMessagesRequest) (*pb.BatchPushMessagesReply, error) {
	msgs := req.GetMessages()
	userIDs := req.GetUserIds()
	if len(msgs) == 0 || len(userIDs) == 0 {
		return &pb.BatchPushMessagesReply{}, nil
	}
	if len(msgs) > maxBatchPushMessages {
		return nil, status.Errorf(codes.InvalidArgument, "batch push has %d messages, limit is %d", len(msgs), maxBatchPushMessages)
	}

	topic := req.GetTopic()
	totalBytes := 0
	for _, msg := range msgs {
		if msg == nil {
			return nil, status.Error(codes.InvalidArgument, "batch push contains a nil message")
		}
		if topic == "" {
			topic = msg.GetTopic()
		}
		if msg.GetTopic() != topic {
			return nil, status.Errorf(codes.InvalidArgument, "batch push mixes topics %q and %q", topic, msg.GetTopic())
		}
		totalBytes += len(msg.GetContent()) + 256
		if totalBytes > maxBatchPushBytes {
			return nil, status.Errorf(codes.InvalidArgument, "batch push payload exceeds %d bytes", maxBatchPushBytes)
		}
	}

	frame, err := marshalNotifyBatch(topic, msgs)
	if err != nil {
		s.log.Errorf("marshal batch push frame failed: %v", err)
		return nil, status.Error(codes.Internal, "marshal batch push frame")
	}

	totalDelivered, failedUserIDs := s.batchPushMessagesConcurrent(ctx, userIDs, topic, frame, msgs)
	if m := s.manager.metrics; m != nil {
		m.AddMessagesPushed(float64(totalDelivered))
	}
	s.log.Debugf("batch push messages: topic=%s messages=%d users=%d delivered=%d failed=%d frame_bytes=%d",
		topic, len(msgs), len(userIDs), totalDelivered, len(failedUserIDs), len(frame))

	return &pb.BatchPushMessagesReply{
		TotalDelivered: int32(totalDelivered),
		FailedUserIds:  failedUserIDs,
	}, nil
}

// marshalNotifyBatch pre-serializes one ordered notification frame. The same
// bytes are shared by every recipient connection; callers must not mutate the
// returned slice.
func marshalNotifyBatch(topic string, msgs []*pb.MessagePush) ([]byte, error) {
	return proto.Marshal(notifyBatchPacket(topic, msgs))
}

func notifyBatchPacket(topic string, msgs []*pb.MessagePush) *pb.Packet {
	if topic == "" && len(msgs) > 0 {
		topic = msgs[0].GetTopic()
	}
	return &pb.Packet{
		Cmd: pb.Command_CMD_NOTIFY_BATCH,
		Payload: &pb.Packet_NotifyBatch{
			NotifyBatch: &pb.NotifyBatch{Topic: topic, Messages: msgs},
		},
	}
}

// batchPushMessagesConcurrent fans one ordered frame out to users. delivered
// counts logical messages (messagesPerUser per accepted frame), not frames, so
// gateway_messages_pushed_total keeps its message semantics. A user is reported
// failed only when at least one device was online but no device accepted the
// complete frame; offline users are durable-pull clients.
func (s *PushService) batchPushMessagesConcurrent(ctx context.Context, userIDs []int64, topic string, frame []byte, msgs []*pb.MessagePush) (int, []int64) {
	messagesPerUser := len(msgs)
	workerCount := min(len(userIDs), getPushWorkerCount())
	if workerCount < 1 {
		workerCount = 1
	}

	type result struct {
		userID    int64
		delivered int
		complete  bool
		attempted bool
	}

	var wg sync.WaitGroup
	resultCh := make(chan result, len(userIDs))
	chunkSize := (len(userIDs) + workerCount - 1) / workerCount

	for i := range workerCount {
		start := i * chunkSize
		end := start + chunkSize
		if start >= len(userIDs) {
			break
		}
		if end > len(userIDs) {
			end = len(userIDs)
		}

		wg.Add(1)
		go func(ids []int64) {
			defer wg.Done()
			for idx, userID := range ids {
				select {
				case <-ctx.Done():
					for _, uid := range ids[idx:] {
						resultCh <- result{userID: uid, attempted: true}
					}
					return
				default:
				}

				userStart := time.Now()
				conns := s.manager.GetAll(userID)
				if len(conns) == 0 {
					s.manager.metrics.ObservePushLatency(time.Since(userStart).Seconds())
					resultCh <- result{userID: userID}
					continue
				}

				delivered := 0
				complete := false
				for _, c := range conns {
					// Record the high-water mark before the frame can be read
					// so an immediate client ACK always sees a known seq.
					c.MarkPushedMessages(topic, msgs)
					if err := c.SendRawBytesUnsafe(frame); err != nil {
						if err == ErrSendChannelFull {
							if s.manager.metrics != nil {
								s.manager.metrics.AddGatewayPushDropped(float64(messagesPerUser))
							}
						}
						continue
					}
					delivered += messagesPerUser
					complete = true
				}
				if s.manager.metrics != nil {
					s.manager.metrics.ObservePushLatency(time.Since(userStart).Seconds())
				}
				resultCh <- result{userID: userID, delivered: delivered, complete: complete, attempted: true}
			}
		}(userIDs[start:end])
	}

	go func() {
		wg.Wait()
		close(resultCh)
	}()

	totalDelivered := 0
	var failedUserIDs []int64
	for r := range resultCh {
		totalDelivered += r.delivered
		if r.attempted && !r.complete {
			failedUserIDs = append(failedUserIDs, r.userID)
		}
	}
	return totalDelivered, failedUserIDs
}

// PushRunEventsToUser delivers an ordered batch of transient agent run events
// to all online devices of a user. The frame is marshaled once and broadcast on
// the lossy stream lane so it can never head-of-line block durable messages.
func (s *PushService) PushRunEventsToUser(ctx context.Context, req *pb.PushRunEventsToUserRequest) (*pb.PushRunEventsToUserReply, error) {
	events := req.GetEvents()
	if len(events) == 0 {
		return &pb.PushRunEventsToUserReply{Success: false}, nil
	}
	if len(events) > maxRunEventBatchEvents {
		return nil, status.Errorf(codes.InvalidArgument, "run event batch has %d events, limit is %d", len(events), maxRunEventBatchEvents)
	}
	for _, event := range events {
		if event == nil {
			return nil, status.Error(codes.InvalidArgument, "run event batch contains a nil event")
		}
	}

	frame, err := proto.Marshal(&pb.Packet{
		Cmd: pb.Command_CMD_AGENT_RUN_EVENT_BATCH,
		Payload: &pb.Packet_AgentRunEventBatch{
			AgentRunEventBatch: &pb.AgentRunEventBatch{Events: events},
		},
	})
	if err != nil {
		s.log.Errorf("marshal run event batch failed: %v", err)
		return nil, status.Error(codes.Internal, "marshal run event batch")
	}
	if len(frame) > maxRunEventBatchBytes {
		return nil, status.Errorf(codes.InvalidArgument, "run event batch frame is %d bytes, limit is %d", len(frame), maxRunEventBatchBytes)
	}

	delivered := s.manager.BroadcastToUserRawStream(req.GetUserId(), frame)
	first := events[0]
	last := events[len(events)-1]
	s.log.Debugf("push run event batch: user_id=%d events=%d run_id=%d first_type=%s last_type=%s bytes=%d delivered=%d",
		req.GetUserId(), len(events), first.GetRunId(), first.GetType(), last.GetType(), len(frame), delivered)
	return &pb.PushRunEventsToUserReply{Success: delivered > 0, DeliveredCount: int32(delivered)}, nil
}

// PushBotStreamEventToUser delivers one transient external-bot reply event to
// all online devices of a user.
func (s *PushService) PushBotStreamEventToUser(ctx context.Context, req *pb.PushBotStreamEventToUserRequest) (*pb.PushBotStreamEventToUserReply, error) {
	event := req.GetEvent()
	if event == nil {
		return &pb.PushBotStreamEventToUserReply{Success: false}, nil
	}
	packet := &pb.Packet{
		Cmd: pb.Command_CMD_BOT_STREAM_EVENT,
		Payload: &pb.Packet_BotStreamEvent{
			BotStreamEvent: event,
		},
	}
	delivered := s.manager.BroadcastToUser(req.GetUserId(), packet)
	s.log.Debugf("push bot stream event: user_id=%d stream_id=%s type=%s delivered=%d",
		req.GetUserId(), event.GetStreamId(), event.GetType(), delivered)
	return &pb.PushBotStreamEventToUserReply{Success: delivered > 0, DeliveredCount: int32(delivered)}, nil
}

// PushReceiptToUser delivers a send receipt to all online devices of a user.
func (s *PushService) PushReceiptToUser(ctx context.Context, req *pb.PushReceiptToUserRequest) (*pb.PushReceiptToUserReply, error) {
	receipt := req.GetReceipt()
	if receipt == nil {
		return &pb.PushReceiptToUserReply{Success: false, DeliveredCount: 0}, nil
	}

	packet := &pb.Packet{
		Cmd: pb.Command_CMD_SEND_RECEIPT,
		Payload: &pb.Packet_SendReceipt{
			SendReceipt: receipt,
		},
	}

	delivered := s.manager.BroadcastToUser(req.GetUserId(), packet)
	s.log.Debugf("push receipt to user: user_id=%d, delivered=%d", req.GetUserId(), delivered)

	return &pb.PushReceiptToUserReply{
		Success:        delivered > 0,
		DeliveredCount: int32(delivered),
	}, nil
}

// BatchPushReceiptToUsers delivers send receipts to multiple users concurrently.
func (s *PushService) BatchPushReceiptToUsers(ctx context.Context, req *pb.BatchPushReceiptToUsersRequest) (*pb.BatchPushReceiptToUsersReply, error) {
	receipt := req.GetReceipt()
	if receipt == nil {
		return &pb.BatchPushReceiptToUsersReply{TotalDelivered: 0}, nil
	}

	userIDs := req.GetUserIds()
	if len(userIDs) == 0 {
		return &pb.BatchPushReceiptToUsersReply{TotalDelivered: 0}, nil
	}

	// Pre-serialize the packet once to avoid repeated protobuf marshaling
	packet := &pb.Packet{
		Cmd: pb.Command_CMD_SEND_RECEIPT,
		Payload: &pb.Packet_SendReceipt{
			SendReceipt: receipt,
		},
	}
	marshaled, err := proto.Marshal(packet)
	if err != nil {
		s.log.Errorf("marshal receipt packet for batch push failed: %v", err)
		return &pb.BatchPushReceiptToUsersReply{TotalDelivered: 0}, nil
	}

	// Receipts are control traffic: keep them off the notification lane so a
	// saturated group push cannot head-of-line block publish confirmations.
	totalDelivered, failedUserIDs := s.batchPushConcurrent(ctx, userIDs, "", marshaled, sendLaneControl, nil)

	s.log.Debugf("batch push receipts: users=%d, total_delivered=%d, failed=%d",
		len(userIDs), totalDelivered, len(failedUserIDs))

	return &pb.BatchPushReceiptToUsersReply{
		TotalDelivered: int32(totalDelivered),
		FailedUserIds:  failedUserIDs,
	}, nil
}

// BatchPushReceiptsToUsers delivers multiple distinct send receipts to multiple
// users in one call. Receipts are grouped by user and pushed together to reduce
// gRPC round-trips.
func (s *PushService) BatchPushReceiptsToUsers(ctx context.Context, req *pb.BatchPushReceiptsToUsersRequest) (*pb.BatchPushReceiptsToUsersReply, error) {
	items := req.GetItems()
	if len(items) == 0 {
		return &pb.BatchPushReceiptsToUsersReply{TotalDelivered: 0}, nil
	}

	// Group receipts by user so each user gets one broadcast with all receipts.
	userItems := make(map[int64][]*pb.ReceiptBatchItem)
	userReceipts := make(map[int64][]*pb.SendReceipt)
	for _, item := range items {
		if item.GetReceipt() == nil {
			continue
		}
		uid := item.GetUserId()
		userItems[uid] = append(userItems[uid], item)
		userReceipts[uid] = append(userReceipts[uid], item.GetReceipt())
	}

	type result struct {
		userID    int64
		delivered int
	}

	workerCount := min(len(userReceipts), getPushWorkerCount())
	if workerCount < 1 {
		workerCount = 1
	}
	jobs := make(chan int64)
	resultCh := make(chan result, len(userReceipts))
	var wg sync.WaitGroup
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for userID := range jobs {
				delivered := s.broadcastReceiptsToUser(userID, userReceipts[userID])
				resultCh <- result{userID: userID, delivered: delivered}
			}
		}()
	}
	for uid := range userReceipts {
		jobs <- uid
	}
	close(jobs)
	wg.Wait()
	close(resultCh)

	totalDelivered := 0
	failedItems := make([]*pb.ReceiptBatchItem, 0)
	for r := range resultCh {
		totalDelivered += r.delivered
		if r.delivered == 0 {
			failedItems = append(failedItems, userItems[r.userID]...)
		}
	}

	s.log.Debugf("batch push receipts (plural): items=%d users=%d total_delivered=%d failed=%d",
		len(items), len(userReceipts), totalDelivered, len(failedItems))

	return &pb.BatchPushReceiptsToUsersReply{
		TotalDelivered: int32(totalDelivered),
		FailedItems:    failedItems,
	}, nil
}

// broadcastReceiptsToUser pushes one or more send receipts to all devices of a
// user. It pre-serializes each receipt once and reuses the bytes across devices.
func (s *PushService) broadcastReceiptsToUser(userID int64, receipts []*pb.SendReceipt) int {
	conns := s.manager.GetAll(userID)
	if len(conns) == 0 {
		return 0
	}

	var data [][]byte
	for _, receipt := range receipts {
		packet := &pb.Packet{
			Cmd: pb.Command_CMD_SEND_RECEIPT,
			Payload: &pb.Packet_SendReceipt{
				SendReceipt: receipt,
			},
		}
		b, err := proto.Marshal(packet)
		if err != nil {
			s.log.Warnf("marshal receipt for user %d failed: %v", userID, err)
			continue
		}
		data = append(data, b)
	}
	if len(data) == 0 {
		return 0
	}

	sent := 0
	for _, c := range conns {
		for _, b := range data {
			if err := c.SendRawBytesControlUnsafe(b); err != nil {
				if err == ErrControlChannelFull {
					// Already counted by the connection; clients can recover
					// receipts from the durable message on pull.
					continue
				}
				s.log.Warnf("broadcast receipt to conn %s failed: %v", c.ConnID(), err)
				continue
			}
			sent++
		}
	}
	return sent
}

// batchPushConcurrent distributes users across a fixed worker pool and routes
// every pre-marshaled frame to the given lane.
func (s *PushService) batchPushConcurrent(ctx context.Context, userIDs []int64, topic string, marshaled []byte, lane sendLane, msgs []*pb.MessagePush) (int, []int64) {
	workerCount := min(len(userIDs), getPushWorkerCount())

	type result struct {
		userID    int64
		delivered int
	}

	var wg sync.WaitGroup
	resultCh := make(chan result, len(userIDs))

	// Split users into chunks for each worker
	chunkSize := (len(userIDs) + workerCount - 1) / workerCount

	for i := range workerCount {
		start := i * chunkSize
		end := start + chunkSize
		if start >= len(userIDs) {
			break
		}
		if end > len(userIDs) {
			end = len(userIDs)
		}

		wg.Add(1)
		go func(ids []int64) {
			defer wg.Done()
			for idx, userID := range ids {
				// Check context cancellation between users
				select {
				case <-ctx.Done():
					// Report all remaining users in this chunk as failed so callers
					// can retry them; otherwise these users would silently disappear.
					for _, uid := range ids[idx:] {
						resultCh <- result{userID: uid, delivered: 0}
					}
					return
				default:
				}

				var delivered int
				if lane == sendLaneControl {
					delivered = s.manager.BroadcastToUserRawControl(userID, marshaled)
				} else {
					if len(msgs) > 0 {
						for _, c := range s.manager.GetAll(userID) {
							c.MarkPushedMessages(topic, msgs)
						}
					}
					delivered = s.manager.BroadcastToUserRaw(userID, marshaled)
				}
				resultCh <- result{userID: userID, delivered: delivered}
			}
		}(userIDs[start:end])
	}

	go func() {
		wg.Wait()
		close(resultCh)
	}()

	totalDelivered := 0
	var failedUserIDs []int64
	for r := range resultCh {
		if r.delivered == 0 {
			failedUserIDs = append(failedUserIDs, r.userID)
		}
		totalDelivered += r.delivered
	}

	return totalDelivered, failedUserIDs
}
