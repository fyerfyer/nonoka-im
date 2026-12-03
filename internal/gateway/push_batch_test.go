package gateway

import (
	"context"
	"io"
	"testing"

	pb "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/go-kratos/kratos/v2/log"
	"google.golang.org/protobuf/proto"
)

func newBatchTestConnection(connID string, userID int64) *Connection {
	c := NewConnection(nil, connID, 0, 0, nil)
	c.SetAuthed(userID, "test-device")
	return c
}

func decodeNotifyBatch(t *testing.T, data []byte) *pb.NotifyBatch {
	t.Helper()
	var packet pb.Packet
	if err := proto.Unmarshal(data, &packet); err != nil {
		t.Fatalf("unmarshal queued frame: %v", err)
	}
	if packet.GetCmd() != pb.Command_CMD_NOTIFY_BATCH {
		t.Fatalf("queued command = %v, want CMD_NOTIFY_BATCH", packet.GetCmd())
	}
	batch := packet.GetNotifyBatch()
	if batch == nil {
		t.Fatal("queued packet has no notify batch")
	}
	return batch
}

// TestBatchPushMessages_PreservesOrderPerUser verifies that one internal RPC
// enqueues one ordered batch frame for every user, including multiple devices
// for the same user. Messages inside the frame stay in topic_seq order.
func TestBatchPushMessages_PreservesOrderPerUser(t *testing.T) {
	mgr := NewManager(log.NewStdLogger(io.Discard))
	svc := NewPushService(mgr, log.NewStdLogger(io.Discard))

	conns := []*Connection{
		newBatchTestConnection("c1", 1),
		newBatchTestConnection("c2", 1),
		newBatchTestConnection("c3", 2),
	}
	for _, c := range conns {
		mgr.Add(c)
	}

	msgs := []*pb.MessagePush{
		{MsgId: 11, Topic: "grp_1", TopicSeq: 1},
		{MsgId: 12, Topic: "grp_1", TopicSeq: 2},
		{MsgId: 13, Topic: "grp_1", TopicSeq: 3},
	}
	resp, err := svc.BatchPushMessages(context.Background(), &pb.BatchPushMessagesRequest{
		Topic: "grp_1", Messages: msgs, UserIds: []int64{1, 2},
	})
	if err != nil {
		t.Fatalf("batch push: %v", err)
	}
	if resp.GetTotalDelivered() != 9 {
		t.Fatalf("total_delivered = %d, want 9 (3 messages x 3 devices)", resp.GetTotalDelivered())
	}
	if len(resp.GetFailedUserIds()) != 0 {
		t.Fatalf("unexpected failed users: %v", resp.GetFailedUserIds())
	}

	for _, c := range conns {
		if got := len(c.sendCh); got != 1 {
			t.Fatalf("conn %s queued %d frames, want 1 batch frame", c.ConnID(), got)
		}
		batch := decodeNotifyBatch(t, <-c.sendCh)
		if batch.GetTopic() != "grp_1" {
			t.Fatalf("conn %s batch topic = %q, want grp_1", c.ConnID(), batch.GetTopic())
		}
		if got, want := len(batch.GetMessages()), len(msgs); got != want {
			t.Fatalf("conn %s batch size = %d, want %d", c.ConnID(), got, want)
		}
		for i, push := range batch.GetMessages() {
			if push.GetMsgId() != msgs[i].GetMsgId() || push.GetTopicSeq() != msgs[i].GetTopicSeq() {
				t.Fatalf("conn %s frame %d = msg_id %d seq %d, want %d/%d",
					c.ConnID(), i, push.GetMsgId(), push.GetTopicSeq(), msgs[i].GetMsgId(), msgs[i].GetTopicSeq())
			}
		}
	}
}

// TestBatchPushMessages_OfflineUsersAreNotFailed keeps the durable-pull
// contract: a user with no session is not a transient push failure.
func TestBatchPushMessages_OfflineUsersAreNotFailed(t *testing.T) {
	mgr := NewManager(log.NewStdLogger(io.Discard))
	svc := NewPushService(mgr, log.NewStdLogger(io.Discard))

	c := newBatchTestConnection("c1", 1)
	mgr.Add(c)

	resp, err := svc.BatchPushMessages(context.Background(), &pb.BatchPushMessagesRequest{
		Topic:    "grp_1",
		Messages: []*pb.MessagePush{{MsgId: 1, Topic: "grp_1"}, {MsgId: 2, Topic: "grp_1"}},
		UserIds:  []int64{1, 2},
	})
	if err != nil {
		t.Fatalf("batch push: %v", err)
	}
	if resp.GetTotalDelivered() != 2 {
		t.Fatalf("total_delivered = %d, want 2", resp.GetTotalDelivered())
	}
	if len(resp.GetFailedUserIds()) != 0 {
		t.Fatalf("offline user reported as failed: %v", resp.GetFailedUserIds())
	}
}

// TestBatchPushMessages_FullQueueMarksUserFailed verifies partial delivery is
// observable so the retry queue can recover it; the durable message remains
// pullable regardless.
func TestBatchPushMessages_FullQueueMarksUserFailed(t *testing.T) {
	mgr := NewManager(log.NewStdLogger(io.Discard))
	svc := NewPushService(mgr, log.NewStdLogger(io.Discard))

	c := newBatchTestConnection("full", 7)
	mgr.Add(c)
	for i := 0; i < defaultSendBufferSize; i++ {
		if err := c.SendRawBytesUnsafe([]byte{byte(i)}); err != nil {
			t.Fatalf("fill send queue at %d: %v", i, err)
		}
	}

	resp, err := svc.BatchPushMessages(context.Background(), &pb.BatchPushMessagesRequest{
		Topic:    "grp_7",
		Messages: []*pb.MessagePush{{MsgId: 1, Topic: "grp_7"}, {MsgId: 2, Topic: "grp_7"}},
		UserIds:  []int64{7},
	})
	if err != nil {
		t.Fatalf("batch push: %v", err)
	}
	if resp.GetTotalDelivered() != 0 {
		t.Fatalf("total_delivered = %d, want 0 for a full queue", resp.GetTotalDelivered())
	}
	if len(resp.GetFailedUserIds()) != 1 || resp.GetFailedUserIds()[0] != 7 {
		t.Fatalf("failed users = %v, want [7]", resp.GetFailedUserIds())
	}
}

// TestBatchPushMessages_RejectsMixedTopics prevents a caller from accidentally
// reordering two conversations through one recipient batch.
func TestBatchPushMessages_RejectsMixedTopics(t *testing.T) {
	mgr := NewManager(log.NewStdLogger(io.Discard))
	svc := NewPushService(mgr, log.NewStdLogger(io.Discard))

	_, err := svc.BatchPushMessages(context.Background(), &pb.BatchPushMessagesRequest{
		Topic:    "grp_1",
		Messages: []*pb.MessagePush{{MsgId: 1, Topic: "grp_1"}, {MsgId: 2, Topic: "grp_2"}},
		UserIds:  []int64{1},
	})
	if err == nil {
		t.Fatal("expected mixed-topic batch to be rejected")
	}
}
