package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"

	"github.com/gorilla/websocket"
	segkafka "github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// TestBatchPushMessages_GatewayPreservesOrder exercises the real gateway
// manager, WebSocket writers and the new internal RPC: every connected device
// must receive the batch in topic_seq order.
func TestBatchPushMessages_GatewayPreservesOrder(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()

	addr, cleanupGRPC := setupGRPCPushServer(t, ts.gwManager)
	defer cleanupGRPC()

	suffix := time.Now().UnixNano()
	token1, user1 := registerAndLogin(t, fmt.Sprintf("batch-push-a-%d", suffix), "password123")
	token2, user2 := registerAndLogin(t, fmt.Sprintf("batch-push-b-%d", suffix), "password123")

	ws1 := wsAuthConnect(t, token1, "batch-device-1")
	defer ws1.Close()
	ws2 := wsAuthConnect(t, token2, "batch-device-2")
	defer ws2.Close()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial push service: %v", err)
	}
	defer conn.Close()
	client := v1.NewPushServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := client.BatchPushMessages(ctx, &v1.BatchPushMessagesRequest{
		Topic: "grp_batch_order",
		Messages: []*v1.MessagePush{
			{MsgId: 101, Topic: "grp_batch_order", TopicSeq: 1, SenderId: user1, Content: []byte("one")},
			{MsgId: 102, Topic: "grp_batch_order", TopicSeq: 2, SenderId: user1, Content: []byte("two")},
			{MsgId: 103, Topic: "grp_batch_order", TopicSeq: 3, SenderId: user2, Content: []byte("three")},
		},
		UserIds: []int64{user1, user2},
	})
	if err != nil {
		t.Fatalf("batch push messages: %v", err)
	}
	if resp.GetTotalDelivered() != 6 {
		t.Fatalf("total_delivered = %d, want 6", resp.GetTotalDelivered())
	}
	if len(resp.GetFailedUserIds()) != 0 {
		t.Fatalf("unexpected failed users: %v", resp.GetFailedUserIds())
	}

	assertOrderedBatch(t, ws1, 101, 102, 103)
	assertOrderedBatch(t, ws2, 101, 102, 103)
}

// TestBatchPushMessages_MsgWorkerGroupBatch drives the real consumer batch
// handler, push shard, gRPC pusher and gateway WebSocket writers. Three
// same-key group messages must arrive at every member in topic_seq order.
func TestBatchPushMessages_MsgWorkerGroupBatch(t *testing.T) {
	ts := setupTestServer(t, true)
	defer ts.stop()

	suffix := time.Now().UnixNano()
	tokenA, userA := registerAndLogin(t, fmt.Sprintf("batch-worker-a-%d", suffix), "password123")
	tokenB, userB := registerAndLogin(t, fmt.Sprintf("batch-worker-b-%d", suffix), "password123")
	tokenC, userC := registerAndLogin(t, fmt.Sprintf("batch-worker-c-%d", suffix), "password123")

	_, topic := createGroupHTTP(t, tokenA, fmt.Sprintf("batch-worker-group-%d", suffix), userB, userC)

	wsA := wsAuthConnect(t, tokenA, "batch-worker-a-dev")
	defer wsA.Close()
	wsB := wsAuthConnect(t, tokenB, "batch-worker-b-dev")
	defer wsB.Close()
	wsC := wsAuthConnect(t, tokenC, "batch-worker-c-dev")
	defer wsC.Close()

	msgs := make([]segkafka.Message, 3)
	for i := range msgs {
		upstream := &v1.UpstreamMessage{
			SenderId:    userA,
			Topic:       topic,
			MsgType:     int32(v1.MsgType_MSG_TYPE_TEXT),
			Content:     []byte(fmt.Sprintf("batch-%d", i+1)),
			ClientMsgId: fmt.Sprintf("batch-worker-%d-%d", suffix, i+1),
			Timestamp:   time.Now().UnixMilli(),
		}
		value, err := proto.Marshal(upstream)
		if err != nil {
			t.Fatalf("marshal upstream %d: %v", i, err)
		}
		msgs[i] = segkafka.Message{Key: []byte(topic), Value: value}
	}

	if err := ts.msgWorker.HandleBatch(context.Background(), msgs); err != nil {
		t.Fatalf("handle group batch: %v", err)
	}

	assertOrderedBatchContent(t, wsA, "batch-1", "batch-2", "batch-3")
	assertOrderedBatchContent(t, wsB, "batch-1", "batch-2", "batch-3")
	assertOrderedBatchContent(t, wsC, "batch-1", "batch-2", "batch-3")
	// Let the receipt batcher flush while the sockets are still open; receipt
	// delivery is not the subject of this test but should not look like a
	// teardown failure.
	time.Sleep(100 * time.Millisecond)
}

func wsReadNotifyBatch(t *testing.T, ws *websocket.Conn, timeout time.Duration) *v1.NotifyBatch {
	t.Helper()
	packet := wsReadPacket(t, ws, timeout)
	if packet.GetCmd() != v1.Command_CMD_NOTIFY_BATCH {
		t.Fatalf("command = %v, want CMD_NOTIFY_BATCH", packet.GetCmd())
	}
	batch := packet.GetNotifyBatch()
	if batch == nil || len(batch.GetMessages()) == 0 {
		t.Fatal("notify batch is empty")
	}
	return batch
}

// wsReadFirstNotify returns the first message of the next notify batch. Use it
// when a test only cares about one message but the gateway coalesced a topic
// batch into one frame.
func wsReadFirstNotify(t *testing.T, ws *websocket.Conn, timeout time.Duration) *v1.MessagePush {
	t.Helper()
	return wsReadNotifyBatch(t, ws, timeout).GetMessages()[0]
}

func assertOrderedBatchContent(t *testing.T, ws *websocket.Conn, want ...string) {
	t.Helper()
	batch := wsReadNotifyBatch(t, ws, 3*time.Second)
	msgs := batch.GetMessages()
	if len(msgs) != len(want) {
		t.Fatalf("batch has %d messages, want %d", len(msgs), len(want))
	}
	for i, wantContent := range want {
		push := msgs[i]
		if push.GetTopicSeq() != uint64(i+1) {
			t.Fatalf("packet %d topic_seq = %d, want %d", i, push.GetTopicSeq(), i+1)
		}
		if string(push.GetContent()) != wantContent {
			t.Fatalf("packet %d content = %q, want %q", i, push.GetContent(), wantContent)
		}
	}
}

func assertOrderedBatch(t *testing.T, ws *websocket.Conn, want ...int64) {
	t.Helper()
	batch := wsReadNotifyBatch(t, ws, 2*time.Second)
	msgs := batch.GetMessages()
	if len(msgs) != len(want) {
		t.Fatalf("batch has %d messages, want %d", len(msgs), len(want))
	}
	for i, wantID := range want {
		push := msgs[i]
		if push.GetMsgId() != wantID {
			t.Fatalf("packet %d msg_id = %d, want %d", i, push.GetMsgId(), wantID)
		}
		if push.GetTopicSeq() != uint64(i+1) {
			t.Fatalf("packet %d topic_seq = %d, want %d", i, push.GetTopicSeq(), i+1)
		}
	}
}
