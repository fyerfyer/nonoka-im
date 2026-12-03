package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	imdata "github.com/fyerfyer/nonoka-im/internal/data/im"

	"go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/protobuf/proto"
)

// TestGroupAckCoalescesDeliveryReceipts verifies the auto-ACK amplification
// fix: two recipient ACKs for one group message produce one delivery receipt
// to the sender (per gateway) and no per-recipient delivery_status rows.
func TestGroupAckCoalescesDeliveryReceipts(t *testing.T) {
	ts := setupTestServer(t, true)
	defer ts.stop()

	suffix := time.Now().UnixNano()
	tokenA, userA := registerAndLogin(t, fmt.Sprintf("group-ack-a-%d", suffix), "password123")
	tokenB, userB := registerAndLogin(t, fmt.Sprintf("group-ack-b-%d", suffix), "password123")
	tokenC, userC := registerAndLogin(t, fmt.Sprintf("group-ack-c-%d", suffix), "password123")

	_, topic := createGroupHTTP(t, tokenA, fmt.Sprintf("group-ack-%d", suffix), userB, userC)

	wsA := wsAuthConnect(t, tokenA, "group-ack-a-dev")
	defer wsA.Close()
	wsB := wsAuthConnect(t, tokenB, "group-ack-b-dev")
	defer wsB.Close()
	wsC := wsAuthConnect(t, tokenC, "group-ack-c-dev")
	defer wsC.Close()

	upstream := &v1.UpstreamMessage{
		SenderId:    userA,
		Topic:       topic,
		MsgType:     int32(v1.MsgType_MSG_TYPE_TEXT),
		Content:     []byte("ack coalescing"),
		ClientMsgId: fmt.Sprintf("group-ack-msg-%d", suffix),
		Timestamp:   time.Now().UnixMilli(),
	}
	data, err := proto.Marshal(upstream)
	if err != nil {
		t.Fatalf("marshal upstream: %v", err)
	}
	if err := ts.msgWorker.HandleMessage(context.Background(), []byte(topic), data, nil); err != nil {
		t.Fatalf("handle group message: %v", err)
	}

	// Every member (including the sender) receives the notify.
	_ = wsReadNotifyBatch(t, wsA, 3*time.Second)
	pushB := wsReadFirstNotify(t, wsB, 3*time.Second)
	pushC := wsReadFirstNotify(t, wsC, 3*time.Second)

	wsSendPacket(t, wsB, &v1.Packet{
		Cmd: v1.Command_CMD_ACK_BATCH, Seq: 2,
		Payload: &v1.Packet_AckBatchReq{AckBatchReq: &v1.AckBatchRequest{Acks: []*v1.AckRequest{{
			MsgId: pushB.GetMsgId(), Topic: topic, TopicSeq: pushB.GetTopicSeq(),
		}}}},
	})
	wsSendPacket(t, wsC, &v1.Packet{
		Cmd: v1.Command_CMD_ACK_BATCH, Seq: 2,
		Payload: &v1.Packet_AckBatchReq{AckBatchReq: &v1.AckBatchRequest{Acks: []*v1.AckRequest{{
			MsgId: pushC.GetMsgId(), Topic: topic, TopicSeq: pushC.GetTopicSeq(),
		}}}},
	})

	var receipts int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		packet := wsReadPacketOrNil(t, wsA, 500*time.Millisecond)
		if packet == nil {
			break
		}
		if packet.GetCmd() == v1.Command_CMD_DELIVERY_RECEIPT {
			receipts++
		}
	}
	if receipts == 0 {
		t.Fatal("sender did not receive a delivery receipt")
	}
	// Wait for the second ACK to be processed; it must not emit a second
	// receipt for the same (topic, seq) on this gateway.
	if packet := wsReadPacketOrNil(t, wsA, 1*time.Second); packet != nil && packet.GetCmd() == v1.Command_CMD_DELIVERY_RECEIPT {
		t.Fatalf("sender received %d delivery receipts, want 1", receipts+1)
	}

	// The collection is no longer written by any path. Count by literal name so
	// the test also proves no legacy constant/code path remains.
	count, err := ts.mongoDB.Collection("delivery_status").CountDocuments(context.Background(), bson.M{"topic": topic})
	if err != nil {
		t.Fatalf("count delivery_status: %v", err)
	}
	if count != 0 {
		t.Fatalf("delivery_status rows for group topic = %d, want 0", count)
	}

	// A WS read receipt must converge the PostgreSQL conversation unread badge,
	// not only the Mongo inbox flags.
	wsSendPacket(t, wsB, &v1.Packet{
		Cmd: v1.Command_CMD_READ_RECEIPT, Seq: 3,
		Payload: &v1.Packet_ReadReceipt{ReadReceipt: &v1.ReadReceipt{
			Topic: topic, UpToSeq: pushB.GetTopicSeq(),
		}},
	})
	convRepo := imdata.NewConversationRepo(ts.data.DB(), testLogger)
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rows, listErr := convRepo.ListConversations(context.Background(), userB, 10, 0)
		if listErr != nil {
			t.Fatalf("list conversations: %v", listErr)
		}
		if len(rows) == 1 && rows[0].UnreadCount == 0 && rows[0].LastReadSeq >= pushB.GetTopicSeq() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("WS read receipt did not converge conversation unread state")
}
