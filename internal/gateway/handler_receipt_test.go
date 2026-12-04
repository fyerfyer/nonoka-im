package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	imapp "github.com/fyerfyer/nonoka-im/internal/im/app"
	domain "github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
	"google.golang.org/protobuf/proto"
)

func TestClaimDeliveryReceiptDeduplicatesByTopicAndSeq(t *testing.T) {
	h := &Handler{receiptDedup: make(map[string]time.Time)}

	if !h.claimDeliveryReceipt("grp_1", 10) {
		t.Fatal("first claim should win")
	}
	if h.claimDeliveryReceipt("grp_1", 10) {
		t.Fatal("duplicate claim should be suppressed")
	}
	if !h.claimDeliveryReceipt("grp_1", 11) {
		t.Fatal("a new seq should be claimable")
	}
	if !h.claimDeliveryReceipt("grp_2", 10) {
		t.Fatal("a different topic should be claimable")
	}

	// Expired entries must not suppress a later delivery receipt.
	h.receiptDedupMu.Lock()
	h.receiptDedup["grp_1\x0012"] = time.Now().Add(-time.Second)
	h.receiptDedupMu.Unlock()
	if !h.claimDeliveryReceipt("grp_1", 12) {
		t.Fatal("expired entry should be reclaimable")
	}
}

func TestClaimDeliveryReceiptsBatchDeduplicates(t *testing.T) {
	h := &Handler{receiptDedup: make(map[string]time.Time)}

	claimed := h.claimDeliveryReceipts("grp_1", []uint64{1, 2, 2, 3})
	if len(claimed) != 3 {
		t.Fatalf("first batch claimed %v, want [1 2 3]", claimed)
	}
	if got := h.claimDeliveryReceipts("grp_1", []uint64{2, 3, 4}); len(got) != 1 || got[0] != 4 {
		t.Fatalf("second batch claimed %v, want [4]", got)
	}
}

func TestClaimDeliveryReceiptBoundedMap(t *testing.T) {
	h := &Handler{receiptDedup: make(map[string]time.Time)}
	for i := uint64(1); i <= 12001; i++ {
		h.claimDeliveryReceipt("grp_hot", i)
	}
	h.receiptDedupMu.Lock()
	size := len(h.receiptDedup)
	h.receiptDedupMu.Unlock()
	if size > 20000 {
		t.Fatalf("dedup map grew to %d entries", size)
	}
}

// receiptTestReader embeds the full MessageReader interface so tests only
// implement the few methods the receipt paths reach.
type receiptTestReader struct {
	imapp.MessageReader
	msg       domain.InboxMessage
	loadErr   error
	senderID  int64
	ackedSeq  atomic.Uint64
	readUpTo  atomic.Uint64
	readCalls atomic.Int32
}

func (r *receiptTestReader) GetMessageForUser(context.Context, int64, string, int64) (domain.InboxMessage, error) {
	return r.msg, r.loadErr
}

func (r *receiptTestReader) GetMessageForUserBySeq(_ context.Context, _ int64, _ string, topicSeq uint64) (domain.InboxMessage, error) {
	if r.loadErr != nil {
		return domain.InboxMessage{}, r.loadErr
	}
	if r.msg.TopicSeq != topicSeq {
		return domain.InboxMessage{}, domain.ErrNotFound
	}
	return r.msg, nil
}

func (r *receiptTestReader) UpdateDeliveryStatus(_ context.Context, _ int64, _ string, topicSeq uint64) error {
	r.ackedSeq.Store(topicSeq)
	return nil
}

func (r *receiptTestReader) GetMessageSender(context.Context, string, uint64) (int64, error) {
	return r.senderID, nil
}

type allowAllMembers struct{}

func (allowAllMembers) IsGroupMember(context.Context, string, int64) (bool, error) {
	return true, nil
}

func (r *receiptTestReader) UpdateReadStatus(_ context.Context, _ int64, _ string, upToSeq uint64) error {
	r.readUpTo.Store(upToSeq)
	r.readCalls.Add(1)
	return nil
}

func newReceiptTestHandler(t *testing.T, reader *receiptTestReader) (*Handler, *Manager, *metrics.Metrics) {
	t.Helper()
	logger := log.NewStdLogger(io.Discard)
	m := metrics.NewMetrics()
	mgr := NewManager(logger, m)
	h := NewHandler(mgr, nil, nil, &imapp.QueryService{
		Reader: reader, Authorizer: allowAllAuthorizer{}, MemberChecker: allowAllMembers{},
	}, []byte("secret"), HeartbeatConfig{Interval: 30 * time.Second, Timeout: 90 * time.Second}, logger, m)
	return h, mgr, m
}

func readDeliveryReceipt(t *testing.T, c *Connection) *v1.DeliveryReceipt {
	t.Helper()
	select {
	case data := <-c.controlCh:
		var pkt v1.Packet
		if err := proto.Unmarshal(data, &pkt); err != nil {
			t.Fatalf("unmarshal receipt: %v", err)
		}
		return pkt.GetDeliveryReceipt()
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a delivery receipt")
		return nil
	}
}

func hasClaim(h *Handler, topic string, seq uint64) bool {
	h.receiptDedupMu.Lock()
	defer h.receiptDedupMu.Unlock()
	_, ok := h.receiptDedup[topic+"\x00"+strconv.FormatUint(seq, 10)]
	return ok
}

func TestProcessAckUsesCanonicalMessageID(t *testing.T) {
	reader := &receiptTestReader{
		msg:      domain.InboxMessage{Message: domain.Message{ID: 222, Topic: "p2p_1_2", TopicSeq: 5, SenderID: 2}, UserID: 1},
		senderID: 2,
	}
	h, mgr, _ := newReceiptTestHandler(t, reader)
	sender := NewConnection(nil, "sender", 0, 0, nil)
	sender.SetAuthed(2, "sender-dev")
	mgr.Add(sender)

	h.processAck(context.Background(), 1, &v1.AckRequest{
		MsgId: 222, Topic: "p2p_2_1", TopicSeq: 5,
	})
	if got := reader.ackedSeq.Load(); got != 5 {
		t.Fatalf("acked seq = %d, want 5", got)
	}
	receipt := readDeliveryReceipt(t, sender)
	if receipt.GetMsgId() != 222 || receipt.GetTopicSeq() != 5 || receipt.GetTopic() != "p2p_1_2" {
		t.Fatalf("receipt = %v, want canonical topic/seq/msg_id", receipt)
	}
}

func TestProcessAckIgnoresClientMessageIDAndRejectsUnknownSeq(t *testing.T) {
	// The client msg_id is deliberately wrong; topic_seq is authoritative.
	reader := &receiptTestReader{
		msg:      domain.InboxMessage{Message: domain.Message{ID: 222, Topic: "p2p_1_2", TopicSeq: 5, SenderID: 2}, UserID: 1},
		senderID: 2,
	}
	h, _, _ := newReceiptTestHandler(t, reader)
	h.processAck(context.Background(), 1, &v1.AckRequest{MsgId: 111, Topic: "p2p_2_1", TopicSeq: 5})
	if got := reader.ackedSeq.Load(); got != 5 {
		t.Fatalf("canonical seq ack = %d, want 5", got)
	}

	// A seq the recipient never had must not be acknowledged.
	reader2 := &receiptTestReader{
		msg:      domain.InboxMessage{Message: domain.Message{ID: 222, Topic: "p2p_1_2", TopicSeq: 5, SenderID: 2}, UserID: 1},
		senderID: 2,
	}
	h2, _, _ := newReceiptTestHandler(t, reader2)
	h2.processAck(context.Background(), 1, &v1.AckRequest{Topic: "p2p_2_1", TopicSeq: 9})
	if got := reader2.ackedSeq.Load(); got != 0 {
		t.Fatalf("unknown seq was acknowledged: %d", got)
	}
}

func markGroupPushes(c *Connection, topic string, seqs ...uint64) {
	msgs := make([]*v1.MessagePush, 0, len(seqs))
	for _, seq := range seqs {
		msgs = append(msgs, &v1.MessagePush{MsgId: int64(900 + seq), Topic: topic, TopicSeq: seq})
	}
	c.MarkPushedMessages(topic, msgs)
}

func ackBatchPacket(topic string, acks ...*v1.AckRequest) *v1.Packet {
	return &v1.Packet{
		Cmd:     v1.Command_CMD_ACK_BATCH,
		Payload: &v1.Packet_AckBatchReq{AckBatchReq: &v1.AckBatchRequest{Acks: acks}},
	}
}

func TestGroupAckUsesCanonicalPushedMsgID(t *testing.T) {
	reader := &receiptTestReader{senderID: 2}
	h, mgr, _ := newReceiptTestHandler(t, reader)
	sender := NewConnection(nil, "group-sender", 0, 0, nil)
	sender.SetAuthed(2, "sender-dev")
	mgr.Add(sender)

	c := NewConnection(nil, "group-recipient", 0, 0, nil)
	c.SetAuthed(1, "recipient-dev")
	markGroupPushes(c, "grp_1", 5)

	// The client supplies a bogus msg_id; the receipt must still carry the
	// canonical id observed on the pushed frame.
	h.handleAckBatch(context.Background(), c, ackBatchPacket("grp_1", &v1.AckRequest{
		MsgId: 999999, Topic: "grp_1", TopicSeq: 5,
	}))
	receipt := readDeliveryReceipt(t, sender)
	if receipt.GetMsgId() != 905 {
		t.Fatalf("receipt msg_id = %d, want canonical 905", receipt.GetMsgId())
	}
	if !hasClaim(h, "grp_1", 5) {
		t.Fatal("valid group ACK was not claimed")
	}
}

func TestGroupAckRejectsOutOfRangeSeq(t *testing.T) {
	reader := &receiptTestReader{}
	h, _, _ := newReceiptTestHandler(t, reader)
	c := NewConnection(nil, "group-out-of-range", 0, 0, nil)
	c.SetAuthed(1, "dev")
	markGroupPushes(c, "grp_1", 5)

	h.handleAckBatch(context.Background(), c, ackBatchPacket("grp_1", &v1.AckRequest{
		MsgId: 905, Topic: "grp_1", TopicSeq: 10,
	}))
	if hasClaim(h, "grp_1", 10) || hasClaim(h, "grp_1", 5) {
		t.Fatal("out-of-range ACK batch must be rejected as a whole")
	}
}

func TestGroupAckBatchRejectsOversizedFrame(t *testing.T) {
	reader := &receiptTestReader{}
	h, _, _ := newReceiptTestHandler(t, reader)
	c := NewConnection(nil, "group-oversized", 0, 0, nil)
	c.SetAuthed(1, "dev")
	markGroupPushes(c, "grp_1", 5)

	acks := make([]*v1.AckRequest, 257)
	for i := range acks {
		acks[i] = &v1.AckRequest{MsgId: 905, Topic: "grp_1", TopicSeq: 5}
	}
	h.handleAckBatch(context.Background(), c, ackBatchPacket("grp_1", acks...))
	if hasClaim(h, "grp_1", 5) {
		t.Fatal("oversized ACK batch must be ignored")
	}
}

func TestReceiptRateLimitIsPerConnection(t *testing.T) {
	reader := &receiptTestReader{}
	h, _, m := newReceiptTestHandler(t, reader)
	h.SetAckRateLimit(0.001, 1)

	c := NewConnection(nil, "rate-limited", 0, 0, nil)
	c.SetAuthed(1, "dev")
	markGroupPushes(c, "grp_1", 1, 2, 3)

	h.handleAck(context.Background(), c, &v1.Packet{
		Cmd: v1.Command_CMD_ACK,
		Payload: &v1.Packet_AckReq{AckReq: &v1.AckRequest{
			MsgId: 901, Topic: "grp_1", TopicSeq: 1,
		}},
	})
	if !hasClaim(h, "grp_1", 1) {
		t.Fatal("first ACK should pass the bucket")
	}
	h.handleAck(context.Background(), c, &v1.Packet{
		Cmd: v1.Command_CMD_ACK,
		Payload: &v1.Packet_AckReq{AckReq: &v1.AckRequest{
			MsgId: 902, Topic: "grp_1", TopicSeq: 2,
		}},
	})
	if hasClaim(h, "grp_1", 2) {
		t.Fatal("rate-limited ACK must not be processed")
	}

	// A different connection owns a separate bucket.
	other := NewConnection(nil, "rate-limited-other", 0, 0, nil)
	other.SetAuthed(1, "dev-other")
	markGroupPushes(other, "grp_1", 2)
	h.handleAck(context.Background(), other, &v1.Packet{
		Cmd: v1.Command_CMD_ACK,
		Payload: &v1.Packet_AckReq{AckReq: &v1.AckRequest{
			MsgId: 902, Topic: "grp_1", TopicSeq: 2,
		}},
	})
	if !hasClaim(h, "grp_1", 2) {
		t.Fatal("other connection should not inherit the rate limit")
	}

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "nonoka_gateway_receipt_rate_limited_total 1") {
		t.Fatalf("receipt rate-limit metric missing:\n%s", rec.Body.String())
	}
}

func TestGroupReadReceiptRejectsAboveHighWaterMark(t *testing.T) {
	reader := &receiptTestReader{}
	h, _, _ := newReceiptTestHandler(t, reader)
	c := NewConnection(nil, "read-receipt", 0, 0, nil)
	c.SetAuthed(1, "dev")
	markGroupPushes(c, "grp_1", 5)

	h.handleReadReceipt(context.Background(), c, &v1.Packet{
		Cmd: v1.Command_CMD_READ_RECEIPT,
		Payload: &v1.Packet_ReadReceipt{ReadReceipt: &v1.ReadReceipt{
			Topic: "grp_1", UpToSeq: 10,
		}},
	})
	time.Sleep(50 * time.Millisecond)
	if got := reader.readCalls.Load(); got != 0 {
		t.Fatalf("out-of-range read receipt reached storage %d times", got)
	}

	h.handleReadReceipt(context.Background(), c, &v1.Packet{
		Cmd: v1.Command_CMD_READ_RECEIPT,
		Payload: &v1.Packet_ReadReceipt{ReadReceipt: &v1.ReadReceipt{
			Topic: "grp_1", UpToSeq: 5,
		}},
	})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if reader.readCalls.Load() == 1 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("valid read receipt was not processed")
}
