package sdk

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMessagesSendCacheKeyedByTopicAndClientMessageID(t *testing.T) {
	var calls []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/send" {
			http.NotFound(w, r)
			return
		}
		var body struct {
			Topic       string `json:"topic"`
			ClientMsgID string `json:"clientMsgId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode send: %v", err)
			return
		}
		calls = append(calls, body.Topic+"/"+body.ClientMsgID)
		msgID, seq := "101", "7"
		if body.Topic == "p2p_1_3" {
			msgID, seq = "102", "9"
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"clientMsgId":"` + body.ClientMsgID + `","msgId":"` + msgID + `","timestamp":"1700000000","topicSeq":"` + seq + `"}`))
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	const id = "shared-client-id"
	first, err := client.Messages.Send(context.Background(), SendRequest{
		Topic: "p2p_1_2", Type: MessageTypeText, Content: []byte("a"), ClientMessageID: id,
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Messages.Send(context.Background(), SendRequest{
		Topic: "p2p_1_3", Type: MessageTypeText, Content: []byte("b"), ClientMessageID: id,
	})
	if err != nil {
		t.Fatal(err)
	}
	if first.MessageID != 101 || first.TopicSeq != 7 {
		t.Fatalf("first result = %+v, want msg 101 seq 7", first)
	}
	if second.MessageID != 102 || second.TopicSeq != 9 {
		t.Fatalf("second result = %+v, want msg 102 seq 9", second)
	}
	if len(calls) != 2 {
		t.Fatalf("send calls = %v, want one per topic", calls)
	}

	// Only the exact (topic, id) pair is cached.
	cached, err := client.Messages.Send(context.Background(), SendRequest{
		Topic: "p2p_1_2", Type: MessageTypeText, Content: []byte("a"), ClientMessageID: id,
	})
	if err != nil {
		t.Fatal(err)
	}
	if cached.MessageID != first.MessageID {
		t.Fatalf("cached result = %+v, want first %+v", cached, first)
	}
	if len(calls) != 2 {
		t.Fatalf("cached send hit the server: %v", calls)
	}
}

func TestRealtimeSendReceiptKeyedByTopicAndClientMessageID(t *testing.T) {
	client := &RealtimeClient{
		subs:     map[uint64]chan RealtimeEvent{},
		receipts: map[sendReceiptKey]chan *SendReceipt{},
	}
	first, cancelFirst, err := client.waitSendReceipt("p2p_1_2", "shared")
	if err != nil {
		t.Fatal(err)
	}
	defer cancelFirst()
	second, cancelSecond, err := client.waitSendReceipt("p2p_1_3", "shared")
	if err != nil {
		t.Fatal(err)
	}
	defer cancelSecond()

	client.resolveSendReceipt(&SendReceipt{
		Topic: "p2p_1_3", ClientMessageID: "shared", MessageID: 102, TopicSeq: 9,
	})
	select {
	case receipt := <-second:
		if receipt.MessageID != 102 || receipt.TopicSeq != 9 {
			t.Fatalf("second receipt = %+v", receipt)
		}
	default:
		t.Fatal("second topic did not receive its receipt")
	}
	select {
	case receipt := <-first:
		t.Fatalf("first topic received the other topic's receipt: %+v", receipt)
	default:
	}
}
