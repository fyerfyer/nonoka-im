package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func observeMax(max *atomic.Int32, value int32) {
	for {
		current := max.Load()
		if value <= current || max.CompareAndSwap(current, value) {
			return
		}
	}
}

func batchTestServer(t *testing.T, active, max *atomic.Int32) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/send" {
			http.NotFound(w, r)
			return
		}
		var body struct {
			ClientMsgID string `json:"clientMsgId"`
			Topic       string `json:"topic"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			return
		}
		current := active.Add(1)
		observeMax(max, current)
		time.Sleep(5 * time.Millisecond)
		defer active.Add(-1)

		w.Header().Set("Content-Type", "application/json")
		if body.Topic == "bad" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":"INVALID","message":"bad topic"}`))
			return
		}
		_, _ = w.Write([]byte(`{"clientMsgId":"` + body.ClientMsgID + `","msgId":"42","timestamp":"1700000000","topicSeq":"7"}`))
	}))
}

func TestMessagesSendBatchLimitsInFlightAndPreservesOrder(t *testing.T) {
	var active, max atomic.Int32
	server := batchTestServer(t, &active, &max)
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	const total = 24
	requests := make([]SendRequest, total)
	for i := range requests {
		requests[i] = SendRequest{Topic: "p2p_1_2", Type: MessageTypeText, Content: []byte("hello")}
	}
	requests[3].ClientMessageID = "explicit-3"

	results, err := client.Messages.SendBatch(context.Background(), requests, BatchOptions{MaxInFlight: 4})
	if err != nil {
		t.Fatalf("send batch: %v", err)
	}
	if len(results) != total {
		t.Fatalf("results = %d, want %d", len(results), total)
	}
	if got := max.Load(); got > 4 {
		t.Fatalf("max in-flight = %d, want <= 4", got)
	} else if got < 2 {
		t.Fatalf("max in-flight = %d, want pipeline concurrency", got)
	}

	seen := make(map[string]struct{}, total)
	for i, item := range results {
		if item.Index != i {
			t.Fatalf("result %d has index %d", i, item.Index)
		}
		if item.Err != nil || item.Result == nil {
			t.Fatalf("result %d: result=%+v err=%v", i, item.Result, item.Err)
		}
		if item.ClientMessageID == "" || item.Result.ClientMessageID != item.ClientMessageID {
			t.Fatalf("result %d lost client id: item=%q result=%q", i, item.ClientMessageID, item.Result.ClientMessageID)
		}
		if _, duplicate := seen[item.ClientMessageID]; duplicate {
			t.Fatalf("duplicate client id %q", item.ClientMessageID)
		}
		seen[item.ClientMessageID] = struct{}{}
	}
	if results[3].ClientMessageID != "explicit-3" {
		t.Fatalf("explicit client id = %q, want explicit-3", results[3].ClientMessageID)
	}
}

func TestMessagesSendBatchAggregatesPerItemErrors(t *testing.T) {
	var active, max atomic.Int32
	server := batchTestServer(t, &active, &max)
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	results, err := client.Messages.SendBatch(context.Background(), []SendRequest{
		{Topic: "p2p_1_2", Type: MessageTypeText, Content: []byte("one")},
		{Topic: "bad", Type: MessageTypeText, Content: []byte("two")},
		{Topic: "p2p_1_2", Type: MessageTypeText, Content: []byte("three")},
	}, BatchOptions{})
	if err != nil {
		t.Fatalf("batch-level error: %v", err)
	}
	if results[0].Err != nil || results[0].Result == nil {
		t.Fatalf("first send failed: %+v", results[0])
	}
	if results[2].Err != nil || results[2].Result == nil {
		t.Fatalf("third send failed: %+v", results[2])
	}
	var sendErr *SendError
	if !errors.As(results[1].Err, &sendErr) {
		t.Fatalf("second result error = %T %v, want SendError", results[1].Err, results[1].Err)
	}
	if results[1].Result != nil || sendErr.ClientMessageID != results[1].ClientMessageID {
		t.Fatalf("second result = %+v", results[1])
	}
}

func TestMessagesSendBatchClampsMaxInFlight(t *testing.T) {
	var active, max atomic.Int32
	server := batchTestServer(t, &active, &max)
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	requests := make([]SendRequest, 48)
	for i := range requests {
		requests[i] = SendRequest{Topic: "p2p_1_2", Type: MessageTypeText, Content: []byte("hello")}
	}
	results, err := client.Messages.SendBatch(context.Background(), requests, BatchOptions{MaxInFlight: 1000})
	if err != nil {
		t.Fatalf("send batch: %v", err)
	}
	for i, item := range results {
		if item.Err != nil {
			t.Fatalf("result %d: %v", i, item.Err)
		}
	}
	if got := max.Load(); got > MaxSendBatchInFlight {
		t.Fatalf("max in-flight = %d, want <= %d", got, MaxSendBatchInFlight)
	}
}

func TestConversationSendBatchUsesConversationTopic(t *testing.T) {
	var wrongTopic atomic.Int32
	var sends atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/send" {
			http.NotFound(w, r)
			return
		}
		var body struct {
			ClientMsgID string `json:"clientMsgId"`
			Topic       string `json:"topic"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			return
		}
		sends.Add(1)
		if body.Topic != "p2p_1_2" {
			wrongTopic.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"clientMsgId":"` + body.ClientMsgID + `","msgId":"42","timestamp":"1700000000","topicSeq":"7"}`))
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	conv := client.Conversations.Get("p2p_1_2")
	results, err := conv.SendBatch(context.Background(), []SendRequest{
		{Type: MessageTypeText, Content: []byte("one")},
		{Type: MessageTypeText, Content: []byte("two")},
	}, BatchOptions{MaxInFlight: 2})
	if err != nil {
		t.Fatalf("conversation batch: %v", err)
	}
	if len(results) != 2 || results[0].Err != nil || results[1].Err != nil {
		t.Fatalf("results: %+v", results)
	}
	if sends.Load() != 2 || wrongTopic.Load() != 0 {
		t.Fatalf("sends=%d wrong topic=%d", sends.Load(), wrongTopic.Load())
	}
}
