package sdk

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestConversationSyncAndMarkPreventsRepeatedGap(t *testing.T) {
	var lastSeq string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/pull" {
			http.NotFound(w, r)
			return
		}
		lastSeq = r.URL.Query().Get("lastSeq")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"messages":[
			{"msgId":"3","topic":"p2p_1_2","topicSeq":"3","senderId":"2","timestamp":"3","msgType":1},
			{"msgId":"4","topic":"p2p_1_2","topicSeq":"4","senderId":"2","timestamp":"4","msgType":1},
			{"msgId":"5","topic":"p2p_1_2","topicSeq":"5","senderId":"2","timestamp":"5","msgType":1}
		],"hasMore":false,"nextSeq":"6"}`))
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	events, cancel := client.Realtime.Subscribe()
	defer cancel()
	client.Realtime.handlePacket(pushPacket("p2p_1_2", 2))
	client.Realtime.handlePacket(pushPacket("p2p_1_2", 5))
	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 1 {
		t.Fatalf("initial gaps = %d, want 1", len(gaps))
	}

	conv := client.Conversations.Get("p2p_1_2")
	messages, cursor, err := conv.SyncAndMark(context.Background(), 2, 100)
	if err != nil {
		t.Fatalf("sync and mark: %v", err)
	}
	if lastSeq != "2" {
		t.Fatalf("sync lastSeq = %q, want 2", lastSeq)
	}
	if len(messages) != 3 || cursor != 6 {
		t.Fatalf("messages=%d cursor=%d, want 3/6", len(messages), cursor)
	}

	client.Realtime.handlePacket(pushPacket("p2p_1_2", 7))
	client.Realtime.handlePacket(pushPacket("p2p_1_2", 8))
	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
		t.Fatalf("gaps after SyncAndMark = %+v, want none", gaps)
	}
}

func TestConversationSyncAndMarkDoesNotAdvanceOnFailure(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"INVALID","message":"no"}`))
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	events, cancel := client.Realtime.Subscribe()
	defer cancel()
	client.Realtime.handlePacket(pushPacket("p2p_1_2", 5))
	drainRealtimeEvents(events)

	conv := client.Conversations.Get("p2p_1_2")
	if _, _, err := conv.SyncAndMark(context.Background(), 0, 10); err == nil {
		t.Fatal("SyncAndMark succeeded, want error")
	}
	if calls.Load() != 1 {
		t.Fatalf("pull calls = %d, want 1", calls.Load())
	}

	client.Realtime.handlePacket(pushPacket("p2p_1_2", 8))
	gaps := gapsFrom(drainRealtimeEvents(events))
	if len(gaps) != 1 || gaps[0].ExpectedSeq != 6 || gaps[0].GotSeq != 8 {
		t.Fatalf("gaps after failed SyncAndMark = %+v, want expected 6 got 8", gaps)
	}
}
