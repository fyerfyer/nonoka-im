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
	if len(messages) != 3 || cursor != 5 {
		t.Fatalf("messages=%d cursor=%d, want 3/5", len(messages), cursor)
	}

	client.Realtime.handlePacket(pushPacket("p2p_1_2", 6))
	client.Realtime.handlePacket(pushPacket("p2p_1_2", 7))
	client.Realtime.handlePacket(pushPacket("p2p_1_2", 8))
	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
		t.Fatalf("gaps after SyncAndMark = %+v, want none", gaps)
	}
}

func TestConversationSyncAndMarkDoesNotAdvanceToServerNextCursor(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/pull" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		// nextSeq is one past the last returned message. MarkSynced must use
		// the highest applied seq (10), not this cursor (11), or the gap for a
		// missing seq 11 would be lost when 12 arrives.
		_, _ = w.Write([]byte(`{"messages":[
			{"msgId":"1","topic":"p2p_1_2","topicSeq":"1","senderId":"2","timestamp":"1","msgType":1},
			{"msgId":"2","topic":"p2p_1_2","topicSeq":"2","senderId":"2","timestamp":"2","msgType":1},
			{"msgId":"3","topic":"p2p_1_2","topicSeq":"3","senderId":"2","timestamp":"3","msgType":1},
			{"msgId":"4","topic":"p2p_1_2","topicSeq":"4","senderId":"2","timestamp":"4","msgType":1},
			{"msgId":"5","topic":"p2p_1_2","topicSeq":"5","senderId":"2","timestamp":"5","msgType":1},
			{"msgId":"6","topic":"p2p_1_2","topicSeq":"6","senderId":"2","timestamp":"6","msgType":1},
			{"msgId":"7","topic":"p2p_1_2","topicSeq":"7","senderId":"2","timestamp":"7","msgType":1},
			{"msgId":"8","topic":"p2p_1_2","topicSeq":"8","senderId":"2","timestamp":"8","msgType":1},
			{"msgId":"9","topic":"p2p_1_2","topicSeq":"9","senderId":"2","timestamp":"9","msgType":1},
			{"msgId":"10","topic":"p2p_1_2","topicSeq":"10","senderId":"2","timestamp":"10","msgType":1}
		],"hasMore":false,"nextSeq":"11"}`))
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	events, cancel := client.Realtime.Subscribe()
	defer cancel()

	conv := client.Conversations.Get("p2p_1_2")
	messages, cursor, err := conv.SyncAndMark(context.Background(), 0, 100)
	if err != nil {
		t.Fatalf("sync and mark: %v", err)
	}
	if len(messages) != 10 || cursor != 10 {
		t.Fatalf("messages=%d cursor=%d, want 10/10", len(messages), cursor)
	}

	// Seq 11 is missing. If MarkSynced advanced to the server's next cursor
	// (11) the 12 push would look contiguous; it must still report the hole.
	client.Realtime.handlePacket(pushPacket("p2p_1_2", 12))
	gaps := gapsFrom(drainRealtimeEvents(events))
	if len(gaps) != 1 || gaps[0].ExpectedSeq != 11 || gaps[0].GotSeq != 12 {
		t.Fatalf("gaps = %+v, want expected 11 got 12", gaps)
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
