package sdk

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestMessagesGetByClientID(t *testing.T) {
	var gotTopic, gotClientID string
	var pullCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/message/by-client-id":
			gotTopic = r.URL.Query().Get("topic")
			gotClientID = r.URL.Query().Get("clientMsgId")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"clientMsgId":"client-1","msgId":"42","timestamp":"1700000000","topicSeq":"7"}`))
		case "/v1/message/pull":
			pullCalls.Add(1)
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	result, err := client.Messages.GetByClientID(context.Background(), "p2p_1_2", "client-1")
	if err != nil {
		t.Fatalf("get by client id: %v", err)
	}
	if gotTopic != "p2p_1_2" || gotClientID != "client-1" {
		t.Fatalf("query topic=%q clientMsgId=%q", gotTopic, gotClientID)
	}
	if result.MessageID != 42 || result.TopicSeq != 7 || !result.Confirmed || result.ClientMessageID != "client-1" {
		t.Fatalf("unexpected result: %+v", result)
	}
	if pullCalls.Load() != 0 {
		t.Fatalf("GetByClientID used %d pull calls, want 0", pullCalls.Load())
	}
}

func TestMessagesLookupSentUsesByClientIDEndpoint(t *testing.T) {
	var calls atomic.Int32
	var pulls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/message/by-client-id":
			calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"clientMsgId":"client-1","msgId":"42","timestamp":"1700000000","topicSeq":"7"}`))
		case "/v1/message/pull":
			pulls.Add(1)
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	result := client.Messages.lookupSent(context.Background(), "p2p_1_2", "client-1")
	if result == nil {
		t.Fatal("lookupSent returned nil")
	}
	if result.MessageID != 42 || result.TopicSeq != 7 || !result.Confirmed {
		t.Fatalf("unexpected result: %+v", result)
	}
	if calls.Load() != 1 {
		t.Fatalf("by-client-id calls = %d, want 1", calls.Load())
	}
	if pulls.Load() != 0 {
		t.Fatalf("lookupSent used %d pull calls, want 0", pulls.Load())
	}
}

func TestMessagesLookupSentRetriesBoundedAndReturnsNil(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/by-client-id" {
			http.NotFound(w, r)
			return
		}
		if calls.Add(1) < 3 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":"NOT_FOUND","message":"not persisted yet"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"clientMsgId":"client-1","msgId":"42","timestamp":"1700000000","topicSeq":"7"}`))
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	result := client.Messages.lookupSent(context.Background(), "p2p_1_2", "client-1")
	if result == nil || result.MessageID != 42 {
		t.Fatalf("lookupSent after retries = %+v, want msg 42", result)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("by-client-id calls = %d, want 3", got)
	}
}
