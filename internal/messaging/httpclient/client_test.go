package httpclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/messaging"
)

func TestLookupMessageIDUsesBotReceiptEndpoint(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/bot/messages/by-client-id/client-1" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer token" {
			t.Errorf("missing bot token")
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"status":"pending"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{
			"messageId": "42", "topic": "p2p_1_2", "client_msg_id": "client-1",
		})
	}))
	defer server.Close()

	client := &Client{BaseURL: server.URL, HTTP: server.Client()}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if got := client.lookupMessageID(ctx, "p2p_1_2", "client-1", "token"); got != 42 {
		t.Fatalf("message id = %d, want 42", got)
	}
	if calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2", calls.Load())
	}
}

func TestSendAcceptedDoesNotLookupReceipt(t *testing.T) {
	var posts, lookups atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/message/send":
			posts.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]string{"clientMsgId": "client-1"})
		case strings.HasPrefix(r.URL.Path, "/v1/bot/messages/by-client-id/"):
			lookups.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]string{"messageId": "42"})
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := &Client{
		BaseURL: server.URL,
		HTTP:    server.Client(),
		Token:   func(context.Context) (string, error) { return "token", nil },
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	got, err := client.SendAccepted(ctx, "p2p_1_2", "hello", "client-1")
	if err != nil {
		t.Fatalf("SendAccepted: %v", err)
	}
	if got != 0 {
		t.Fatalf("msg id = %d, want 0 when ACK has no msgId", got)
	}
	if posts.Load() != 1 {
		t.Fatalf("send posts = %d, want 1", posts.Load())
	}
	if lookups.Load() != 0 {
		t.Fatalf("receipt lookups = %d, want 0", lookups.Load())
	}
}

func TestSendAcceptedReturnsACKMessageID(t *testing.T) {
	var lookups atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/send" {
			lookups.Add(1)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"msgId": "99"})
	}))
	defer server.Close()

	client := &Client{
		BaseURL: server.URL,
		HTTP:    server.Client(),
		Token:   func(context.Context) (string, error) { return "token", nil },
	}
	got, err := client.SendAccepted(context.Background(), "p2p_1_2", "hello", "client-1")
	if err != nil {
		t.Fatalf("SendAccepted: %v", err)
	}
	if got != 99 {
		t.Fatalf("msg id = %d, want 99", got)
	}
	if lookups.Load() != 0 {
		t.Fatalf("receipt lookups = %d, want 0", lookups.Load())
	}
}

func TestSendAcceptedClassifiesRetryableStatuses(t *testing.T) {
	cases := []struct {
		status    int
		transient bool
	}{
		{status: http.StatusTooManyRequests, transient: true},
		{status: http.StatusInternalServerError, transient: true},
		{status: http.StatusBadGateway, transient: true},
		{status: http.StatusServiceUnavailable, transient: true},
		{status: http.StatusBadRequest, transient: false},
		{status: http.StatusForbidden, transient: false},
	}
	for _, tc := range cases {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			}))
			defer server.Close()
			client := &Client{
				BaseURL: server.URL,
				HTTP:    server.Client(),
				Token:   func(context.Context) (string, error) { return "token", nil },
			}
			_, err := client.SendAccepted(context.Background(), "p2p_1_2", "hello", "client-1")
			if err == nil {
				t.Fatal("expected send error")
			}
			if got := messaging.IsTransient(err); got != tc.transient {
				t.Fatalf("IsTransient(%v) = %v, want %v", err, got, tc.transient)
			}
		})
	}
}

func TestSendAcceptedWrapsNetworkErrorsAsTransient(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.Close()
	client := &Client{
		BaseURL: server.URL,
		HTTP:    server.Client(),
		Token:   func(context.Context) (string, error) { return "token", nil },
	}
	_, err := client.SendAccepted(context.Background(), "p2p_1_2", "hello", "client-1")
	if err == nil || !messaging.IsTransient(err) {
		t.Fatalf("network error must be transient, got %v", err)
	}
}

func TestSendWithReceiptStillWaitsForLookup(t *testing.T) {
	var posts, lookups atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/message/send":
			posts.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]string{"clientMsgId": "client-1"})
		case strings.HasPrefix(r.URL.Path, "/v1/bot/messages/by-client-id/"):
			lookups.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]string{"messageId": "42"})
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := &Client{
		BaseURL: server.URL,
		HTTP:    server.Client(),
		Token:   func(context.Context) (string, error) { return "token", nil },
	}
	got, err := client.SendWithReceipt(context.Background(), "p2p_1_2", "hello", "client-1")
	if err != nil {
		t.Fatalf("SendWithReceipt: %v", err)
	}
	if got != 42 || posts.Load() != 1 || lookups.Load() != 1 {
		t.Fatalf("got=%d posts=%d lookups=%d, want 42/1/1", got, posts.Load(), lookups.Load())
	}
}
