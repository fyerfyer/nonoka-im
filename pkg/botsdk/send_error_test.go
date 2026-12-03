package botsdk

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientSendReturnsClientMsgIDOnHTTPError(t *testing.T) {
	var seenID string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/bot/messages" {
			http.NotFound(w, r)
			return
		}
		var body SendRequest
		_ = json.NewDecoder(r.Body).Decode(&body)
		seenID = body.ClientMsgID
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"INVALID_ARGUMENT","message":"bad topic"}`))
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, Token: "nb_test", MaxRetries: -1})
	if err != nil {
		t.Fatal(err)
	}

	result, err := client.Send(context.Background(), SendRequest{
		Topic: "p2p_1_2", Content: "hello", ClientMsgID: "retry-me",
	})
	if err == nil {
		t.Fatal("Send succeeded, want HTTP error")
	}
	if result.ClientMsgID != "retry-me" || seenID != "retry-me" {
		t.Fatalf("result id = %q, server saw %q, want retry-me", result.ClientMsgID, seenID)
	}

	result, err = client.Send(context.Background(), SendRequest{Topic: "p2p_1_2", Content: "hello"})
	if err == nil {
		t.Fatal("Send succeeded, want HTTP error")
	}
	if result.ClientMsgID == "" {
		t.Fatal("generated client message id was lost on error")
	}
	if seenID != result.ClientMsgID {
		t.Fatalf("server saw id %q, result returned %q", seenID, result.ClientMsgID)
	}
}
