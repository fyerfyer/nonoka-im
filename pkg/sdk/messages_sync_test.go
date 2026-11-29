package sdk

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMessagesSyncPaginatesFromLastSeq(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/pull" {
			http.NotFound(w, r)
			return
		}
		calls++
		w.Header().Set("Content-Type", "application/json")
		switch calls {
		case 1:
			if got := r.URL.Query().Get("lastSeq"); got != "0" {
				t.Fatalf("first lastSeq=%q want 0", got)
			}
			_, _ = w.Write([]byte(`{"messages":[{"msgId":"1","topic":"p2p_1_2","topicSeq":"1","senderId":"1","timestamp":"1","msgType":1}],"hasMore":true,"nextSeq":"1"}`))
		case 2:
			if got := r.URL.Query().Get("lastSeq"); got != "1" {
				t.Fatalf("second lastSeq=%q want 1", got)
			}
			_, _ = w.Write([]byte(`{"messages":[{"msgId":"2","topic":"p2p_1_2","topicSeq":"2","senderId":"2","timestamp":"2","msgType":1}],"hasMore":false,"nextSeq":"2"}`))
		default:
			t.Fatalf("unexpected extra pull call %d", calls)
		}
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	msgs, cursor, err := client.Messages.Sync(context.Background(), "p2p_1_2", 0, 10)
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if len(msgs) != 2 || cursor != 2 {
		t.Fatalf("messages=%d cursor=%d want 2/2", len(msgs), cursor)
	}
}
