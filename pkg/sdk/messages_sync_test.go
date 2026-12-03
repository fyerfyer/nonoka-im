package sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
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
		if got := r.URL.Query().Get("forward"); got != "true" {
			t.Fatalf("call %d forward=%q want true", calls, got)
		}
		w.Header().Set("Content-Type", "application/json")
		switch calls {
		case 1:
			if got := r.URL.Query().Get("lastSeq"); got != "0" {
				t.Fatalf("first lastSeq=%q want 0", got)
			}
			// nextSeq is one past the returned seq. Sync must resume from the
			// highest applied seq (1), not from this exclusive cursor (2), or
			// message 2 would be skipped.
			_, _ = w.Write([]byte(`{"messages":[{"msgId":"1","topic":"p2p_1_2","topicSeq":"1","senderId":"1","timestamp":"1","msgType":1}],"hasMore":true,"nextSeq":"2"}`))
		case 2:
			if got := r.URL.Query().Get("lastSeq"); got != "1" {
				t.Fatalf("second lastSeq=%q want 1", got)
			}
			_, _ = w.Write([]byte(`{"messages":[{"msgId":"2","topic":"p2p_1_2","topicSeq":"2","senderId":"2","timestamp":"2","msgType":1}],"hasMore":false,"nextSeq":"3"}`))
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
	if len(msgs) != 2 || msgs[0].TopicSeq != 1 || msgs[1].TopicSeq != 2 || cursor != 2 {
		t.Fatalf("messages=%d cursor=%d want seq 1,2 cursor 2", len(msgs), cursor)
	}
}

func TestMessagesSyncFromZeroResumesWithoutDuplicatesOrSkips(t *testing.T) {
	const total = 8
	var lastSeqs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/pull" {
			http.NotFound(w, r)
			return
		}
		if got := r.URL.Query().Get("forward"); got != "true" {
			t.Errorf("forward=%q want true", got)
		}
		lastSeq := r.URL.Query().Get("lastSeq")
		lastSeqs = append(lastSeqs, lastSeq)
		after := uint64(0)
		if lastSeq != "" {
			_, _ = fmt.Sscanf(lastSeq, "%d", &after)
		}
		limit := 100
		_, _ = fmt.Sscanf(r.URL.Query().Get("limit"), "%d", &limit)
		messages := make([]map[string]any, 0, limit)
		for seq := after + 1; seq <= total && len(messages) < limit; seq++ {
			messages = append(messages, map[string]any{
				"msgId": strconv.FormatUint(seq, 10), "topic": "p2p_1_2",
				"topicSeq": strconv.FormatUint(seq, 10), "senderId": "2",
				"timestamp": strconv.FormatUint(seq, 10), "msgType": 1,
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"messages": messages,
			"hasMore":  int(after)+len(messages) < total,
			"nextSeq":  strconv.FormatUint(after+uint64(len(messages))+1, 10),
		})
	}))
	defer server.Close()

	client, err := New(Config{BaseURL: server.URL, TokenSource: StaticToken("token")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	var all []*Message
	cursor := uint64(0)
	for {
		messages, next, err := client.Messages.Sync(context.Background(), "p2p_1_2", cursor, 3)
		if err != nil {
			t.Fatalf("sync from %d: %v", cursor, err)
		}
		if len(messages) > 3 {
			t.Fatalf("sync returned %d messages, want <= 3", len(messages))
		}
		all = append(all, messages...)
		if next == cursor {
			break
		}
		cursor = next
		if uint64(len(all)) >= total {
			break
		}
	}
	if len(all) != total {
		t.Fatalf("messages = %d, want %d (lastSeqs=%v)", len(all), total, lastSeqs)
	}
	for i, message := range all {
		if message.TopicSeq != uint64(i+1) {
			t.Fatalf("message %d seq = %d, want %d (lastSeqs=%v)", i, message.TopicSeq, i+1, lastSeqs)
		}
	}
	if cursor != total {
		t.Fatalf("cursor = %d, want %d", cursor, total)
	}
	if len(lastSeqs) < 3 || lastSeqs[0] != "0" || lastSeqs[1] != "3" || lastSeqs[2] != "6" {
		t.Fatalf("pull lastSeq calls = %v, want 0,3,6,...", lastSeqs)
	}
}
