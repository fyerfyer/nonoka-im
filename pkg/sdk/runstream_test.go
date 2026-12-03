package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunStreamRecoversTerminalStateFromRunDetail(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/agent-runs/7/events":
			_ = json.NewEncoder(w).Encode(map[string]any{"events": []any{}, "nextSeq": 0})
		case "/v1/agent-runs/7":
			_ = json.NewEncoder(w).Encode(AgentRun{
				ID: 7, AgentID: 3, ActorUserID: 11, Topic: "grp_1", Status: "completed",
				ReplyMsgID: 99, ReplyClientMsgID: "agent-7", InputTokens: 10, OutputTokens: 20,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := &Client{http: newAPITransport(server.URL, server.Client(), StaticToken("token"), "")}
	client.Runs = &RunsResource{http: client.http, client: client}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream := client.Runs.Stream(ctx, 7)
	defer stream.Close()

	select {
	case event, ok := <-stream.Events():
		if !ok {
			t.Fatalf("stream closed without terminal event: %v", stream.Err())
		}
		if event.Type != RunEventCompleted {
			t.Fatalf("event type = %q, want completed", event.Type)
		}
		if event.ReplyMsgID != 99 || event.ClientMessageID != "agent-7" {
			t.Fatalf("terminal event missing run fields: %+v", event)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for terminal event")
	}
}

func TestRunStreamCatchesUpOverHTTPWhenRealtimeUnavailable(t *testing.T) {
	var mu sync.Mutex
	var afterSeqs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/agent-runs/7/events":
			after := r.URL.Query().Get("afterSeq")
			mu.Lock()
			afterSeqs = append(afterSeqs, after)
			mu.Unlock()
			if after == "0" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"events": []RunEvent{{
						RunID: 7, Seq: 1, Type: RunEventDelta, Topic: "grp_1", Delta: "a",
					}},
					"nextSeq": 1,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"events": []RunEvent{
					{RunID: 7, Seq: 2, Type: RunEventDelta, Topic: "grp_1", Delta: "b"},
					{RunID: 7, Seq: 3, Type: RunEventCompleted, Topic: "grp_1", ReplyMsgID: 99},
				},
				"nextSeq": 3,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := &Client{http: newAPITransport(server.URL, server.Client(), StaticToken("token"), "")}
	client.Runs = &RunsResource{http: client.http, client: client}
	client.Realtime = newRealtimeClient(Config{}, client.http)
	defer client.Realtime.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	stream := client.Runs.Stream(ctx, 7)
	defer stream.Close()

	started := time.Now()
	var types []RunEventType
	for event := range stream.Events() {
		types = append(types, event.Type)
	}
	want := []RunEventType{RunEventDelta, RunEventDelta, RunEventCompleted}
	if len(types) != len(want) {
		t.Fatalf("events = %v, want %v (err=%v)", types, want, stream.Err())
	}
	for i := range want {
		if types[i] != want[i] {
			t.Fatalf("events = %v, want %v", types, want)
		}
	}
	if elapsed := time.Since(started); elapsed < 1500*time.Millisecond {
		t.Fatalf("completed after %v; expected a 2s HTTP catch-up tick", elapsed)
	}
	mu.Lock()
	gotSeqs := append([]string(nil), afterSeqs...)
	mu.Unlock()
	if len(gotSeqs) < 2 || gotSeqs[0] != "0" || gotSeqs[1] != "1" {
		t.Fatalf("afterSeq calls = %v, want initial 0 then catch-up 1", gotSeqs)
	}
}

func TestRunStreamForwardsHeartbeatsWithoutAdvancingSeq(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/v1/agent-runs/7/events" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"events": []RunEvent{{
				RunID: 7, Seq: 1, Type: RunEventDelta, Topic: "grp_1", Delta: "a",
			}},
			"nextSeq": 1,
		})
	}))
	defer server.Close()

	client := &Client{http: newAPITransport(server.URL, server.Client(), StaticToken("token"), "")}
	client.Runs = &RunsResource{http: client.http, client: client}
	client.Realtime = newRealtimeClient(Config{}, client.http)
	defer client.Realtime.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	stream := client.Runs.Stream(ctx, 7)
	defer stream.Close()

	select {
	case event := <-stream.Events():
		if event.Type != RunEventDelta || event.Seq != 1 {
			t.Fatalf("first event = %+v, want delta seq 1", event)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for the replay event")
	}

	// The RunStream goroutine subscribes right after the initial replay emit.
	deadline := time.Now().Add(time.Second)
	for {
		client.Realtime.mu.Lock()
		subscribers := len(client.Realtime.subs)
		client.Realtime.mu.Unlock()
		if subscribers > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("RunStream did not subscribe to realtime events")
		}
		time.Sleep(5 * time.Millisecond)
	}

	client.Realtime.emit(RealtimeEvent{
		Type: RealtimeAgentRunEvent,
		RunEvent: &RunEvent{
			RunID: 7, Seq: 0, Type: RunEventHeartbeat, Topic: "grp_1", Status: "running",
		},
	})
	client.Realtime.emit(RealtimeEvent{
		Type:     RealtimeAgentRunEvent,
		RunEvent: &RunEvent{RunID: 7, Seq: 2, Type: RunEventCompleted, Topic: "grp_1", ReplyMsgID: 99},
	})

	sawHeartbeat := false
	for event := range stream.Events() {
		switch event.Type {
		case RunEventHeartbeat:
			sawHeartbeat = true
		case RunEventCompleted:
			if !sawHeartbeat {
				t.Fatal("heartbeat was dropped before the terminal event")
			}
			return
		}
	}
	t.Fatalf("stream closed without completed event: %v", stream.Err())
}

func TestRunStreamTerminatesOnNonRetryableNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":"RUN_NOT_FOUND","message":"run not found"}`))
	}))
	defer server.Close()

	client := &Client{http: newAPITransport(server.URL, server.Client(), StaticToken("token"), "")}
	client.Runs = &RunsResource{http: client.http, client: client}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := client.Runs.Stream(ctx, 7)
	defer stream.Close()

	for range stream.Events() {
		t.Fatal("unexpected event on a non-retryable 404")
	}
	if err := stream.Err(); !IsStatus(err, http.StatusNotFound) {
		t.Fatalf("stream error = %v, want 404", err)
	}
}

func TestRunStreamRetries500AndClearsTransientError(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/v1/agent-runs/7/events" {
			http.NotFound(w, r)
			return
		}
		// The initial catch-up makes three attempts (the transport retries a
		// GET twice), so all of them fail. The next 2s poll succeeds and must
		// clear the transient error.
		if calls.Add(1) <= 3 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"code":"INTERNAL","message":"temporary"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"events": []RunEvent{
				{RunID: 7, Seq: 1, Type: RunEventDelta, Topic: "grp_1", Delta: "recovered"},
				{RunID: 7, Seq: 2, Type: RunEventCompleted, Topic: "grp_1", ReplyMsgID: 99},
			},
			"nextSeq": 2,
		})
	}))
	defer server.Close()

	client := &Client{http: newAPITransport(server.URL, server.Client(), StaticToken("token"), "")}
	client.Runs = &RunsResource{http: client.http, client: client}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := client.Runs.Stream(ctx, 7)
	defer stream.Close()

	deadline := time.Now().Add(5 * time.Second)
	sawTransient := false
	for time.Now().Before(deadline) {
		if err := stream.Err(); err != nil {
			sawTransient = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !sawTransient {
		t.Fatal("stream never exposed the transient 500 error")
	}

	var events []RunEvent
	for event := range stream.Events() {
		events = append(events, event)
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("transient error was not cleared: %v", err)
	}
	if len(events) != 2 || events[0].Type != RunEventDelta || events[1].Type != RunEventCompleted {
		t.Fatalf("events = %+v, want delta then completed", events)
	}
}

func TestRunStreamCloseSetsContextErrorAndClosesEvents(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/v1/agent-runs/7/events" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"events":  []RunEvent{{RunID: 7, Seq: 1, Type: RunEventDelta, Topic: "grp_1", Delta: "a"}},
			"nextSeq": 1,
		})
	}))
	defer server.Close()

	client := &Client{http: newAPITransport(server.URL, server.Client(), StaticToken("token"), "")}
	client.Runs = &RunsResource{http: client.http, client: client}
	client.Realtime = newRealtimeClient(Config{}, client.http)
	defer client.Realtime.Close()

	stream := client.Runs.Stream(context.Background(), 7)
	select {
	case event := <-stream.Events():
		if event.Type != RunEventDelta {
			t.Fatalf("first event = %+v", event)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the initial event")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range stream.Events() {
		}
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not close the event channel")
	}
	if err := stream.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("stream error = %v, want context.Canceled", err)
	}
}
