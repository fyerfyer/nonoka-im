package botsdk

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func webhookTestSecret() (string, []byte) {
	key := []byte(strings.Repeat("s", 32))
	return "whsec_" + base64.StdEncoding.EncodeToString(key), key
}

func postSignedWebhook(url, eventID string, body []byte, key []byte) (*http.Response, error) {
	timestamp := time.Now().Unix()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("webhook-id", eventID)
	req.Header.Set("webhook-timestamp", strconv.FormatInt(timestamp, 10))
	req.Header.Set("webhook-signature", "v1,"+signTest(key, eventID, timestamp, body))
	return http.DefaultClient.Do(req)
}

func waitWebhookInFlight(t *testing.T, webhook *Webhook, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		webhook.mu.Lock()
		got := len(webhook.inFlight)
		webhook.mu.Unlock()
		if got == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("in-flight events did not settle at %d", want)
}

func TestWebhookMaxInFlightReturns503(t *testing.T) {
	secret, key := webhookTestSecret()
	webhook, err := NewWebhook(WebhookConfig{
		Secret: secret, Deduper: NewMemoryDeduper(time.Hour, 100), MaxInFlight: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan string, 4)
	release := make(chan struct{})
	var calls atomic.Int32
	webhook.OnMention(func(_ context.Context, event *Event) error {
		calls.Add(1)
		started <- event.ID
		<-release
		return nil
	})
	handler := httptest.NewServer(webhook)
	defer handler.Close()

	bodyFor := func(id string) []byte {
		body, _ := json.Marshal(Event{
			SpecVersion: "1", ID: id, Type: EventMessageMention,
			Data: EventData{Message: &EventMessage{ID: id, Topic: "grp_1", Content: "hello"}},
		})
		return body
	}
	type result struct {
		status int
		err    error
	}
	start := func(id string) <-chan result {
		ch := make(chan result, 1)
		go func() {
			resp, err := postSignedWebhook(handler.URL, id, bodyFor(id), key)
			if err != nil {
				ch <- result{err: err}
				return
			}
			resp.Body.Close()
			ch <- result{status: resp.StatusCode}
		}()
		return ch
	}

	first, second := start("evt_a"), start("evt_b")
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("handlers did not start")
		}
	}

	resp, err := postSignedWebhook(handler.URL, "evt_c", bodyFor("evt_c"), key)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("over-limit status = %d, want 503", resp.StatusCode)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2", calls.Load())
	}

	close(release)
	for i, ch := range []<-chan result{first, second} {
		got := <-ch
		if got.err != nil {
			t.Fatalf("request %d: %v", i, got.err)
		}
		if got.status != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i, got.status)
		}
	}
	waitWebhookInFlight(t, webhook, 0)

	// The rejected event was not acknowledged, so a retry must run it.
	resp, err = postSignedWebhook(handler.URL, "evt_c", bodyFor("evt_c"), key)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("retry status = %d, want 200", resp.StatusCode)
	}
	if calls.Load() != 3 {
		t.Fatalf("handler calls after retry = %d, want 3", calls.Load())
	}
}

func TestWebhookConcurrentDuplicateEvents(t *testing.T) {
	secret, key := webhookTestSecret()
	webhook, err := NewWebhook(WebhookConfig{
		Secret: secret, Deduper: NewMemoryDeduper(time.Hour, 100),
	})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	webhook.OnMention(func(context.Context, *Event) error {
		calls.Add(1)
		close(started)
		<-release
		return nil
	})
	handler := httptest.NewServer(webhook)
	defer handler.Close()

	body, _ := json.Marshal(Event{
		SpecVersion: "1", ID: "evt_dup", Type: EventMessageMention,
		Data: EventData{Message: &EventMessage{ID: "9", Topic: "grp_1", Content: "hello"}},
	})
	firstDone := make(chan *http.Response, 1)
	go func() {
		resp, err := postSignedWebhook(handler.URL, "evt_dup", body, key)
		if err != nil {
			firstDone <- nil
			return
		}
		firstDone <- resp
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first handler did not start")
	}

	const duplicates = 8
	statuses := make(chan int, duplicates)
	for i := 0; i < duplicates; i++ {
		go func() {
			resp, err := postSignedWebhook(handler.URL, "evt_dup", body, key)
			if err != nil {
				statuses <- 0
				return
			}
			resp.Body.Close()
			statuses <- resp.StatusCode
		}()
	}
	for i := 0; i < duplicates; i++ {
		if status := <-statuses; status != http.StatusServiceUnavailable {
			t.Fatalf("concurrent duplicate status = %d, want 503", status)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("handler calls while first is running = %d, want 1", calls.Load())
	}

	close(release)
	first := <-firstDone
	if first == nil {
		t.Fatal("first delivery failed")
	}
	first.Body.Close()
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first delivery status = %d, want 200", first.StatusCode)
	}
	waitWebhookInFlight(t, webhook, 0)

	resp, err := postSignedWebhook(handler.URL, "evt_dup", body, key)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("deduped retry status = %d, want 200", resp.StatusCode)
	}
	if calls.Load() != 1 {
		t.Fatalf("deduped retry ran the handler: calls = %d", calls.Load())
	}
}
