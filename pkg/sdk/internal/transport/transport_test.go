package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type refreshSource struct{ calls atomic.Int32 }

func (*refreshSource) Token(context.Context) (string, error) { return "old", nil }
func (s *refreshSource) Refresh(context.Context) (string, error) {
	s.calls.Add(1)
	return "new", nil
}

func TestClientDoRefreshesAndReplaysBody(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Header.Get("Authorization") != "Bearer new" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(r.Body)
		if buf.String() != "payload" {
			t.Errorf("body = %q", buf.String())
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	source := &refreshSource{}
	client := New(server.URL, server.Client(), source, "")
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, server.URL+"/upload", bytes.NewBufferString("payload"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if source.calls.Load() != 1 || requests.Load() != 2 {
		t.Fatalf("refresh=%d requests=%d", source.calls.Load(), requests.Load())
	}
}

type flakyTransport struct {
	base http.RoundTripper
	n    atomic.Int32
}

func (f *flakyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if f.n.Add(1) == 1 {
		return nil, errors.New("transient connection failure")
	}
	return f.base.RoundTrip(req)
}

func TestDoJSONRetriesNetworkFailure(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	flaky := &flakyTransport{base: server.Client().Transport}
	client := New(server.URL, &http.Client{Transport: flaky}, nil, "")
	var out struct {
		OK bool `json:"ok"`
	}
	if err := client.DoJSON(context.Background(), http.MethodGet, "/resource", nil, nil, &out, true); err != nil {
		t.Fatalf("DoJSON: %v", err)
	}
	if !out.OK || flaky.n.Load() != 2 || requests.Load() != 1 {
		t.Fatalf("ok=%v attempts=%d requests=%d, want retry after network failure", out.OK, flaky.n.Load(), requests.Load())
	}
}

func TestDoJSONPreservesCanceledContext(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := New(server.URL, server.Client(), nil, "")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := client.DoJSON(ctx, http.MethodGet, "/resource", nil, nil, nil, true)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("DoJSON = %v, want context.Canceled", err)
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		t.Fatalf("canceled context was wrapped in APIError: %v", apiErr)
	}
}

func TestDoJSONPreservesDeadlineExceeded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer server.Close()

	client := New(server.URL, server.Client(), nil, "")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := client.DoJSON(ctx, http.MethodGet, "/resource", nil, nil, nil, true)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("DoJSON = %v, want context.DeadlineExceeded", err)
	}
}

func TestDoJSONUnreachableReturnsTypedError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	baseURL := server.URL
	server.Close()

	client := New(baseURL, &http.Client{Timeout: time.Second}, nil, "")
	err := client.DoJSON(context.Background(), http.MethodGet, "/resource", nil, nil, nil, false)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("DoJSON = %v, want *APIError", err)
	}
	if apiErr.Code != "API_UNREACHABLE" || !apiErr.Retryable || apiErr.StatusCode != 0 {
		t.Fatalf("unexpected APIError: %+v", apiErr)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("plain connection failure matched a context error: %v", err)
	}
}

func TestDoJSONHonorsRetryAfterAndCapsIt(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":"RATE_LIMITED","retryable":true,"retryAfterMs":100}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	client := New(server.URL, server.Client(), nil, "")
	started := time.Now()
	var out struct {
		OK bool `json:"ok"`
	}
	if err := client.DoJSON(context.Background(), http.MethodGet, "/resource", nil, nil, &out, true); err != nil {
		t.Fatalf("DoJSON: %v", err)
	}
	if !out.OK || calls.Load() != 2 {
		t.Fatalf("ok=%v calls=%d, want success after one retry", out.OK, calls.Load())
	}
	if elapsed := time.Since(started); elapsed < 80*time.Millisecond {
		t.Fatalf("retried after %v, want to honor the 100ms Retry-After", elapsed)
	}

	resp := &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Status:     "429 Too Many Requests",
		Header:     http.Header{"Retry-After": []string{"3600"}},
		Body:       io.NopCloser(strings.NewReader(`{"code":"RATE_LIMITED"}`)),
	}
	err := DecodeAPIError(resp)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("DecodeAPIError = %T %v, want *APIError", err, err)
	}
	if apiErr.RetryAfter != maxRetryAfter {
		t.Fatalf("RetryAfter = %v, want cap %v", apiErr.RetryAfter, maxRetryAfter)
	}
}

func TestNextRetryDelayJitterAndUpperBound(t *testing.T) {
	for i := 0; i < 50; i++ {
		delay := nextRetryDelay(1, 0)
		if delay < 500*time.Millisecond || delay > 750*time.Millisecond {
			t.Fatalf("attempt 1 delay = %v, want 500-750ms including jitter", delay)
		}
	}
	if got := nextRetryDelay(1, time.Hour); got != maxRetryAfter {
		t.Fatalf("server Retry-After delay = %v, want cap %v", got, maxRetryAfter)
	}
	if got := nextRetryDelay(1, 1500*time.Millisecond); got != 1500*time.Millisecond {
		t.Fatalf("server Retry-After below the cap = %v, want 1.5s", got)
	}
}
