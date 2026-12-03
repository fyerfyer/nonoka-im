package eino

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/eino/schema"
	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

const completionBody = `{"id":"x","object":"chat.completion","created":1,"model":"test","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`

func TestChatModelUsesConfiguredMaxTokensField(t *testing.T) {
	tests := []struct {
		name       string
		field      string
		wantKey    string
		otherKey   string
		effort     string
		wantEffort string
	}{
		{name: "default max_tokens", field: "", wantKey: "max_tokens", otherKey: "max_completion_tokens"},
		{name: "completion field", field: domain.MaxTokensFieldCompletion, wantKey: "max_completion_tokens", otherKey: "max_tokens"},
		{name: "reasoning effort", field: domain.MaxTokensFieldMaxTokens, wantKey: "max_tokens", otherKey: "max_completion_tokens", effort: "none", wantEffort: "none"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured map[string]any
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				_ = json.Unmarshal(body, &captured)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(completionBody))
			}))
			defer srv.Close()

			engine, err := New(context.Background(), Deps{})
			if err != nil {
				t.Fatal(err)
			}
			m, err := engine.chatModel(context.Background(), port.Input{Model: port.ModelEndpoint{
				BaseURL: srv.URL, APIKey: "provider-key", Model: "test",
				MaxTokens: 64, MaxTokensField: tt.field, ReasoningEffort: tt.effort,
			}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := m.Generate(context.Background(), []*schema.Message{schema.UserMessage("hi")}); err != nil {
				t.Fatalf("generate: %v", err)
			}
			if got, ok := captured[tt.wantKey]; !ok || got == nil {
				t.Fatalf("request missing %s: %v", tt.wantKey, captured)
			}
			if _, ok := captured[tt.otherKey]; ok {
				t.Fatalf("request unexpectedly contains %s: %v", tt.otherKey, captured)
			}
			if tt.wantEffort != "" && captured["reasoning_effort"] != tt.wantEffort {
				t.Fatalf("reasoning_effort = %v, want %q", captured["reasoning_effort"], tt.wantEffort)
			}
		})
	}
}

func TestProviderTransportRetries429ThenSucceeds(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"slow down"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(completionBody))
	}))
	defer srv.Close()

	engine, err := New(context.Background(), Deps{ProviderRetry: ProviderRetryConfig{
		MaxRetries: 1, BaseDelay: 10 * time.Millisecond, MaxDelay: 100 * time.Millisecond,
	}})
	if err != nil {
		t.Fatal(err)
	}
	m, err := engine.chatModel(context.Background(), port.Input{Model: port.ModelEndpoint{
		BaseURL: srv.URL, APIKey: "k", Model: "test", MaxTokens: 16,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Generate(context.Background(), []*schema.Message{schema.UserMessage("hi")}); err != nil {
		t.Fatalf("generate after retry: %v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
}

func TestProviderTransportMapsTypedErrors(t *testing.T) {
	tests := []struct {
		status int
		body   string
		check  func(error) bool
	}{
		{status: http.StatusPaymentRequired, body: `{"error":{"message":"balance exhausted"}}`, check: func(err error) bool {
			var target *domain.BudgetError
			return errors.As(err, &target)
		}},
		{status: http.StatusTooManyRequests, body: `{"error":{"message":"Rate limit reached: resets every 30s"}}`, check: func(err error) bool {
			var target *domain.RateLimitError
			return errors.As(err, &target) && target.RetryAfter >= 30*time.Second
		}},
		{status: http.StatusUnauthorized, body: `{"error":{"message":"bad key"}}`, check: func(err error) bool {
			var target *port.Error
			return errors.As(err, &target) && target.Class == port.ClassInvalidConfig
		}},
		{status: http.StatusNotFound, body: `{"error":{"message":"model missing"}}`, check: func(err error) bool {
			var target *port.Error
			return errors.As(err, &target) && target.Class == port.ClassInvalidConfig
		}},
	}
	for _, tt := range tests {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer srv.Close()
			transport := &providerTransport{base: http.DefaultTransport, retry: ProviderRetryConfig{MaxRetries: 0}}
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL, strings.NewReader(`{}`))
			_, err := transport.RoundTrip(req)
			if err == nil || !tt.check(err) {
				t.Fatalf("error = %T %v", err, err)
			}
		})
	}
}

func TestProviderTransportMapsServerErrorAfterRetries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"overloaded"}}`))
	}))
	defer srv.Close()
	transport := &providerTransport{base: http.DefaultTransport, retry: ProviderRetryConfig{
		MaxRetries: 1, BaseDelay: 10 * time.Millisecond, MaxDelay: 20 * time.Millisecond,
	}}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL, strings.NewReader(`{}`))
	_, err := transport.RoundTrip(req)
	var classed *port.Error
	if !errors.As(err, &classed) || classed.Class != port.ClassModel {
		t.Fatalf("error = %T %v", err, err)
	}
}
