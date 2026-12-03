package eino

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentmetrics "github.com/fyerfyer/nonoka-im/internal/agent/metrics"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

const (
	maxReplayBody   = 4 << 20 // 4 MiB; chat requests with inline images fit here
	maxErrorBody    = 64 << 10
	minRetryDelay   = 100 * time.Millisecond
	maxFinalRetryAt = 5 * time.Minute
)

// providerTransport maps OpenAI-compatible provider responses to typed
// Nonoka errors, and retries 429/5xx/network failures before Eino sees them.
// Retrying here is safe for the model call: tool execution only starts after a
// successful response, and Eino never replays an already-consumed stream.
type providerTransport struct {
	base     http.RoundTripper
	retry    ProviderRetryConfig
	metrics  *agentmetrics.Metrics
	guard    *providerGuard
	provider string
	baseURL  string
	model    string
}

func (t *providerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	retry := t.retry.normalize()
	body, replayable := replayableRequestBody(req)

	key := providerKey{provider: t.provider, baseURL: t.baseURL, model: t.model}
	release := func() {}
	if t.guard != nil {
		var err error
		release, err = t.guard.acquire(req.Context(), key)
		if err != nil {
			return nil, err
		}
	}
	// The concurrency slot is held for the whole retry sequence and is handed
	// to the response body on success, so a streaming response keeps its slot
	// until the caller closes or drains it.
	bodyOwned := false
	defer func() {
		if !bodyOwned {
			release()
		}
	}()

	for attempt := 0; ; attempt++ {
		attemptReq := requestWithBody(req, body)
		start := time.Now()
		resp, err := base.RoundTrip(attemptReq)
		if t.metrics != nil {
			t.metrics.ObserveProviderLatency(t.provider, t.model, time.Since(start).Seconds())
		}
		if err != nil {
			if attempt < retry.MaxRetries && replayable && retryableNetworkError(err) {
				if t.metrics != nil {
					t.metrics.ObserveProviderRetry(t.provider, "network")
				}
				if serr := sleepContext(req.Context(), retryDelay(attempt, retry)); serr != nil {
					t.guard.abandon(key)
					return nil, serr
				}
				continue
			}
			// Network failures do not count against the circuit, but a
			// half-open probe must be released for the next request.
			t.guard.abandon(key)
			return nil, err
		}
		if t.metrics != nil {
			t.metrics.ObserveProviderRequest(t.provider, t.model, resp.StatusCode)
		}

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			payload := readErrorBody(resp)
			delay := responseRetryDelay(resp, payload, attempt, retry)
			if attempt < retry.MaxRetries && replayable {
				if t.metrics != nil {
					t.metrics.ObserveProviderRetry(t.provider, retryReason(resp.StatusCode))
				}
				if serr := sleepContext(req.Context(), delay); serr != nil {
					t.guard.abandon(key)
					return nil, serr
				}
				continue
			}
			// Retries clamp the wait to MaxDelay; the final typed error keeps
			// the provider's Retry-After (bounded to 5 minutes) so the run can
			// be requeued at the right time. Only an explicit hint extends the
			// circuit cooldown; the typed error fallback is not a hint.
			finalDelay := responseRetryAfter(resp, payload, 60*time.Second)
			t.guard.failure(key, resp.StatusCode, responseRetryAfter(resp, payload, 0))
			return nil, mapProviderError(resp.StatusCode, payload, finalDelay)
		}
		// Any other response proves the endpoint is reachable; a 4xx client or
		// config error must not keep an open circuit from closing.
		t.guard.success(key)
		if resp.StatusCode >= 400 {
			payload := readErrorBody(resp)
			return nil, mapProviderError(resp.StatusCode, payload, 0)
		}
		if resp.Body == nil {
			release()
			bodyOwned = true
		} else {
			resp.Body = &releaseBody{ReadCloser: resp.Body, release: release}
			bodyOwned = true
		}
		return resp, nil
	}
}

func replayableRequestBody(req *http.Request) ([]byte, bool) {
	if req.Body == nil {
		return nil, true
	}
	if req.GetBody != nil {
		r, err := req.GetBody()
		if err != nil {
			return nil, false
		}
		defer r.Close()
		raw, err := io.ReadAll(io.LimitReader(r, maxReplayBody+1))
		if err != nil || len(raw) > maxReplayBody {
			return nil, false
		}
		return raw, true
	}
	if req.ContentLength > maxReplayBody {
		return nil, false
	}
	raw, err := io.ReadAll(io.LimitReader(req.Body, maxReplayBody+1))
	_ = req.Body.Close()
	if err != nil || len(raw) > maxReplayBody {
		return nil, false
	}
	req.Body = io.NopCloser(bytes.NewReader(raw))
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	}
	return raw, true
}

func requestWithBody(req *http.Request, body []byte) *http.Request {
	clone := req.Clone(req.Context())
	if body != nil {
		clone.Body = io.NopCloser(bytes.NewReader(body))
		clone.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(body)), nil
		}
		if clone.ContentLength < 0 || clone.ContentLength != int64(len(body)) {
			clone.ContentLength = int64(len(body))
		}
	}
	return clone
}

func readErrorBody(resp *http.Response) []byte {
	if resp == nil || resp.Body == nil {
		return nil
	}
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	_ = resp.Body.Close()
	return payload
}

func retryableNetworkError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

func retryReason(status int) string {
	if status == http.StatusTooManyRequests {
		return "rate_limit"
	}
	return "server_error"
}

func retryDelay(attempt int, retry ProviderRetryConfig) time.Duration {
	delay := retry.BaseDelay
	for i := 0; i < attempt; i++ {
		delay *= 2
		if delay >= retry.MaxDelay {
			delay = retry.MaxDelay
			break
		}
	}
	if delay > retry.MaxDelay {
		delay = retry.MaxDelay
	}
	if delay <= 0 {
		delay = minRetryDelay
	}
	jitter := time.Duration(rand.Int63n(int64(delay/2) + 1))
	return clampDelay(delay+jitter, minRetryDelay, retry.MaxDelay)
}

func responseRetryDelay(resp *http.Response, payload []byte, attempt int, retry ProviderRetryConfig) time.Duration {
	if d, ok := parseRetryAfter(resp.Header.Get("Retry-After")); ok {
		return clampDelay(d, minRetryDelay, retry.MaxDelay)
	}
	for _, header := range []string{"x-ratelimit-reset-requests", "x-ratelimit-reset-tokens"} {
		if d, ok := parseResetValue(resp.Header.Get(header)); ok {
			return clampDelay(d, minRetryDelay, retry.MaxDelay)
		}
	}
	if d, ok := parseResetMessage(string(payload)); ok {
		return clampDelay(d, minRetryDelay, retry.MaxDelay)
	}
	return retryDelay(attempt, retry)
}

// responseRetryAfter returns the provider's requested wait without clamping to
// the per-attempt retry budget. The caller clamps the final value to a sane
// queue delay before using it in a RateLimitError.
func responseRetryAfter(resp *http.Response, payload []byte, fallback time.Duration) time.Duration {
	if d, ok := parseRetryAfter(resp.Header.Get("Retry-After")); ok && d > 0 {
		return d
	}
	for _, header := range []string{"x-ratelimit-reset-requests", "x-ratelimit-reset-tokens"} {
		if d, ok := parseResetValue(resp.Header.Get(header)); ok {
			return d
		}
	}
	if d, ok := parseResetMessage(string(payload)); ok {
		return d
	}
	return fallback
}

func parseRetryAfter(value string) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if seconds, err := strconv.ParseFloat(value, 64); err == nil {
		if seconds < 0 {
			return 0, false
		}
		return time.Duration(seconds * float64(time.Second)), true
	}
	if when, err := http.ParseTime(value); err == nil {
		if d := time.Until(when); d > 0 {
			return d, true
		}
		return 0, true
	}
	return 0, false
}

func parseResetValue(value string) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if d, err := time.ParseDuration(value); err == nil && d > 0 {
		return d, true
	}
	if seconds, err := strconv.ParseFloat(value, 64); err == nil && seconds > 0 {
		return time.Duration(seconds * float64(time.Second)), true
	}
	return 0, false
}

var resetMessagePattern = regexp.MustCompile(`(?i)(?:retry after|resets? (?:in|every)|try again in)\s*([0-9]+(?:\.[0-9]+)?)\s*(ms|s|m|h)?`)

func parseResetMessage(message string) (time.Duration, bool) {
	m := resetMessagePattern.FindStringSubmatch(message)
	if len(m) != 3 {
		return 0, false
	}
	n, err := strconv.ParseFloat(m[1], 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	unit := time.Second
	switch strings.ToLower(m[2]) {
	case "ms":
		unit = time.Millisecond
	case "m":
		unit = time.Minute
	case "h":
		unit = time.Hour
	}
	return time.Duration(n * float64(unit)), true
}

func clampDelay(d, min, max time.Duration) time.Duration {
	if d < min {
		d = min
	}
	if max > 0 && d > max {
		d = max
	}
	return d
}

func mapProviderError(status int, payload []byte, retryAfter time.Duration) error {
	message := providerErrorMessage(payload)
	switch status {
	case http.StatusPaymentRequired:
		return &domain.BudgetError{Message: withStatus("provider budget is exhausted", status, message)}
	case http.StatusTooManyRequests:
		if retryAfter <= 0 {
			retryAfter = 60 * time.Second
		}
		if retryAfter > maxFinalRetryAt {
			retryAfter = maxFinalRetryAt
		}
		return &domain.RateLimitError{RetryAfter: retryAfter, Message: withStatus("provider is rate limiting requests", status, message)}
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusBadRequest:
		return &port.Error{Class: port.ClassInvalidConfig, Err: fmt.Errorf("provider status %d: %s", status, message)}
	case http.StatusRequestTimeout, http.StatusConflict:
		return &port.Error{Class: port.ClassModel, Err: fmt.Errorf("provider status %d: %s", status, message)}
	}
	if status >= 500 {
		return &port.Error{Class: port.ClassModel, Err: fmt.Errorf("provider status %d: %s", status, message)}
	}
	return &port.Error{Class: port.ClassInvalidConfig, Err: fmt.Errorf("provider status %d: %s", status, message)}
}

func withStatus(prefix string, status int, message string) string {
	if message == "" {
		return fmt.Sprintf("%s (HTTP %d).", prefix, status)
	}
	return fmt.Sprintf("%s: %s", prefix, message)
}

func providerErrorMessage(payload []byte) string {
	if len(payload) == 0 {
		return "empty response"
	}
	var body struct {
		Error struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if json.Unmarshal(payload, &body) == nil {
		if body.Error.Message != "" {
			return body.Error.Message
		}
		if body.Message != "" {
			return body.Message
		}
		if body.Error.Code != "" {
			return body.Error.Code
		}
	}
	text := strings.TrimSpace(string(payload))
	if len(text) > 500 {
		text = text[:500]
	}
	if text == "" {
		return "empty response"
	}
	return text
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
