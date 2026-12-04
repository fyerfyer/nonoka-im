// Package botsdk is the reference Go SDK for Nonoka external bots.
//
// It provides a typed HTTP client, a Standard Webhooks-compatible handler and
// a streaming reply helper. It intentionally depends only on the public HTTP
// contract in docs/reference/bot-protocol.md.
package botsdk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultUserAgent    = "nonoka-botsdk-go/1"
	defaultJSONAttempts = 3

	defaultHTTPClientTimeout   = 30 * time.Second
	defaultMaxIdleConns        = 256
	defaultMaxIdleConnsPerHost = 64
	defaultIdleConnTimeout     = 90 * time.Second
	defaultTLSHandshakeTimeout = 10 * time.Second
	defaultRetryBaseDelay      = 200 * time.Millisecond
	defaultRetryMaxDelay       = 10 * time.Second
	maxServerRetryAfter        = 30 * time.Second
)

// PoolConfig tunes the HTTP connection pool the SDK creates when
// Config.HTTPClient is nil. Zero values use the defaults documented on each
// field. It is ignored when the caller supplies Config.HTTPClient.
type PoolConfig struct {
	// MaxIdleConns is the total number of idle connections kept across hosts.
	// Defaults to 256.
	MaxIdleConns int
	// MaxIdleConnsPerHost is the number of idle connections kept per host.
	// Defaults to 64, high enough for a bot that fans out concurrent sends.
	MaxIdleConnsPerHost int
	// IdleConnTimeout is how long an idle connection is kept. Defaults to 90s.
	IdleConnTimeout time.Duration
	// TLSHandshakeTimeout bounds the TLS handshake. Defaults to 10s.
	TLSHandshakeTimeout time.Duration
}

func (p PoolConfig) withDefaults() PoolConfig {
	if p.MaxIdleConns <= 0 {
		p.MaxIdleConns = defaultMaxIdleConns
	}
	if p.MaxIdleConnsPerHost <= 0 {
		p.MaxIdleConnsPerHost = defaultMaxIdleConnsPerHost
	}
	if p.IdleConnTimeout <= 0 {
		p.IdleConnTimeout = defaultIdleConnTimeout
	}
	if p.TLSHandshakeTimeout <= 0 {
		p.TLSHandshakeTimeout = defaultTLSHandshakeTimeout
	}
	return p
}

type Config struct {
	BaseURL string
	Token   string
	// HTTPClient is optional. The SDK uses a 30s client with a tuned
	// connection pool by default. A caller-supplied client is used as-is:
	// its Timeout and pool settings are not changed.
	HTTPClient *http.Client
	// Transport optionally supplies the RoundTripper used by the client the
	// SDK builds when HTTPClient is nil. When HTTPClient is set, Transport is
	// ignored. The SDK never closes a caller-owned transport.
	Transport http.RoundTripper
	// PoolConfig tunes the connection pool used when HTTPClient and Transport
	// are both nil.
	PoolConfig PoolConfig
	// MaxRetries is the number of additional attempts for JSON requests.
	// Zero uses the default (2, for three total attempts); a negative value
	// disables retries.
	MaxRetries int
	// RetryBaseDelay is the first retry delay; later retries double it up to
	// RetryMaxDelay. Defaults to 200ms. A Retry-After header or API error
	// delay is honored when it is larger, then capped by RetryMaxDelay.
	RetryBaseDelay time.Duration
	// RetryMaxDelay caps a single retry delay. Defaults to 10s.
	RetryMaxDelay time.Duration
	// ReceiptTimeout waits for the durable message id after Send. Zero
	// disables the wait and returns the accepted client message id immediately.
	ReceiptTimeout time.Duration
	UserAgent      string
}

type Client struct {
	baseURL        string
	token          string
	http           *http.Client
	userAgent      string
	receiptTimeout time.Duration
	maxAttempts    int
	retryBaseDelay time.Duration
	retryMaxDelay  time.Duration

	closeOnce sync.Once
}

func New(cfg Config) (*Client, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("botsdk: BaseURL is required")
	}
	if _, err := url.Parse(base); err != nil {
		return nil, fmt.Errorf("botsdk: invalid BaseURL: %w", err)
	}
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, fmt.Errorf("botsdk: Token is required")
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		transport := cfg.Transport
		if transport == nil {
			transport = newPooledTransport(cfg.PoolConfig.withDefaults())
		}
		httpClient = &http.Client{Transport: transport, Timeout: defaultHTTPClientTimeout}
	}
	agent := cfg.UserAgent
	if agent == "" {
		agent = defaultUserAgent
	}
	maxAttempts := defaultJSONAttempts
	switch {
	case cfg.MaxRetries < 0:
		maxAttempts = 1
	case cfg.MaxRetries > 0:
		maxAttempts = 1 + cfg.MaxRetries
	}
	retryBase := cfg.RetryBaseDelay
	if retryBase <= 0 {
		retryBase = defaultRetryBaseDelay
	}
	retryMax := cfg.RetryMaxDelay
	if retryMax <= 0 {
		retryMax = defaultRetryMaxDelay
	}
	if retryMax < retryBase {
		retryMax = retryBase
	}
	return &Client{
		baseURL: base, token: strings.TrimSpace(cfg.Token), http: httpClient,
		userAgent: agent, receiptTimeout: cfg.ReceiptTimeout,
		maxAttempts: maxAttempts, retryBaseDelay: retryBase, retryMaxDelay: retryMax,
	}, nil
}

// Close releases idle HTTP sockets and is idempotent and safe to call from
// multiple goroutines. It never closes a caller-owned transport: in-flight
// requests continue, and the client may still make new requests afterwards.
// Use CloseIdleConnections for an explicit one-off release without the
// idempotent Close bookkeeping.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.CloseIdleConnections()
	})
	return nil
}

// CloseIdleConnections releases idle connections held by the underlying HTTP
// client. It does not interrupt active requests and is safe for concurrent use.
func (c *Client) CloseIdleConnections() {
	if c == nil || c.http == nil {
		return
	}
	c.http.CloseIdleConnections()
}

// newPooledTransport clones the standard transport so proxy, dialer and HTTP/2
// defaults stay intact, then applies the SDK's keep-alive pool settings.
func newPooledTransport(pool PoolConfig) *http.Transport {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		base = &http.Transport{}
	}
	transport := base.Clone()
	if transport.Proxy == nil {
		transport.Proxy = http.ProxyFromEnvironment
	}
	if transport.DialContext == nil {
		dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
		transport.DialContext = dialer.DialContext
	}
	transport.MaxIdleConns = pool.MaxIdleConns
	transport.MaxIdleConnsPerHost = pool.MaxIdleConnsPerHost
	transport.IdleConnTimeout = pool.IdleConnTimeout
	transport.TLSHandshakeTimeout = pool.TLSHandshakeTimeout
	transport.ForceAttemptHTTP2 = true
	return transport
}

type Bot struct {
	ID       string `json:"id"`
	UserID   string `json:"botUserId"`
	Username string `json:"username"`
	Name     string `json:"name"`
}

type SendRequest struct {
	Topic            string   `json:"topic"`
	ClientMsgID      string   `json:"client_msg_id,omitempty"`
	Content          string   `json:"content"`
	MentionedUserIDs []string `json:"mentioned_user_ids,omitempty"`
}

type SendResult struct {
	ClientMsgID string    `json:"client_msg_id"`
	MessageID   string    `json:"message_id,omitempty"`
	TopicSeq    string    `json:"topic_seq,omitempty"`
	AcceptedAt  time.Time `json:"-"`
}

type Message struct {
	MessageID string `json:"messageId"`
	Topic     string `json:"topic"`
	TopicSeq  string `json:"topicSeq"`
	SenderID  string `json:"senderId"`
	Type      string `json:"type"`
	Content   string `json:"content"`
	CreatedAt string `json:"createdAt"`
}

// SendOption mutates request options. Streaming uses the same option type so
// NewStream can reuse options such as WithClientMsgID.
type SendOption func(*requestOptions)

type requestOptions struct {
	clientMsgID string
	mentions    []string
	wait        *time.Duration
	stream      StreamConfig
}

func WithClientMsgID(id string) SendOption {
	return func(o *requestOptions) { o.clientMsgID = id }
}

func WithMentions(ids ...string) SendOption {
	return func(o *requestOptions) { o.mentions = append(o.mentions, ids...) }
}

func WithWait(timeout time.Duration) SendOption {
	return func(o *requestOptions) { o.wait = &timeout }
}

// Me returns the bot identity for the configured token.
func (c *Client) Me(ctx context.Context) (*Bot, error) {
	var response struct {
		Bot Bot `json:"bot"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/v1/bot/me", nil, &response); err != nil {
		return nil, err
	}
	return &response.Bot, nil
}

// Send posts one text message. It retries retryable failures with the same
// client message id, then optionally waits for the durable receipt.
func (c *Client) Send(ctx context.Context, req SendRequest) (SendResult, error) {
	if strings.TrimSpace(req.Topic) == "" || strings.TrimSpace(req.Content) == "" {
		return SendResult{}, fmt.Errorf("botsdk: topic and content are required")
	}
	if strings.TrimSpace(req.ClientMsgID) == "" {
		clientMsgID, err := newClientMsgID()
		if err != nil {
			return SendResult{}, err
		}
		req.ClientMsgID = clientMsgID
	}
	var accepted struct {
		ClientMsgID string `json:"client_msg_id"`
		AcceptedAt  string `json:"accepted_at"`
	}
	if err := c.doJSON(ctx, http.MethodPost, "/v1/bot/messages", req, &accepted); err != nil {
		// The caller needs the idempotency key to retry or look up a message
		// that may have been accepted before the response failed.
		return SendResult{ClientMsgID: req.ClientMsgID}, err
	}
	result := SendResult{ClientMsgID: accepted.ClientMsgID}
	if result.ClientMsgID == "" {
		result.ClientMsgID = req.ClientMsgID
	}
	if parsed, err := time.Parse(time.RFC3339Nano, accepted.AcceptedAt); err == nil {
		result.AcceptedAt = parsed
	}
	if c.receiptTimeout <= 0 {
		return result, nil
	}
	receipt, err := c.waitReceipt(ctx, req.Topic, result.ClientMsgID, c.receiptTimeout)
	if err != nil {
		// The message was accepted; a missing receipt is not a send failure.
		return result, nil
	}
	if receipt != nil {
		result.MessageID = receipt.MessageID
		result.TopicSeq = receipt.TopicSeq
	}
	return result, nil
}

func (c *Client) SendText(ctx context.Context, topic, text string, opts ...SendOption) (SendResult, error) {
	options := requestOptions{}
	for _, opt := range opts {
		opt(&options)
	}
	req := SendRequest{Topic: topic, Content: text, ClientMsgID: options.clientMsgID, MentionedUserIDs: options.mentions}
	if options.wait != nil {
		receipt, err := c.sendAndWait(ctx, req, *options.wait)
		return receipt, err
	}
	return c.Send(ctx, req)
}

func (c *Client) sendAndWait(ctx context.Context, req SendRequest, wait time.Duration) (SendResult, error) {
	if req.ClientMsgID == "" {
		clientMsgID, err := newClientMsgID()
		if err != nil {
			return SendResult{}, err
		}
		req.ClientMsgID = clientMsgID
	}
	var accepted struct {
		ClientMsgID string `json:"client_msg_id"`
	}
	if err := c.doJSON(ctx, http.MethodPost, "/v1/bot/messages", req, &accepted); err != nil {
		return SendResult{ClientMsgID: req.ClientMsgID}, err
	}
	result := SendResult{ClientMsgID: req.ClientMsgID}
	receipt, err := c.waitReceipt(ctx, req.Topic, req.ClientMsgID, wait)
	if err != nil || receipt == nil {
		return result, err
	}
	result.MessageID = receipt.MessageID
	result.TopicSeq = receipt.TopicSeq
	return result, nil
}

// MessageByClientID resolves a previously accepted send. A nil message with a
// nil error means the message is still pending.
func (c *Client) MessageByClientID(ctx context.Context, topic, clientMsgID string, wait time.Duration) (*Message, error) {
	path := "/v1/bot/messages/by-client-id/" + url.PathEscape(clientMsgID)
	query := url.Values{}
	query.Set("topic", topic)
	if wait > 0 {
		query.Set("wait", wait.String())
	}
	path += "?" + query.Encode()
	var response struct {
		MessageID   string `json:"messageId"`
		Topic       string `json:"topic"`
		TopicSeq    string `json:"topicSeq"`
		SenderID    string `json:"senderId"`
		Type        string `json:"type"`
		Content     string `json:"content"`
		CreatedAt   string `json:"createdAt"`
		ClientMsgID string `json:"client_msg_id"`
		Status      string `json:"status"`
	}
	resp, err := c.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusAccepted {
		return nil, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, decodeAPIError(resp)
	}
	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return nil, err
	}
	return &Message{
		MessageID: response.MessageID, Topic: response.Topic, TopicSeq: response.TopicSeq,
		SenderID: response.SenderID, Type: response.Type, Content: response.Content,
		CreatedAt: response.CreatedAt,
	}, nil
}

func (c *Client) waitReceipt(ctx context.Context, topic, clientMsgID string, timeout time.Duration) (*Message, error) {
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, nil
		}
		wait := remaining
		if wait > 3*time.Second {
			wait = 3 * time.Second
		}
		message, err := c.MessageByClientID(ctx, topic, clientMsgID, wait)
		if err != nil {
			return nil, err
		}
		if message != nil {
			return message, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// History returns a backward page of messages visible to the bot.
func (c *Client) History(ctx context.Context, topic string, limit int, beforeSeq uint64) ([]Message, error) {
	query := url.Values{}
	query.Set("topic", topic)
	if limit > 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	if beforeSeq > 0 {
		query.Set("before_seq", strconv.FormatUint(beforeSeq, 10))
	}
	var response struct {
		Messages []Message `json:"messages"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/v1/bot/messages?"+query.Encode(), nil, &response); err != nil {
		return nil, err
	}
	return response.Messages, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, in, out any) error {
	return c.doJSONAttempts(ctx, c.maxAttempts, method, path, in, out, nil)
}

// doJSONAttempts performs a JSON request with exactly the requested number of
// attempts. The explicit count is deliberate: callers such as Stream own their
// retry budget, so the client-level MaxRetries is not applied on top. onRetry
// runs after a retry delay has elapsed and immediately before the next attempt.
func (c *Client) doJSONAttempts(ctx context.Context, attempts int, method, path string, in, out any, onRetry func()) error {
	if attempts < 1 {
		attempts = 1
	}
	var rawBody []byte
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		rawBody = raw
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		var body io.Reader
		if rawBody != nil {
			body = bytes.NewReader(rawBody)
		}
		resp, err := c.do(ctx, method, path, body)
		if err != nil {
			lastErr = err
			if attempt+1 >= attempts || !sleep(ctx, c.retryDelay(attempt)) {
				return lastErr
			}
			if onRetry != nil {
				onRetry()
			}
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			lastErr = decodeAPIError(resp)
			retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
			if retryAfter <= 0 {
				if apiErr, ok := lastErr.(*APIError); ok {
					retryAfter = apiErr.RetryAfter
				}
			}
			if attempt+1 >= attempts || !sleepRetry(ctx, c.retryDelay(attempt), retryAfter, c.retryMaxDelay) {
				return lastErr
			}
			if onRetry != nil {
				onRetry()
			}
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return decodeAPIError(resp)
		}
		defer resp.Body.Close()
		if out == nil {
			return nil
		}
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return lastErr
}

func (c *Client) do(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return c.http.Do(req)
}

type APIError struct {
	StatusCode int
	Code       string
	Message    string
	Retryable  bool
	RetryAfter time.Duration
	RequestID  string
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("botsdk: %s (%d): %s", e.Code, e.StatusCode, e.Message)
}

func decodeAPIError(resp *http.Response) error {
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var body struct {
		Code       string `json:"code"`
		Message    string `json:"message"`
		Retryable  bool   `json:"retryable"`
		RequestID  string `json:"requestId"`
		RetryAfter int64  `json:"retryAfterMs"`
	}
	_ = json.Unmarshal(raw, &body)
	if body.Message == "" {
		body.Message = strings.TrimSpace(string(raw))
	}
	return &APIError{
		StatusCode: resp.StatusCode, Code: body.Code, Message: body.Message,
		Retryable: body.Retryable, RequestID: body.RequestID,
		RetryAfter: retryAfterFromMillis(body.RetryAfter),
	}
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(raw); err == nil && seconds > 0 {
		return capServerRetryAfter(time.Duration(seconds) * time.Second)
	}
	if when, err := http.ParseTime(raw); err == nil {
		if d := time.Until(when); d > 0 {
			return capServerRetryAfter(d)
		}
	}
	return 0
}

// capServerRetryAfter prevents a server-provided Retry-After from stalling a
// caller indefinitely. RetryMaxDelay may impose a smaller limit later.
func capServerRetryAfter(delay time.Duration) time.Duration {
	switch {
	case delay <= 0:
		return 0
	case delay > maxServerRetryAfter:
		return maxServerRetryAfter
	default:
		return delay
	}
}

func retryAfterFromMillis(ms int64) time.Duration {
	if ms <= 0 {
		return 0
	}
	if ms > int64(maxServerRetryAfter/time.Millisecond) {
		return maxServerRetryAfter
	}
	return time.Duration(ms) * time.Millisecond
}

// retryDelay returns the exponential backoff for a zero-based retry attempt.
// The exponential delay gets up to 50% jitter so clients that failed together
// do not retry in lockstep; RetryMaxDelay remains the hard upper bound.
func (c *Client) retryDelay(attempt int) time.Duration {
	delay := c.retryBaseDelay
	for i := 0; i < attempt && delay < c.retryMaxDelay; i++ {
		if delay > c.retryMaxDelay/2 {
			delay = c.retryMaxDelay
			break
		}
		delay *= 2
	}
	if delay > c.retryMaxDelay {
		delay = c.retryMaxDelay
	}
	if delay > 0 {
		delay += time.Duration(rand.Int64N(int64(delay/2) + 1))
	}
	if delay > c.retryMaxDelay {
		delay = c.retryMaxDelay
	}
	return delay
}

func sleepRetry(ctx context.Context, delay, retryAfter, maxDelay time.Duration) bool {
	if retryAfter > delay {
		delay = retryAfter
	}
	if delay > maxDelay {
		delay = maxDelay
	}
	return sleep(ctx, delay)
}

func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func newClientMsgID() (string, error) {
	suffix, err := randHex(6)
	if err != nil {
		return "", fmt.Errorf("botsdk: generate client message id: %w", err)
	}
	return "bot-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + suffix, nil
}
