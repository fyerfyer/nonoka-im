package botsdk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultFlushInterval   = 50 * time.Millisecond
	defaultBatchSize       = 256
	defaultMaxPendingBytes = 64 << 10
	defaultStreamRetries   = 2
	maxRetryDelay          = time.Second
)

var (
	// ErrStreamClosed is returned when writing to a stream that is finalizing,
	// finalized, aborted or closed.
	ErrStreamClosed = errors.New("botsdk: stream is closed")
	// ErrStreamBackpressure is returned by Write when the buffered and
	// unacknowledged bytes would exceed StreamConfig.MaxPendingBytes. The new
	// delta was not accepted: flush the stream and retry the write.
	ErrStreamBackpressure = errors.New("botsdk: stream buffer is full")
)

// StreamConfig tunes how a Stream coalesces deltas into chunk requests.
type StreamConfig struct {
	// FlushInterval is the maximum time a low-rate delta waits before it is
	// sent. Defaults to 50ms.
	FlushInterval time.Duration
	// BatchSize is the number of buffered bytes that trigger a synchronous
	// flush from Write. Defaults to 256.
	BatchSize int
	// MaxPendingBytes bounds the buffered plus unacknowledged bytes. Writes
	// that would exceed it fail with ErrStreamBackpressure. Defaults to 64 KiB.
	MaxPendingBytes int
	// MaxRetries is the number of additional attempts for every chunk or
	// finalize request. Zero uses the default (2); a negative value disables
	// retries.
	MaxRetries int
}

func (c StreamConfig) normalized() StreamConfig {
	if c.FlushInterval <= 0 {
		c.FlushInterval = defaultFlushInterval
	}
	if c.BatchSize <= 0 {
		c.BatchSize = defaultBatchSize
	}
	if c.MaxPendingBytes <= 0 {
		c.MaxPendingBytes = defaultMaxPendingBytes
	}
	switch {
	case c.MaxRetries < 0:
		c.MaxRetries = 0
	case c.MaxRetries == 0:
		c.MaxRetries = defaultStreamRetries
	}
	return c
}

// StreamStats is a point-in-time snapshot of a Stream. BufferedBytes is data
// accepted from Write but not staged for a request yet; PendingBytes is a
// chunk that is in flight or awaiting retry. Flushes counts drain cycles that
// successfully sent at least one chunk, and Chunks counts accepted chunk
// requests. Retries counts automatic request retries plus background flush
// attempts scheduled after a failure. LastError is the most recent chunk or
// finalize error and is cleared by the next successful operation.
type StreamStats struct {
	BufferedBytes int
	PendingBytes  int
	Flushes       uint64
	Chunks        uint64
	Retries       uint64
	LastError     string
}

type streamCounters struct {
	flushes atomic.Uint64
	chunks  atomic.Uint64
	retries atomic.Uint64
}

// StreamOption configures NewStream. It is the same type as SendOption, so
// options such as WithClientMsgID are shared by sends and streams.
type StreamOption = SendOption

// WithStreamConfig applies a complete stream configuration.
func WithStreamConfig(cfg StreamConfig) StreamOption {
	return func(o *requestOptions) { o.stream = cfg }
}

// WithFlushInterval sets the maximum delay before buffered deltas are sent.
func WithFlushInterval(interval time.Duration) StreamOption {
	return func(o *requestOptions) { o.stream.FlushInterval = interval }
}

// WithBatchSize sets the number of bytes that trigger an automatic flush.
func WithBatchSize(size int) StreamOption {
	return func(o *requestOptions) { o.stream.BatchSize = size }
}

// WithMaxPendingBytes bounds buffered and unacknowledged bytes.
func WithMaxPendingBytes(size int) StreamOption {
	return func(o *requestOptions) { o.stream.MaxPendingBytes = size }
}

// WithMaxRetries sets the number of additional attempts per stream request.
// A negative value disables retries.
func WithMaxRetries(retries int) StreamOption {
	return func(o *requestOptions) { o.stream.MaxRetries = retries }
}

// NewStream starts an ephemeral streaming reply.
func (c *Client) NewStream(ctx context.Context, topic string, opts ...StreamOption) (*Stream, error) {
	options := requestOptions{}
	for _, opt := range opts {
		opt(&options)
	}
	if strings.TrimSpace(topic) == "" {
		return nil, fmt.Errorf("botsdk: topic is required")
	}
	clientMsgID := options.clientMsgID
	if clientMsgID == "" {
		generated, err := newClientMsgID()
		if err != nil {
			return nil, err
		}
		clientMsgID = generated
	}
	var response struct {
		StreamID    string `json:"stream_id"`
		ClientMsgID string `json:"client_msg_id"`
	}
	if err := c.doJSON(ctx, http.MethodPost, "/v1/bot/streams", map[string]string{
		"topic": topic, "client_msg_id": clientMsgID,
	}, &response); err != nil {
		return nil, err
	}
	if strings.TrimSpace(response.StreamID) == "" {
		return nil, fmt.Errorf("botsdk: stream response is missing stream_id")
	}
	cfg := options.stream.normalized()
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	s := &Stream{
		client: c, id: response.StreamID, topic: topic, clientMsgID: clientMsgID,
		flushInterval: cfg.FlushInterval, batchSize: cfg.BatchSize,
		maxPendingBytes: cfg.MaxPendingBytes, maxRetries: cfg.MaxRetries,
		wake: make(chan struct{}, 1), done: make(chan struct{}), loopDone: make(chan struct{}),
	}
	// Keep request-scoped values (trace ids, loggers) but not the request
	// cancellation: the flusher must outlive the HTTP handler that created it.
	s.bgCtx, s.cancel = context.WithCancel(context.WithoutCancel(baseCtx))
	go s.flushLoop()
	return s, nil
}

type streamState uint8

const (
	streamOpen streamState = iota
	streamFinalizing
	streamClosed
)

// Stream buffers deltas and posts them in coalesced chunks. Call Finalize with
// the complete text when generation is done, or Abort to discard the reply.
//
// Write, WriteBatch, Flush, Finalize, Abort and Close are safe for concurrent
// use. Only one chunk request is in flight at a time.
type Stream struct {
	client      *Client
	id          string
	topic       string
	clientMsgID string

	flushInterval   time.Duration
	batchSize       int
	maxPendingBytes int
	maxRetries      int

	sendMu sync.Mutex // serializes chunk and finalize requests; guards seq order

	mu         sync.Mutex
	state      streamState
	seq        uint64
	pending    string // staged payload; retried verbatim after a failure
	pendingSeq uint64
	buffer     strings.Builder
	lastErr    string

	stats streamCounters

	bgCtx    context.Context
	cancel   context.CancelFunc
	wake     chan struct{}
	done     chan struct{}
	loopDone chan struct{}
	stopOnce sync.Once
}

func (s *Stream) ID() string          { return s.id }
func (s *Stream) ClientMsgID() string { return s.clientMsgID }

// Stats returns a concurrency-safe snapshot of buffering and transport
// counters. It is safe to call while writes, flushes and finalize are running.
func (s *Stream) Stats() StreamStats {
	if s == nil {
		return StreamStats{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return StreamStats{
		BufferedBytes: s.buffer.Len(),
		PendingBytes:  len(s.pending),
		Flushes:       s.stats.flushes.Load(),
		Chunks:        s.stats.chunks.Load(),
		Retries:       s.stats.retries.Load(),
		LastError:     s.lastErr,
	}
}

// Write appends one delta. It flushes synchronously when the buffered bytes
// reach BatchSize.
//
// A non-nil error may mean that the delta was accepted locally but its chunk
// request failed. In that case the delta stays buffered and is retried by the
// next Flush, Finalize or background flush; do not submit it twice. Errors
// ErrStreamClosed and ErrStreamBackpressure mean the delta was not accepted.
func (s *Stream) Write(ctx context.Context, delta string) error {
	return s.WriteBatch(ctx, delta)
}

// WriteBatch appends deltas and flushes once if the batch crosses BatchSize.
// Empty deltas are ignored.
func (s *Stream) WriteBatch(ctx context.Context, deltas ...string) error {
	added := 0
	for _, delta := range deltas {
		added += len(delta)
	}
	if added == 0 {
		return nil
	}

	s.mu.Lock()
	if s.state != streamOpen {
		s.mu.Unlock()
		return ErrStreamClosed
	}
	if s.bufferedBytesLocked()+added > s.maxPendingBytes {
		s.mu.Unlock()
		return ErrStreamBackpressure
	}
	for _, delta := range deltas {
		if delta != "" {
			s.buffer.WriteString(delta)
		}
	}
	reachedBatch := s.buffer.Len() >= s.batchSize
	s.mu.Unlock()

	s.notify()
	if reachedBatch {
		return s.flush(ctx)
	}
	return nil
}

// Flush posts all buffered deltas immediately. A failed flush keeps the
// unacknowledged payload so a later Flush retries it with the same sequence.
func (s *Stream) Flush(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *Stream) flush(ctx context.Context) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	s.mu.Lock()
	state := s.state
	s.mu.Unlock()
	if state != streamOpen {
		return ErrStreamClosed
	}
	return s.drain(ctx)
}

// drain sends pending and buffered deltas until both are empty. The caller
// must hold sendMu. A failed send leaves pending untouched, so the retry uses
// the same seq and exactly the same delta.
func (s *Stream) drain(ctx context.Context) error {
	sent := 0
	for {
		s.mu.Lock()
		var delta string
		var seq uint64
		switch {
		case s.pending != "":
			delta, seq = s.pending, s.pendingSeq
		case s.buffer.Len() > 0:
			delta = s.buffer.String()
			s.buffer.Reset()
			seq = s.seq + 1
			s.pending, s.pendingSeq = delta, seq
		default:
			s.mu.Unlock()
			if sent > 0 {
				s.stats.flushes.Add(1)
				s.setLastError(nil)
			}
			return nil
		}
		s.mu.Unlock()

		if err := s.sendChunk(ctx, seq, delta); err != nil {
			s.setLastError(err)
			return err
		}
		s.stats.chunks.Add(1)

		s.mu.Lock()
		s.pending = ""
		s.pendingSeq = 0
		s.seq = seq
		s.mu.Unlock()
		sent++
	}
}

func (s *Stream) sendChunk(ctx context.Context, seq uint64, delta string) error {
	return s.client.doJSONAttempts(ctx, 1+s.maxRetries, http.MethodPost,
		"/v1/bot/streams/"+url.PathEscape(s.id)+"/chunks",
		map[string]any{"seq": seq, "delta": delta}, nil,
		func() { s.stats.retries.Add(1) })
}

func (s *Stream) setLastError(err error) {
	s.mu.Lock()
	if err == nil {
		s.lastErr = ""
	} else {
		s.lastErr = err.Error()
	}
	s.mu.Unlock()
}

// Finalize flushes pending deltas and persists the final message. If the
// stream expired, it falls back to a normal send with the same client message
// id, so the operation stays idempotent.
//
// Finalize may be retried after an error. Once a stream is finalizing, Write
// and Flush return ErrStreamClosed.
func (s *Stream) Finalize(ctx context.Context, content string) (SendResult, error) {
	s.mu.Lock()
	switch s.state {
	case streamOpen:
		s.state = streamFinalizing
	case streamFinalizing:
		// Retry after a failed finalize; the server treats finalize as
		// idempotent and keeps the same client message id.
	default:
		s.mu.Unlock()
		return SendResult{}, ErrStreamClosed
	}
	s.mu.Unlock()

	s.sendMu.Lock()
	s.mu.Lock()
	state := s.state
	s.mu.Unlock()
	if state != streamFinalizing {
		// Close or Abort won the race after the state transition above.
		s.sendMu.Unlock()
		return SendResult{}, ErrStreamClosed
	}
	err := s.drain(ctx)
	var result SendResult
	if err == nil {
		result, err = s.requestFinalize(ctx, content)
	}
	if err == nil {
		s.mu.Lock()
		s.state = streamClosed
		s.mu.Unlock()
	}
	s.sendMu.Unlock()
	if err != nil {
		// Stay in streamFinalizing so the caller can retry Finalize.
		return SendResult{}, err
	}

	s.stopLoop()
	return result, nil
}

func (s *Stream) requestFinalize(ctx context.Context, content string) (SendResult, error) {
	var accepted struct {
		ClientMsgID string `json:"client_msg_id"`
		AcceptedAt  string `json:"accepted_at"`
	}
	err := s.client.doJSONAttempts(ctx, 1+s.maxRetries, http.MethodPost,
		"/v1/bot/streams/"+url.PathEscape(s.id)+"/finalize",
		map[string]string{"content": content}, &accepted,
		func() { s.stats.retries.Add(1) })
	if err != nil {
		s.setLastError(err)
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.Code == "STREAM_EXPIRED" {
			result, fallbackErr := s.client.Send(ctx, SendRequest{
				Topic: s.topic, ClientMsgID: s.clientMsgID, Content: content,
			})
			if fallbackErr != nil {
				s.setLastError(fallbackErr)
			} else {
				s.setLastError(nil)
			}
			return result, fallbackErr
		}
		return SendResult{}, err
	}
	s.setLastError(nil)
	result := SendResult{ClientMsgID: accepted.ClientMsgID}
	if result.ClientMsgID == "" {
		result.ClientMsgID = s.clientMsgID
	}
	if s.client.receiptTimeout > 0 {
		if receipt, err := s.client.waitReceipt(ctx, s.topic, result.ClientMsgID, s.client.receiptTimeout); err == nil && receipt != nil {
			result.MessageID = receipt.MessageID
			result.TopicSeq = receipt.TopicSeq
		}
	}
	return result, nil
}

// Abort stops background flushing, discards buffered deltas and removes the
// streaming bubble on connected clients.
func (s *Stream) Abort(ctx context.Context) error {
	s.mu.Lock()
	if s.state == streamClosed {
		s.mu.Unlock()
		s.stopLoop()
		return nil
	}
	s.state = streamClosed
	s.buffer.Reset()
	s.pending = ""
	s.pendingSeq = 0
	s.mu.Unlock()
	s.stopLoop()

	// Wait for an in-flight chunk request; any flush that starts afterwards
	// observes streamClosed and returns ErrStreamClosed.
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	resp, err := s.client.do(ctx, http.MethodDelete, "/v1/bot/streams/"+url.PathEscape(s.id), nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		return nil
	}
	return decodeAPIError(resp)
}

// Close stops background flushing and discards buffered deltas without
// notifying clients. Use Abort to remove the remote stream as well. Close is
// idempotent and safe to call after Finalize or Abort.
func (s *Stream) Close() error {
	s.mu.Lock()
	s.state = streamClosed
	s.buffer.Reset()
	s.pending = ""
	s.pendingSeq = 0
	s.mu.Unlock()
	s.stopLoop()
	return nil
}

func (s *Stream) flushLoop() {
	defer close(s.loopDone)
	timer := time.NewTimer(s.flushInterval)
	defer timer.Stop()
	timerC := timer.C
	failures := 0
	for {
		select {
		case <-s.done:
			return
		case <-s.wake:
			if timerC == nil {
				timerC = resetTimer(timer, s.flushInterval)
			}
		case <-timerC:
			timerC = nil
			err := s.flush(s.bgCtx)
			switch {
			case err == nil:
				failures = 0
			case errors.Is(err, ErrStreamClosed):
				// Finalize/Abort/Close owns the stream now.
			default:
				failures++
			}
			if s.hasPending() && !errors.Is(err, ErrStreamClosed) {
				delay := s.flushInterval
				if failures > 0 {
					delay = retryDelay(s.flushInterval, failures)
					s.stats.retries.Add(1)
				}
				timerC = resetTimer(timer, delay)
			}
		}
	}
}

func (s *Stream) stopLoop() {
	s.stopOnce.Do(func() {
		close(s.done)
		s.cancel()
	})
	<-s.loopDone
}

func (s *Stream) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Stream) hasPending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pending != "" || s.buffer.Len() > 0
}

func (s *Stream) bufferedBytesLocked() int {
	return len(s.pending) + s.buffer.Len()
}

func resetTimer(timer *time.Timer, d time.Duration) <-chan time.Time {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(d)
	return timer.C
}

func retryDelay(base time.Duration, failures int) time.Duration {
	delay := base
	for i := 1; i < failures && delay < maxRetryDelay; i++ {
		delay *= 2
	}
	if delay > maxRetryDelay {
		delay = maxRetryDelay
	}
	return delay
}
