package realtime

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-kratos/kratos/v2/log"
)

const (
	// DefaultRunEventBatchFlushInterval coalesces per-user events for a short
	// window so a token stream becomes one gRPC call instead of one per chunk.
	DefaultRunEventBatchFlushInterval = 10 * time.Millisecond
	// DefaultRunEventBatchMaxEvents matches the gateway's per-batch limit.
	DefaultRunEventBatchMaxEvents = 64
	// DefaultRunEventBatchMaxBytes matches the gateway's frame budget.
	DefaultRunEventBatchMaxBytes = 256 << 10
)

// ErrRunEventBatcherClosed is returned when events are pushed after Close.
var ErrRunEventBatcherClosed = errors.New("run event batcher closed")

// RunEventBatcherConfig controls buffering. Zero values select the defaults.
type RunEventBatcherConfig struct {
	FlushInterval time.Duration
	MaxEvents     int
	MaxBytes      int
}

func (c RunEventBatcherConfig) withDefaults() RunEventBatcherConfig {
	if c.FlushInterval <= 0 {
		c.FlushInterval = DefaultRunEventBatchFlushInterval
	}
	if c.MaxEvents <= 0 || c.MaxEvents > DefaultRunEventBatchMaxEvents {
		c.MaxEvents = DefaultRunEventBatchMaxEvents
	}
	if c.MaxBytes <= 0 || c.MaxBytes > DefaultRunEventBatchMaxBytes {
		c.MaxBytes = DefaultRunEventBatchMaxBytes
	}
	return c
}

// RunEventBatcher is a RunEventTransport wrapper that aggregates events per
// recipient user and flushes them as ordered batches.
//
// Durable/terminal events and heartbeats flush immediately, so a client never
// waits for the timer before seeing a tool transition or the final state.
// Transient deltas are buffered and may be coalesced or dropped when the
// per-user budget is exhausted; the client can replay them over HTTP and the
// final answer still arrives through the durable message pipeline.
type RunEventBatcher struct {
	next          RunEventTransport
	flushInterval time.Duration
	maxEvents     int
	maxBytes      int
	log           *log.Helper

	mu     sync.Mutex
	queues map[int64]*runEventQueue
	closed bool

	dropped atomic.Uint64
}

type runEventQueue struct {
	userID int64
	// sendMu serializes sends for one user. It is never held while b.mu is
	// acquired by a caller that is not already flushing.
	sendMu sync.Mutex

	// The fields below are guarded by RunEventBatcher.mu.
	events []RunEvent
	bytes  int
	timer  *time.Timer
}

// NewRunEventBatcher wraps next with per-user aggregation. A nil next makes
// the batcher a no-op, which keeps optional transports simple.
func NewRunEventBatcher(next RunEventTransport, cfg RunEventBatcherConfig, logger log.Logger) *RunEventBatcher {
	cfg = cfg.withDefaults()
	b := &RunEventBatcher{
		next:          next,
		flushInterval: cfg.FlushInterval,
		maxEvents:     cfg.MaxEvents,
		maxBytes:      cfg.MaxBytes,
		queues:        map[int64]*runEventQueue{},
	}
	if logger != nil {
		b.log = log.NewHelper(logger)
	}
	return b
}

// PushRunEventsToUser appends events to the user's queue and flushes inline when
// the batch contains a durable/terminal event. It returns the number of events
// accepted (queued, coalesced, or sent) and the first delivery error when an
// inline flush ran.
func (b *RunEventBatcher) PushRunEventsToUser(ctx context.Context, userID int64, events []RunEvent) (int32, error) {
	if b == nil || len(events) == 0 || userID <= 0 {
		return 0, nil
	}

	var immediate bool
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0, ErrRunEventBatcherClosed
	}
	q := b.queues[userID]
	if q == nil {
		q = &runEventQueue{userID: userID}
		b.queues[userID] = q
	}
	accepted := 0
	for _, event := range events {
		if runEventFlushesImmediately(event) {
			immediate = true
		}
		if b.enqueueLocked(q, event) {
			accepted++
		}
	}
	if !immediate {
		if q.timer == nil {
			q.timer = time.AfterFunc(b.flushInterval, func() { b.flushScheduled(userID) })
		}
		b.mu.Unlock()
		return int32(accepted), nil
	}
	b.mu.Unlock()

	// Flush inline. The per-user send lock is always acquired before b.mu, so
	// a timer flush, an inline flush and Close cannot deadlock or reorder.
	q.sendMu.Lock()
	b.mu.Lock()
	if q.timer != nil {
		q.timer.Stop()
		q.timer = nil
	}
	pending := q.events
	q.events = nil
	q.bytes = 0
	b.mu.Unlock()

	var err error
	if len(pending) > 0 {
		_, err = b.flush(ctx, q, pending)
	}
	// Drop idle queues so a long-lived worker serving many users does not
	// retain one empty queue per recipient forever.
	b.mu.Lock()
	b.maybeDeleteQueueLocked(q)
	b.mu.Unlock()
	q.sendMu.Unlock()
	return int32(accepted), err
}

// enqueueLocked adds one event under b.mu. It reports whether the event was
// accepted. Transient deltas may be coalesced with the tail delta of the same
// run or dropped when the per-user budget is full.
func (b *RunEventBatcher) enqueueLocked(q *runEventQueue, event RunEvent) bool {
	size := runEventSize(event)
	transientDelta := event.Type == RunDelta

	if transientDelta && len(q.events) > 0 && (len(q.events) >= b.maxEvents || q.bytes+size > b.maxBytes) {
		last := &q.events[len(q.events)-1]
		if last.RunID == event.RunID && last.Type == RunDelta {
			added := len(event.Delta)
			if q.bytes+added > b.maxBytes {
				b.dropped.Add(1)
				return false
			}
			last.Delta += event.Delta
			q.bytes += added
			return true
		}
		b.dropped.Add(1)
		return false
	}

	q.events = append(q.events, event)
	q.bytes += size
	return true
}

func runEventFlushesImmediately(event RunEvent) bool {
	return event.Type == RunHeartbeat || event.Type.IsDurable() || event.Type.IsTerminal()
}

func (b *RunEventBatcher) flushScheduled(userID int64) {
	b.mu.Lock()
	q := b.queues[userID]
	b.mu.Unlock()
	if q == nil {
		return
	}

	// Acquire the per-user send lock before detaching. A concurrent inline
	// flush either detaches first and sends before us, or waits until this
	// batch is on the wire. q remains valid even if another path deletes it
	// from the map after this batch finishes.
	q.sendMu.Lock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		q.sendMu.Unlock()
		return
	}
	q.timer = nil
	pending := q.events
	q.events = nil
	q.bytes = 0
	b.mu.Unlock()

	if len(pending) > 0 {
		if _, err := b.flush(context.Background(), q, pending); err != nil {
			b.warnf("flush run event batch: user_id=%d events=%d err=%v", userID, len(pending), err)
		}
	}
	b.mu.Lock()
	b.maybeDeleteQueueLocked(q)
	b.mu.Unlock()
	q.sendMu.Unlock()
}

// maybeDeleteQueueLocked removes an idle queue. The caller holds b.mu and the
// queue's sendMu, so a concurrent Push either appended before this check or
// will create a fresh queue after the delete.
func (b *RunEventBatcher) maybeDeleteQueueLocked(q *runEventQueue) {
	if b.closed || q.timer != nil || len(q.events) > 0 {
		return
	}
	if current, ok := b.queues[q.userID]; ok && current == q {
		delete(b.queues, q.userID)
	}
}

// flush chunks and sends one detached batch. The caller owns q.sendMu.
func (b *RunEventBatcher) flush(ctx context.Context, q *runEventQueue, events []RunEvent) (int32, error) {
	if b.next == nil || len(events) == 0 {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// A canceled request context must not lose a terminal event that was
	// already accepted; bound the send instead.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	var delivered int32
	var firstErr error
	for start := 0; start < len(events); {
		end := start
		bytes := 0
		for end < len(events) && end-start < b.maxEvents {
			size := runEventSize(events[end])
			if end > start && bytes+size > b.maxBytes {
				break
			}
			bytes += size
			end++
		}
		if end == start {
			end++
		}
		n, err := b.next.PushRunEventsToUser(ctx, q.userID, events[start:end])
		delivered += n
		if err != nil && firstErr == nil {
			firstErr = err
		}
		start = end
	}
	return delivered, firstErr
}

// Close flushes every queued event and rejects later pushes. It is safe to call
// more than once.
func (b *RunEventBatcher) Close() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	queues := make([]*runEventQueue, 0, len(b.queues))
	for _, q := range b.queues {
		if q.timer != nil {
			q.timer.Stop()
			q.timer = nil
		}
		queues = append(queues, q)
	}
	b.mu.Unlock()

	for _, q := range queues {
		q.sendMu.Lock()
		b.mu.Lock()
		pending := q.events
		q.events = nil
		q.bytes = 0
		b.mu.Unlock()
		if len(pending) > 0 {
			if _, err := b.flush(context.Background(), q, pending); err != nil {
				b.warnf("close run event batch: user_id=%d events=%d err=%v", q.userID, len(pending), err)
			}
		}
		q.sendMu.Unlock()
	}
}

// Dropped returns the number of transient delta events dropped because the
// per-user budget was exhausted.
func (b *RunEventBatcher) Dropped() uint64 {
	if b == nil {
		return 0
	}
	return b.dropped.Load()
}

// runEventSize estimates the encoded size of one event. It is deliberately
// cheap and conservative: the gateway enforces the exact frame budget.
func runEventSize(event RunEvent) int {
	n := 192
	n += len(event.Delta) + len(event.Topic) + len(event.Tool) + len(event.ToolCallID)
	n += len(event.Summary) + len(event.Status) + len(event.ClientMessageID)
	n += len(event.ErrorCode) + len(event.ErrorClass) + len(event.ErrorMessage)
	for _, citation := range event.Citations {
		n += 64 + len(citation.Topic) + len(citation.Snippet)
	}
	return n
}

func (b *RunEventBatcher) warnf(format string, args ...any) {
	if b.log != nil {
		b.log.Warnf(format, args...)
	}
}
