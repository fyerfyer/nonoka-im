package app

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentmetrics "github.com/fyerfyer/nonoka-im/internal/agent/metrics"

	"github.com/go-kratos/kratos/v2/log"
)

var (
	// ErrUsageBufferClosed is returned after Close has started.
	ErrUsageBufferClosed = errors.New("usage buffer closed")
	// ErrUsageBufferFull is returned when pending deltas cannot be flushed.
	ErrUsageBufferFull = errors.New("usage buffer full")
)

const (
	defaultUsageFlushInterval = time.Second
	defaultUsageFlushBatch    = 512
	defaultUsageMaxPending    = 10000
)

// UsageAggregateStore is the narrow persistence surface used by the buffer.
type UsageAggregateStore interface {
	AddUsageDeltas(ctx context.Context, deltas []domain.UsageDelta) error
}

// UsageBufferConfig controls coalescing of daily usage updates.
type UsageBufferConfig struct {
	FlushInterval time.Duration
	BatchSize     int
	MaxPending    int
	Metrics       *agentmetrics.Metrics
	Log           *log.Helper
}

func (c UsageBufferConfig) normalized() UsageBufferConfig {
	if c.FlushInterval <= 0 {
		c.FlushInterval = defaultUsageFlushInterval
	}
	if c.BatchSize <= 0 {
		c.BatchSize = defaultUsageFlushBatch
	}
	if c.MaxPending <= 0 {
		c.MaxPending = defaultUsageMaxPending
	}
	return c
}

type usageKey struct {
	day      string
	scope    string
	scopeKey string
}

// UsageBuffer aggregates (day, scope, key) deltas in memory and flushes them
// with one multi-row upsert. The durable agent_usage_events ledger is written
// synchronously before Add, so a lost flush is repairable from the ledger.
type UsageBuffer struct {
	store UsageAggregateStore
	cfg   UsageBufferConfig

	mu      sync.Mutex
	pending map[usageKey]domain.UsageDelta
	closed  bool
	started bool
	wake    chan struct{}
	done    chan struct{}
	loopEnd chan struct{}
	once    sync.Once
}

// NewUsageBuffer creates a buffer. Start must be called to run the periodic
// flusher; Flush/Add also work without Start for tests and one-shot jobs.
func NewUsageBuffer(store UsageAggregateStore, cfg UsageBufferConfig) *UsageBuffer {
	cfg = cfg.normalized()
	return &UsageBuffer{
		store: store, cfg: cfg, pending: make(map[usageKey]domain.UsageDelta),
		wake: make(chan struct{}, 1), done: make(chan struct{}), loopEnd: make(chan struct{}),
	}
}

// Start runs the periodic flusher until ctx is canceled or Close is called.
func (b *UsageBuffer) Start(ctx context.Context) {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.started || b.closed {
		b.mu.Unlock()
		return
	}
	b.started = true
	b.mu.Unlock()
	go func() {
		defer close(b.loopEnd)
		ticker := time.NewTicker(b.cfg.FlushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				b.flushDetached()
				return
			case <-b.done:
				b.flushDetached()
				return
			case <-ticker.C:
				b.flushDetached()
			case <-b.wake:
				b.flushDetached()
			}
		}
	}()
}

// Add merges one delta. It only blocks when the pending map exceeds MaxPending
// and a synchronous flush cannot make room.
func (b *UsageBuffer) Add(ctx context.Context, delta domain.UsageDelta) error {
	return b.AddBatch(ctx, []domain.UsageDelta{delta})
}

// AddBatch merges a group of deltas as one atomic buffer update. Usage
// settlement uses this for the user and agent rows so a failure cannot record
// only half of one model call.
func (b *UsageBuffer) AddBatch(ctx context.Context, deltas []domain.UsageDelta) error {
	if b == nil || len(deltas) == 0 {
		return nil
	}
	for _, delta := range deltas {
		if delta.Scope == "" || delta.ScopeKey == "" {
			return fmt.Errorf("%w: usage delta scope is required", ErrInvalidInput)
		}
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrUsageBufferClosed
	}
	for _, delta := range deltas {
		key := usageKey{day: delta.Day.Format("2006-01-02"), scope: delta.Scope, scopeKey: delta.ScopeKey}
		current, ok := b.pending[key]
		if !ok {
			current = domain.UsageDelta{Day: delta.Day, Scope: delta.Scope, ScopeKey: delta.ScopeKey}
		}
		current.InputTokens += delta.InputTokens
		current.OutputTokens += delta.OutputTokens
		current.CostUSD += delta.CostUSD
		b.pending[key] = current
	}
	size := len(b.pending)
	b.mu.Unlock()

	// Wake the flusher only when the batch threshold is reached. Waking on
	// every Add would collapse the coalescing window to zero and put the hot
	// row back on the request path.
	if size >= b.cfg.BatchSize {
		b.notify()
	}
	if size >= b.cfg.MaxPending {
		if err := b.Flush(ctx); err != nil {
			return fmt.Errorf("%w: %v", ErrUsageBufferFull, err)
		}
		b.mu.Lock()
		full := len(b.pending) >= b.cfg.MaxPending
		b.mu.Unlock()
		if full {
			return ErrUsageBufferFull
		}
	}
	return nil
}

// Pending returns the not-yet-flushed usage for one scope.
func (b *UsageBuffer) Pending(day time.Time, scope, scopeKey string) domain.Usage {
	if b == nil {
		return domain.Usage{}
	}
	key := usageKey{day: day.Format("2006-01-02"), scope: scope, scopeKey: scopeKey}
	b.mu.Lock()
	defer b.mu.Unlock()
	delta, ok := b.pending[key]
	if !ok {
		return domain.Usage{}
	}
	return domain.Usage{
		Day: delta.Day, Scope: delta.Scope, ScopeKey: delta.ScopeKey,
		InputTokens: delta.InputTokens, OutputTokens: delta.OutputTokens, CostUSD: delta.CostUSD,
	}
}

// Len returns the number of pending aggregate keys.
func (b *UsageBuffer) Len() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.pending)
}

// Flush writes all pending deltas in one batch. On failure the batch is merged
// back so a later flush can retry it.
func (b *UsageBuffer) Flush(ctx context.Context) error {
	if b == nil {
		return nil
	}
	batch := b.take()
	if len(batch) == 0 {
		return nil
	}
	start := time.Now()
	err := b.store.AddUsageDeltas(ctx, batch)
	if b.cfg.Metrics != nil {
		b.cfg.Metrics.ObserveUsageFlush(len(batch), time.Since(start).Seconds(), err != nil)
	}
	if err != nil {
		b.restore(batch)
		b.setPendingMetric()
		return err
	}
	b.setPendingMetric()
	return nil
}

func (b *UsageBuffer) flushDetached() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := b.Flush(ctx); err != nil {
		if b.cfg.Metrics != nil {
			b.cfg.Metrics.ObserveUsageFlushError()
		}
		b.log().Warnf("flush agent usage buffer: %v", err)
	}
}

// Close stops the periodic flusher and performs one final flush.
func (b *UsageBuffer) Close(ctx context.Context) error {
	if b == nil {
		return nil
	}
	b.once.Do(func() {
		b.mu.Lock()
		b.closed = true
		started := b.started
		b.mu.Unlock()
		if started {
			close(b.done)
		}
	})
	b.mu.Lock()
	started := b.started
	b.mu.Unlock()
	if started {
		select {
		case <-b.loopEnd:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.Flush(ctx)
}

func (b *UsageBuffer) take() []domain.UsageDelta {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.pending) == 0 {
		return nil
	}
	batch := make([]domain.UsageDelta, 0, len(b.pending))
	for _, delta := range b.pending {
		batch = append(batch, delta)
	}
	b.pending = make(map[usageKey]domain.UsageDelta)
	sort.Slice(batch, func(i, j int) bool {
		if !batch[i].Day.Equal(batch[j].Day) {
			return batch[i].Day.Before(batch[j].Day)
		}
		if batch[i].Scope != batch[j].Scope {
			return batch[i].Scope < batch[j].Scope
		}
		return batch[i].ScopeKey < batch[j].ScopeKey
	})
	return batch
}

func (b *UsageBuffer) restore(batch []domain.UsageDelta) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, delta := range batch {
		key := usageKey{day: delta.Day.Format("2006-01-02"), scope: delta.Scope, scopeKey: delta.ScopeKey}
		current, ok := b.pending[key]
		if !ok {
			current = domain.UsageDelta{Day: delta.Day, Scope: delta.Scope, ScopeKey: delta.ScopeKey}
		}
		current.InputTokens += delta.InputTokens
		current.OutputTokens += delta.OutputTokens
		current.CostUSD += delta.CostUSD
		b.pending[key] = current
	}
}

func (b *UsageBuffer) notify() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *UsageBuffer) setPendingMetric() {
	if b.cfg.Metrics == nil {
		return
	}
	b.mu.Lock()
	size := len(b.pending)
	b.mu.Unlock()
	b.cfg.Metrics.SetUsageBufferPending(size)
}

func (b *UsageBuffer) log() *log.Helper {
	if b.cfg.Log != nil {
		return b.cfg.Log
	}
	return log.NewHelper(log.DefaultLogger)
}
