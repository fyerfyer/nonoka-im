package audit

import (
	"context"
	"fmt"
	"time"

	"github.com/go-kratos/kratos/v2/log"
)

const (
	defaultRelayBatchSize = 50
	defaultRelayInterval  = 2 * time.Second
	relayDrainRounds      = 4
	relayBackoffBase      = time.Second
	relayBackoffMax       = 5 * time.Minute
)

// Relay drains the durable audit outbox into audit_events. It is a background
// companion to the synchronous Record path: a business action that already
// committed never depends on the relay succeeding.
type Relay struct {
	Events    Store
	Outbox    OutboxStore
	Log       *log.Helper
	BatchSize int
	Interval  time.Duration
	// Stats is optional; it reports the current outbox backlog after each
	// drain pass.
	Stats func(pending, failed int64, oldestAge time.Duration)
}

// Run loops until the context is canceled. It drains once immediately so a
// process restart does not wait for the first tick.
func (r *Relay) Run(ctx context.Context) {
	if r == nil || r.Outbox == nil {
		return
	}
	interval := r.Interval
	if interval <= 0 {
		interval = defaultRelayInterval
	}
	r.drain(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.drain(ctx)
		}
	}
}

func (r *Relay) drain(ctx context.Context) {
	batch := r.batchSize()
	for i := 0; i < relayDrainRounds; i++ {
		n, err := r.Relay(ctx, batch)
		if err != nil {
			r.log().Warnf("audit outbox relay: %v", err)
			break
		}
		if n < batch {
			break
		}
	}
	if r.Stats != nil && r.Outbox != nil {
		if pending, failed, age, err := r.Outbox.AuditOutboxStats(ctx); err == nil {
			r.Stats(pending, failed, age)
		}
	}
}

// Relay claims up to limit due rows, appends them to audit_events and deletes
// the outbox rows. Insertion is idempotent when the event store implements
// RecordAuditEventOnce, so a crash between append and delete cannot duplicate
// an audit record.
func (r *Relay) Relay(ctx context.Context, limit int) (int, error) {
	if r == nil || r.Events == nil || r.Outbox == nil {
		return 0, nil
	}
	if limit <= 0 {
		limit = r.batchSize()
	}
	items, err := r.Outbox.ClaimAuditOutbox(ctx, limit)
	if err != nil {
		return 0, fmt.Errorf("claim audit outbox: %w", err)
	}
	completed := 0
	for _, item := range items {
		if err := r.append(ctx, item.Event); err != nil {
			retryAt := time.Now().Add(outboxBackoff(item.Attempts))
			if ferr := r.Outbox.FailAuditOutbox(ctx, item.ID, err, retryAt); ferr != nil {
				return completed, fmt.Errorf("audit outbox %d: append: %v; schedule retry: %w", item.ID, err, ferr)
			}
			r.log().Warnf("audit outbox retry scheduled: id=%d attempts=%d err=%v", item.ID, item.Attempts, err)
			continue
		}
		if err := r.Outbox.CompleteAuditOutbox(ctx, item.ID); err != nil {
			return completed, fmt.Errorf("complete audit outbox %d: %w", item.ID, err)
		}
		completed++
	}
	if completed > 0 {
		r.log().Infof("audit outbox relay delivered %d event(s)", completed)
	}
	return completed, nil
}

type idempotentRecorder interface {
	RecordAuditEventOnce(ctx context.Context, event Event) error
}

func (r *Relay) append(ctx context.Context, event Event) error {
	if once, ok := r.Events.(idempotentRecorder); ok {
		return once.RecordAuditEventOnce(ctx, event)
	}
	return r.Events.RecordAuditEvent(ctx, event)
}

func (r *Relay) batchSize() int {
	if r.BatchSize > 0 {
		return r.BatchSize
	}
	return defaultRelayBatchSize
}

func (r *Relay) log() *log.Helper {
	if r != nil && r.Log != nil {
		return r.Log
	}
	return log.NewHelper(log.DefaultLogger)
}

// outboxBackoff grows from one second up to the five minute cap. Attempts is
// the value after the claim increment.
func outboxBackoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	if attempts > 10 {
		attempts = 10
	}
	delay := relayBackoffBase * time.Duration(1<<(attempts-1))
	if delay > relayBackoffMax {
		return relayBackoffMax
	}
	return delay
}
