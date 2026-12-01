package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"nonoka-im/internal/agent/domain"
	"nonoka-im/internal/agent/executor"
	"nonoka-im/internal/agent/metrics"
	"nonoka-im/internal/agent/sweeper"
	kafkax "nonoka-im/internal/kafka"
	"nonoka-im/internal/messaging"

	"github.com/go-kratos/kratos/v2/log"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Worker owns the agent trigger consumer, the queued-run replay loop and the
// fixed-size execution pool. It implements Kratos transport.Server so the
// process lifecycle is managed by kratos.App.
type Worker struct {
	Store      RunQueue
	Dispatcher *Dispatcher
	Executor   *executor.Executor
	Sweeper    *sweeper.Sweeper
	Consumer   *kafkax.Consumer
	Metrics    *metrics.Metrics
	Log        *log.Helper

	RunWorkers     int
	QueuedPoll     time.Duration
	QueueSize      int
	ClaimBatchSize int
	MetricsEvery   time.Duration
	// StopGrace bounds how long Stop waits for in-flight runs to release their
	// safe leases before returning. The sweeper handles anything left behind.
	StopGrace  time.Duration
	Background []func(context.Context)

	work     chan *domain.AgentRun
	active   atomic.Int64
	cancel   context.CancelFunc
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// Start implements transport.Server. It starts the pool and background loops,
// then blocks on the Kafka consumer until the context is canceled.
func (w *Worker) Start(ctx context.Context) error {
	runCtx, cancel := w.withCancel(ctx)
	defer cancel()
	queueSize := w.QueueSize
	if queueSize <= 0 {
		queueSize = 256
	}
	w.work = make(chan *domain.AgentRun, queueSize)
	workers := w.RunWorkers
	if workers < 1 {
		workers = 1
	}
	for i := 0; i < workers; i++ {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.runLoop(runCtx)
		}()
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.replayLoop(runCtx)
	}()
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.metricsLoop(runCtx)
	}()
	if w.Sweeper != nil {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.Sweeper.Run(runCtx)
		}()
	}
	for _, run := range w.Background {
		w.wg.Add(1)
		go func(fn func(context.Context)) {
			defer w.wg.Done()
			fn(runCtx)
		}(run)
	}
	if w.Consumer == nil {
		<-runCtx.Done()
		return nil
	}
	err := w.Consumer.Start(runCtx)
	cancel()
	w.wg.Wait()
	return err
}

// Stop implements transport.Server.
func (w *Worker) Stop(context.Context) error {
	w.stopOnce.Do(func() {
		if w.cancel != nil {
			w.cancel()
		}
		if w.Consumer != nil {
			_ = w.Consumer.Stop()
		}
	})
	grace := w.StopGrace
	if grace <= 0 {
		grace = 30 * time.Second
	}
	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(grace):
		w.log().Warnf("agent worker shutdown grace elapsed; leaving remaining leases to the sweeper")
	}
	return nil
}

// Ready reports whether the Kafka consumer has connected to the broker. It
// deliberately uses Consumer.Ready (first successful fetch/metadata), not
// Started: a process whose Kafka connection is down must not report ready.
func (w *Worker) Ready() bool {
	return w.Consumer != nil && w.Consumer.Ready()
}

func (w *Worker) withCancel(ctx context.Context) (context.Context, context.CancelFunc) {
	runCtx, cancel := context.WithCancel(ctx)
	w.cancel = cancel
	return runCtx, cancel
}

func (w *Worker) runLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case run := <-w.work:
			if run == nil {
				return
			}
			w.active.Add(1)
			// A panic inside Eino/tool code must not kill the whole worker and
			// every other in-flight run. The run lease is left for the sweeper.
			func() {
				defer func() {
					w.active.Add(-1)
					if r := recover(); r != nil {
						w.log().Errorf("agent run %d panicked: %v\n%s", run.ID, r, debug.Stack())
					}
				}()
				w.Executor.ExecuteClaimed(ctx, run)
			}()
		}
	}
}

// replayLoop reads a batch of due candidates, claims them in one transaction,
// and hands only successfully claimed runs to the pool. Claiming is bounded by
// the number of idle workers, so a slow model call cannot accumulate leases
// that are waiting in an in-process queue.
func (w *Worker) replayLoop(ctx context.Context) {
	interval := w.QueuedPoll
	if interval <= 0 {
		interval = time.Second
	}
	batchSize := w.ClaimBatchSize
	if batchSize <= 0 {
		batchSize = 16
	}
	workers := w.RunWorkers
	if workers < 1 {
		workers = 1
	}
	lease := time.Duration(0)
	if w.Executor != nil {
		lease = w.Executor.Lease
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			available := workers - int(w.active.Load()) - len(w.work)
			if available <= 0 {
				continue
			}
			if available > batchSize {
				available = batchSize
			}
			limit := available * 4
			if limit < 16 {
				limit = 16
			}
			if limit > 64 {
				limit = 64
			}
			runs, err := w.Store.QueuedRuns(ctx, limit)
			if err != nil {
				w.log().Errorf("load queued runs: %v", err)
				continue
			}
			if len(runs) == 0 || w.Executor == nil {
				continue
			}
			claimStart := time.Now()
			result, err := w.Executor.ClaimBatch(ctx, runs, lease, available)
			if w.Metrics != nil {
				w.Metrics.ObserveClaimBatch(len(result.Claimed), time.Since(claimStart).Seconds())
			}
			if err != nil {
				w.log().Errorf("claim queued runs: %v", err)
				continue
			}
			for _, denial := range result.Denied {
				w.Executor.HandleClaimDenial(ctx, denial)
			}
			for i := range result.Claimed {
				claimed := &result.Claimed[i]
				select {
				case w.work <- claimed:
				case <-ctx.Done():
					// The run was already claimed and has no side effect yet.
					// Release it so another worker can pick it up immediately.
					if w.Executor != nil && w.Executor.Store != nil {
						_, _ = w.Executor.Store.ReleaseRun(context.WithoutCancel(ctx), claimed.ID, claimed.AttemptID)
					}
					return
				default:
					if w.Executor != nil && w.Executor.Store != nil {
						_, _ = w.Executor.Store.ReleaseRun(ctx, claimed.ID, claimed.AttemptID)
					}
				}
			}
		}
	}
}

// metricsLoop keeps operator gauges off the claim hot path. Counting queued
// rows and the oldest age is useful, but it must not run every second for every
// replica.
func (w *Worker) metricsLoop(ctx context.Context) {
	interval := w.MetricsEvery
	if interval <= 0 {
		interval = 10 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if w.Metrics == nil {
				continue
			}
			if queued, oldest, err := w.Store.QueueStats(ctx); err == nil {
				w.Metrics.QueueDepth.Set(float64(queued))
				w.Metrics.SetQueueStats(queued, oldest.Seconds())
			}
		}
	}
}

// HandleEvent is the Kafka consumer callback.
func (w *Worker) HandleEvent(ctx context.Context, key, value []byte, headers map[string]string) error {
	var ev messaging.MessageEvent
	if err := json.Unmarshal(value, &ev); err != nil {
		return err
	}
	if ev.SchemaVersion != messaging.SchemaVersion || ev.EventID == "" || ev.MsgID <= 0 {
		return fmt.Errorf("invalid agent event")
	}
	traceParent := ev.TraceParent
	if traceParent == "" {
		traceParent = headers[kafkax.TraceParentHeader]
	}
	ctx, span := otel.Tracer("nonoka-im/agent/worker").Start(ctx, "agent.dispatch",
		trace.WithAttributes(
			attribute.String("agent.event_id", ev.EventID),
			attribute.Int64("messaging.msg_id", ev.MsgID),
			attribute.String("messaging.topic", ev.Topic),
		))
	if link, ok := kafkax.LinkFromTraceParent(traceParent); ok {
		span.AddLink(link)
	}
	defer span.End()

	if err := w.Dispatcher.Dispatch(ctx, ev); err != nil {
		if w.Metrics != nil {
			w.Metrics.DispatchTotal.WithLabelValues("failure").Inc()
		}
		span.RecordError(err)
		return err
	}
	if w.Metrics != nil {
		w.Metrics.DispatchTotal.WithLabelValues("success").Inc()
	}
	return nil
}

func (w *Worker) log() *log.Helper {
	if w.Log != nil {
		return w.Log
	}
	return log.NewHelper(log.DefaultLogger)
}
