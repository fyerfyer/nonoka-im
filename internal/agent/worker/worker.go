package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/executor"
	"github.com/fyerfyer/nonoka-im/internal/agent/metrics"
	"github.com/fyerfyer/nonoka-im/internal/agent/sweeper"
	kafkax "github.com/fyerfyer/nonoka-im/internal/kafka"
	"github.com/fyerfyer/nonoka-im/internal/messaging"

	"github.com/go-kratos/kratos/v2/log"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Worker owns the agent trigger consumer, the queued-run replay loops and the
// interactive/batch execution pools. It implements Kratos transport.Server so
// the process lifecycle is managed by kratos.App.
type Worker struct {
	Store      RunQueue
	Dispatcher *Dispatcher
	Executor   *executor.Executor
	Sweeper    *sweeper.Sweeper
	Consumer   *kafkax.Consumer
	Metrics    *metrics.Metrics
	Log        *log.Helper

	RunWorkers      int
	BatchRunWorkers int
	QueuedPoll      time.Duration
	QueueSize       int
	ClaimBatchSize  int
	MetricsEvery    time.Duration
	// FairScheduler rotates active agents instead of draining a global FIFO.
	// The fallback exists for controlled rollouts and diagnostics only.
	FairScheduler           bool
	FairHeadsPerPoll        int
	FairRunsPerAgent        int
	FairStarvationThreshold time.Duration
	// StopGrace bounds how long Stop waits for in-flight runs to release their
	// safe leases before returning. The sweeper handles anything left behind.
	StopGrace  time.Duration
	Background []func(context.Context)

	pools    []*runPool
	cancel   context.CancelFunc
	stopOnce sync.Once
	stopping atomic.Bool
	wg       sync.WaitGroup
}

type runPool struct {
	class   string
	workers int
	work    chan *domain.AgentRun
	wake    chan struct{}
	active  atomic.Int64

	agentMu     sync.Mutex
	agentActive map[int64]int
}

func (p *runPool) startRun(run *domain.AgentRun) {
	p.active.Add(1)
	if p.agentActive == nil {
		return
	}
	p.agentMu.Lock()
	p.agentActive[run.AgentID]++
	p.agentMu.Unlock()
}

func (p *runPool) finishRun(run *domain.AgentRun) {
	p.active.Add(-1)
	if p.agentActive == nil {
		return
	}
	p.agentMu.Lock()
	if p.agentActive[run.AgentID] <= 1 {
		delete(p.agentActive, run.AgentID)
	} else {
		p.agentActive[run.AgentID]--
	}
	p.agentMu.Unlock()
}

func (p *runPool) agentSnapshot() map[int64]int {
	if p.agentActive == nil {
		return nil
	}
	p.agentMu.Lock()
	defer p.agentMu.Unlock()
	out := make(map[int64]int, len(p.agentActive))
	for id, n := range p.agentActive {
		out[id] = n
	}
	return out
}

// Start implements transport.Server. It starts the pools and background loops,
// then blocks on the Kafka consumer until the context is canceled.
func (w *Worker) Start(ctx context.Context) error {
	runCtx, cancel := w.withCancel(ctx)
	defer cancel()

	queueSize := w.QueueSize
	if queueSize <= 0 {
		queueSize = 256
	}
	interactiveWorkers := w.RunWorkers
	if interactiveWorkers < 1 {
		interactiveWorkers = 1
	}
	w.pools = []*runPool{newRunPool(domain.RunClassInteractive, interactiveWorkers, queueSize)}
	if w.BatchRunWorkers > 0 {
		w.pools = append(w.pools, newRunPool(domain.RunClassBatch, w.BatchRunWorkers, queueSize))
	}
	for _, pool := range w.pools {
		pool := pool
		if w.Metrics != nil {
			w.Metrics.SetPoolWorkers(pool.class, pool.workers)
		}
		for i := 0; i < pool.workers; i++ {
			w.wg.Add(1)
			go func() {
				defer w.wg.Done()
				w.runLoop(runCtx, pool)
			}()
		}
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.replayLoop(runCtx, pool)
		}()
	}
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

func newRunPool(class string, workers, queueSize int) *runPool {
	return &runPool{
		class: class, workers: workers,
		work:        make(chan *domain.AgentRun, queueSize),
		wake:        make(chan struct{}, 1),
		agentActive: make(map[int64]int),
	}
}

// Stop implements transport.Server.
func (w *Worker) Stop(context.Context) error {
	w.stopping.Store(true)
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
	// Cancel first so the replay loops stop claiming, then release runs that
	// were already claimed into pool.work but never started. Without this they
	// would sit out their lease until the sweeper noticed.
	w.drainClaimed(grace)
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

// Ready reports whether the Kafka consumer has connected to the broker and the
// worker is not shutting down. It deliberately uses Consumer.Ready (first
// successful fetch/metadata), not Started: a process whose Kafka connection is
// down must not report ready.
func (w *Worker) Ready() bool {
	return !w.stopping.Load() && w.Consumer != nil && w.Consumer.Ready()
}

func (w *Worker) withCancel(ctx context.Context) (context.Context, context.CancelFunc) {
	runCtx, cancel := context.WithCancel(ctx)
	w.cancel = cancel
	return runCtx, cancel
}

func (w *Worker) runLoop(ctx context.Context, pool *runPool) {
	for {
		select {
		case <-ctx.Done():
			return
		case run := <-pool.work:
			if run == nil {
				return
			}
			pool.startRun(run)
			if w.Metrics != nil {
				w.Metrics.SetPoolActive(pool.class, int(pool.active.Load()), pool.workers)
				w.Metrics.SetAgentRunning(run.AgentID, pool.agentValue(run.AgentID))
			}
			// A panic inside Eino/tool code must not kill the whole worker and
			// every other in-flight run. The run lease is left for the sweeper.
			func() {
				defer func() {
					pool.finishRun(run)
					if w.Metrics != nil {
						w.Metrics.SetPoolActive(pool.class, int(pool.active.Load()), pool.workers)
						w.Metrics.SetAgentRunning(run.AgentID, pool.agentValue(run.AgentID))
					}
					// Refill immediately instead of waiting for the next poll
					// tick. The channel is bounded and coalesced.
					select {
					case pool.wake <- struct{}{}:
					default:
					}
					if r := recover(); r != nil {
						w.log().Errorf("agent run %d panicked: %v\n%s", run.ID, r, debug.Stack())
					}
				}()
				w.Executor.ExecuteClaimed(ctx, run)
			}()
		}
	}
}

func (p *runPool) agentValue(agentID int64) int {
	p.agentMu.Lock()
	defer p.agentMu.Unlock()
	return p.agentActive[agentID]
}

// replayLoop reads a fair batch of due candidates for one class, claims them in
// one transaction, and hands only successfully claimed runs to the pool.
// Claiming is bounded by the number of idle workers, so a slow model call
// cannot accumulate leases that are waiting in an in-process queue.
func (w *Worker) replayLoop(ctx context.Context, pool *runPool) {
	interval := w.QueuedPoll
	if interval <= 0 {
		interval = time.Second
	}
	batchSize := w.ClaimBatchSize
	if batchSize <= 0 {
		batchSize = 16
	}
	lease := time.Duration(0)
	if w.Executor != nil {
		lease = w.Executor.Lease
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	// Drain once at startup so a deployment does not wait a full poll interval
	// before using idle workers.
	w.drain(ctx, pool, batchSize, lease)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.drain(ctx, pool, batchSize, lease)
		case <-pool.wake:
			w.drain(ctx, pool, batchSize, lease)
		}
	}
}

func (w *Worker) drain(ctx context.Context, pool *runPool, batchSize int, lease time.Duration) {
	if w.Executor == nil {
		return
	}
	available := pool.workers - int(pool.active.Load()) - len(pool.work)
	if available <= 0 {
		return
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

	var (
		runs  []domain.AgentRun
		heads []domain.QueueHead
	)
	if w.FairScheduler {
		perAgent := w.fairRunsPerAgent()
		if perAgent < available {
			// A single active agent should still be able to fill every idle
			// worker; the head interleaving keeps multi-agent fairness.
			perAgent = available
		}
		candidates, err := w.Store.QueuedRunsFair(ctx, pool.class, w.fairHeadsPerPoll(), perAgent, limit)
		if err != nil {
			w.log().Errorf("load fair queued runs for %s: %v", pool.class, err)
			return
		}
		runs, heads = candidates.Runs, candidates.Heads
	} else {
		var err error
		runs, err = w.Store.QueuedRunsClassic(ctx, pool.class, limit)
		if err != nil {
			w.log().Errorf("load queued runs for %s: %v", pool.class, err)
			return
		}
	}
	if len(runs) == 0 {
		w.touchHeads(ctx, pool.class, heads)
		return
	}
	claimStart := time.Now()
	result, err := w.Executor.ClaimBatch(ctx, pool.class, runs, lease, available)
	if w.Metrics != nil {
		w.Metrics.ObserveClaimBatch(pool.class, len(result.Claimed), time.Since(claimStart).Seconds())
	}
	if err != nil {
		w.log().Errorf("claim queued %s runs: %v", pool.class, err)
		w.touchHeads(ctx, pool.class, heads)
		return
	}
	for _, denial := range result.Denied {
		w.Executor.HandleClaimDenial(ctx, denial)
	}
	for i := range result.Claimed {
		claimed := &result.Claimed[i]
		select {
		case pool.work <- claimed:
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
	w.touchHeads(ctx, pool.class, heads)
}

func (w *Worker) touchHeads(ctx context.Context, class string, heads []domain.QueueHead) {
	if !w.FairScheduler || len(heads) == 0 {
		return
	}
	ids := make([]int64, 0, len(heads))
	for _, head := range heads {
		ids = append(ids, head.AgentID)
	}
	touchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := w.Store.TouchQueueHeads(touchCtx, class, ids); err != nil {
		w.log().Warnf("touch fair queue heads for %s: %v", class, err)
	}
}

func (w *Worker) fairHeadsPerPoll() int {
	if w.FairHeadsPerPoll > 0 {
		return w.FairHeadsPerPoll
	}
	return 64
}

func (w *Worker) fairRunsPerAgent() int {
	if w.FairRunsPerAgent > 0 {
		return w.FairRunsPerAgent
	}
	return 4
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
			for _, pool := range w.pools {
				if queued, oldest, err := w.Store.QueueStatsForClass(ctx, pool.class); err == nil {
					w.Metrics.SetQueueStatsForClass(pool.class, queued, oldest.Seconds())
				}
				if heads, err := w.Store.QueueHeadCount(ctx, pool.class); err == nil {
					w.Metrics.SetScheduleHeads(pool.class, heads)
				}
				w.Metrics.SetPoolActive(pool.class, int(pool.active.Load()), pool.workers)
				for agentID, n := range pool.agentSnapshot() {
					w.Metrics.SetAgentRunning(agentID, n)
				}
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
	ctx, span := otel.Tracer("github.com/fyerfyer/nonoka-im/agent/worker").Start(ctx, "agent.dispatch",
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
