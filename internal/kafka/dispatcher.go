package kafka

import (
	"context"
	"sync"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"
)

// keyedMailbox keeps messages for one key (normally one conversation topic) in
// arrival order. Only one worker drains a mailbox at a time, so a topic's
// persistence order is preserved while different topics run concurrently.
type keyedMailbox struct {
	key      string
	queue    []kafka.Message
	busy     bool
	lastUsed time.Time
}

// keyedDispatcher decouples Kafka partition count from handler concurrency.
// The old design mapped partition -> worker, so N partitions capped throughput
// at N handlers even when one partition held many independent topics. Here the
// hash key is the Kafka message key (the conversation topic), and a shared
// worker pool drains per-key mailboxes.
type keyedDispatcher struct {
	workers     int
	maxInflight int
	handler     func(context.Context, kafka.Message) bool
	// batchHandler, when set, receives up to batchSize queued messages for the
	// same key in one call. It is used to amortize durable-write round trips
	// for a hot topic while preserving per-topic order.
	batchHandler func(context.Context, []kafka.Message) bool
	batchSize    int
	onStart      func(kafka.Message)
	onDone       func(kafka.Message, bool)
	log          *log.Helper
	ctx          context.Context

	mu       sync.Mutex
	boxes    map[string]*keyedMailbox
	stopped  bool
	readyCh  chan *keyedMailbox
	slots    chan struct{}
	inflight sync.WaitGroup
	wg       sync.WaitGroup
	stopCh   chan struct{}
	stopOnce sync.Once
}

func newKeyedDispatcher(workers, maxInflight int, handler func(context.Context, kafka.Message) bool, onDone func(kafka.Message, bool), logger log.Logger) *keyedDispatcher {
	return newKeyedDispatcherWithBatch(workers, maxInflight, 0, handler, nil, onDone, logger)
}

// newKeyedDispatcherWithBatch is the batch-aware constructor. A batchSize below
// 2 or a nil batchHandler falls back to the per-message path.
func newKeyedDispatcherWithBatch(workers, maxInflight, batchSize int, handler func(context.Context, kafka.Message) bool, batchHandler func(context.Context, []kafka.Message) bool, onDone func(kafka.Message, bool), logger log.Logger) *keyedDispatcher {
	if workers <= 0 {
		workers = 4
	}
	if maxInflight <= 0 {
		maxInflight = workers * 256
	}
	if batchSize < 2 || batchHandler == nil {
		batchSize = 0
		batchHandler = nil
	}
	return &keyedDispatcher{
		workers:      workers,
		maxInflight:  maxInflight,
		handler:      handler,
		batchHandler: batchHandler,
		batchSize:    batchSize,
		onDone:       onDone,
		log:          log.NewHelper(logger),
		boxes:        make(map[string]*keyedMailbox),
		stopCh:       make(chan struct{}),
	}
}

func (d *keyedDispatcher) start(ctx context.Context) {
	d.ctx = ctx
	d.readyCh = make(chan *keyedMailbox, d.maxInflight)
	d.slots = make(chan struct{}, d.maxInflight)
	for i := 0; i < d.workers; i++ {
		d.wg.Add(1)
		go d.worker()
	}
}

// dispatch enqueues one message. It blocks when the global in-flight budget is
// exhausted, which applies backpressure to FetchMessage instead of growing an
// unbounded heap queue.
func (d *keyedDispatcher) dispatch(ctx context.Context, msg kafka.Message) bool {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return false
	}
	d.mu.Unlock()

	select {
	case d.slots <- struct{}{}:
	case <-ctx.Done():
		return false
	case <-d.stopCh:
		return false
	}

	key := string(msg.Key)
	if key == "" {
		key = msg.Topic
	}

	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		<-d.slots
		return false
	}
	mb, ok := d.boxes[key]
	if !ok {
		mb = &keyedMailbox{key: key}
		d.boxes[key] = mb
	}
	mb.queue = append(mb.queue, msg)
	mb.lastUsed = time.Now()
	toReady := false
	if !mb.busy {
		mb.busy = true
		toReady = true
	}
	d.inflight.Add(1)
	d.mu.Unlock()

	if d.onStart != nil {
		d.onStart(msg)
	}

	if toReady {
		// Capacity is maxInflight and each busy mailbox contributes at most one
		// entry, so this send normally cannot block. The stop branch protects a
		// timed-out drain from a full channel with no workers left.
		select {
		case d.readyCh <- mb:
		case <-d.stopCh:
			// The message stays queued but no worker will drain it. Release
			// the budget so drain does not wait for an unowned mailbox.
			<-d.slots
			d.inflight.Done()
			if d.onDone != nil {
				d.onDone(msg, false)
			}
			return false
		}
	}
	return true
}

func (d *keyedDispatcher) worker() {
	defer d.wg.Done()
	for {
		select {
		case <-d.stopCh:
			return
		case mb := <-d.readyCh:
			if mb == nil {
				return
			}
			d.processOne(mb)
		}
	}
}

func (d *keyedDispatcher) processOne(mb *keyedMailbox) {
	d.mu.Lock()
	if len(mb.queue) == 0 {
		mb.busy = false
		if d.boxes[mb.key] == mb {
			delete(d.boxes, mb.key)
		}
		d.mu.Unlock()
		return
	}

	n := 1
	if d.batchHandler != nil {
		n = d.batchSize
		if n > len(mb.queue) {
			n = len(mb.queue)
		}
	}
	batch := make([]kafka.Message, n)
	copy(batch, mb.queue[:n])
	for i := 0; i < n; i++ {
		mb.queue[i] = kafka.Message{}
	}
	mb.queue = mb.queue[n:]
	mb.lastUsed = time.Now()
	d.mu.Unlock()

	handlerCtx := d.ctx
	if handlerCtx == nil {
		handlerCtx = context.Background()
	}
	var ok bool
	if d.batchHandler != nil {
		ok = d.runBatch(handlerCtx, mb.key, batch)
	} else {
		ok = d.runOne(handlerCtx, mb.key, batch[0])
	}

	if d.onDone != nil {
		for _, msg := range batch {
			d.onDone(msg, ok)
		}
	}
	for range batch {
		<-d.slots
		d.inflight.Done()
	}

	d.mu.Lock()
	hasMore := len(mb.queue) > 0
	if !hasMore {
		mb.busy = false
		if d.boxes[mb.key] == mb {
			delete(d.boxes, mb.key)
		}
	}
	d.mu.Unlock()

	if hasMore {
		select {
		case d.readyCh <- mb:
		case <-d.stopCh:
		}
	}
}

func (d *keyedDispatcher) runOne(ctx context.Context, key string, msg kafka.Message) (handled bool) {
	defer func() {
		if r := recover(); r != nil {
			d.log.Errorf("keyed dispatcher handler panic recovered: key=%s err=%v", key, r)
			handled = false
		}
	}()
	return d.handler(ctx, msg)
}

func (d *keyedDispatcher) runBatch(ctx context.Context, key string, msgs []kafka.Message) (handled bool) {
	defer func() {
		if r := recover(); r != nil {
			d.log.Errorf("keyed dispatcher batch handler panic recovered: key=%s count=%d err=%v", key, len(msgs), r)
			handled = false
		}
	}()
	return d.batchHandler(ctx, msgs)
}

// stopAndDrain stops accepting new messages, waits for queued work (bounded by
// ctx), then stops the worker goroutines.
func (d *keyedDispatcher) stopAndDrain(ctx context.Context) {
	d.mu.Lock()
	d.stopped = true
	d.mu.Unlock()

	done := make(chan struct{})
	go func() {
		d.inflight.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		d.log.Warnf("keyed dispatcher drain timed out; uncommitted messages will be redelivered")
	}
	d.stopOnce.Do(func() { close(d.stopCh) })

	// Workers normally exit immediately once stopCh closes. A handler that
	// ignores its canceled context cannot be killed, so do not let it block
	// shutdown forever; its completion will be dropped by the stopped commit
	// tracker and the message redelivered after restart.
	workersDone := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(workersDone)
	}()
	select {
	case <-workersDone:
	case <-ctx.Done():
		d.log.Warnf("keyed dispatcher workers did not exit before drain deadline; abandoning them")
	}

	// Release any messages that were queued but never dispatched due to the
	// timeout. They remain uncommitted, so Kafka redelivers them.
	d.mu.Lock()
	d.boxes = make(map[string]*keyedMailbox)
	d.mu.Unlock()
}
