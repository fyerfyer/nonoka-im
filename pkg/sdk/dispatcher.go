package sdk

import (
	"hash/fnv"
	"sync"
	"sync/atomic"
)

// eventDispatcher runs events on a fixed pool of keyed workers. Events for the
// same topic always hash to the same worker and therefore execute in enqueue
// order; different topics can execute concurrently on different workers. Each
// worker owns one bounded queue, so a full queue never blocks the WebSocket
// event loop.
type eventDispatcher struct {
	queues []chan RealtimeEvent
	stop   chan struct{}
	done   sync.WaitGroup

	handler func(RealtimeEvent)
	onDrop  func(RealtimeEvent)

	closed    atomic.Bool
	closeOnce sync.Once
	drops     atomic.Uint64
}

func newEventDispatcher(workers, queue int, handler func(RealtimeEvent), onDrop func(RealtimeEvent)) *eventDispatcher {
	if workers <= 0 {
		workers = DefaultDispatcherWorkers
	}
	if queue <= 0 {
		queue = DefaultDispatcherQueue
	}
	d := &eventDispatcher{
		queues:  make([]chan RealtimeEvent, workers),
		stop:    make(chan struct{}),
		handler: handler,
		onDrop:  onDrop,
	}
	d.done.Add(workers)
	for i := range d.queues {
		ch := make(chan RealtimeEvent, queue)
		d.queues[i] = ch
		go d.worker(ch)
	}
	return d
}

// enqueue never blocks. It returns false when the worker queue is full or the
// dispatcher has been closed.
func (d *eventDispatcher) enqueue(event RealtimeEvent) bool {
	if d == nil || d.closed.Load() {
		return false
	}
	worker := dispatcherWorker(eventTopic(event), len(d.queues))
	select {
	case d.queues[worker] <- event:
		return true
	default:
		d.drops.Add(1)
		if d.onDrop != nil {
			d.onDrop(event)
		}
		return false
	}
}

func (d *eventDispatcher) worker(queue <-chan RealtimeEvent) {
	defer d.done.Done()
	for {
		// Prefer stop once Close has been requested so queued callbacks do not
		// delay shutdown. A callback already running is allowed to finish.
		select {
		case <-d.stop:
			return
		default:
		}
		select {
		case event := <-queue:
			if d.handler != nil {
				d.handler(event)
			}
		case <-d.stop:
			return
		}
	}
}

func (d *eventDispatcher) close() {
	if d == nil {
		return
	}
	d.closeOnce.Do(func() {
		d.closed.Store(true)
		close(d.stop)
	})
}

// dispatcherWorker maps a topic to a stable worker. Empty topics (lifecycle
// events) are harmless: conversations only dispatch topic events.
func dispatcherWorker(topic string, workers int) int {
	if workers <= 1 {
		return 0
	}
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(topic))
	return int(hash.Sum32() % uint32(workers))
}
