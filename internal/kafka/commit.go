package kafka

import (
	"context"
	"sync"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"
)

// partitionProgress tracks the lowest offset that has not completed for one
// partition. Offsets complete out of order once topics run concurrently, so
// committing the highest finished offset would silently skip work. The
// low-watermark is the only safe value.
type partitionProgress struct {
	next int64
	done map[int64]kafka.Message
}

type messageCommitter interface {
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
}

type commitTracker struct {
	committer messageCommitter
	batchSize int
	interval  time.Duration
	log       *log.Helper

	progress        *consumerProgress
	onCommitFailure func()

	mu    sync.Mutex
	parts map[int]*partitionProgress

	ch       chan kafka.Message
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once
}

func newCommitTracker(committer messageCommitter, batchSize int, interval time.Duration, logger log.Logger) *commitTracker {
	if batchSize <= 0 {
		batchSize = 100
	}
	if interval <= 0 {
		interval = time.Second
	}
	return &commitTracker{
		committer: committer, batchSize: batchSize, interval: interval,
		log:    log.NewHelper(logger),
		parts:  make(map[int]*partitionProgress),
		ch:     make(chan kafka.Message, batchSize*4),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
}

// trackFetched records the first offset of a partition. It must be called
// before the message can complete.
func (t *commitTracker) trackFetched(msg kafka.Message) {
	t.mu.Lock()
	part, ok := t.parts[msg.Partition]
	if !ok {
		t.parts[msg.Partition] = &partitionProgress{next: msg.Offset, done: make(map[int64]kafka.Message)}
	} else if msg.Offset < part.next {
		// A rebalance (or a failed commit followed by redelivery) can move the
		// partition cursor backwards. Drop stale completion state for the old
		// generation; those records will be processed again.
		part.next = msg.Offset
		part.done = make(map[int64]kafka.Message)
	}
	t.mu.Unlock()
}

// complete marks one offset done and emits every contiguous offset that became
// safe to commit.
func (t *commitTracker) complete(msg kafka.Message, ok bool) {
	if !ok {
		return
	}
	if t.progress != nil {
		t.progress.markProcessed(time.Now())
	}
	t.mu.Lock()
	part, exists := t.parts[msg.Partition]
	if !exists {
		part = &partitionProgress{next: msg.Offset, done: make(map[int64]kafka.Message)}
		t.parts[msg.Partition] = part
	}
	if msg.Offset < part.next {
		t.mu.Unlock()
		return
	}
	part.done[msg.Offset] = msg
	ready := make([]kafka.Message, 0, 4)
	for {
		next, found := part.done[part.next]
		if !found {
			break
		}
		delete(part.done, part.next)
		ready = append(ready, next)
		part.next++
	}
	t.mu.Unlock()

	for _, m := range ready {
		if t.progress != nil {
			t.progress.addCommitPending(1)
		}
		select {
		case t.ch <- m:
		case <-t.stopCh:
			if t.progress != nil {
				t.progress.addCommitPending(-1)
			}
			return
		}
	}
}

func (t *commitTracker) start(ctx context.Context) {
	go t.run(ctx)
}

func (t *commitTracker) stop() {
	t.stopOnce.Do(func() { close(t.stopCh) })
	<-t.doneCh
}

func (t *commitTracker) run(ctx context.Context) {
	defer close(t.doneCh)
	pending := make(map[int]kafka.Message)
	count := 0
	pendingCompletions := 0

	flush := func() {
		if len(pending) == 0 {
			return
		}
		msgs := make([]kafka.Message, 0, len(pending))
		for _, m := range pending {
			msgs = append(msgs, m)
		}
		commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := t.committer.CommitMessages(commitCtx, msgs...)
		cancel()
		if err != nil {
			if t.progress != nil {
				t.progress.markCommitFailure()
			}
			if t.onCommitFailure != nil {
				t.onCommitFailure()
			}
			t.log.Errorf("commit offsets failed; will retry: count=%d err=%v", len(msgs), err)
			return
		}
		if t.progress != nil {
			t.progress.markCommit(time.Now())
			// One committed low-watermark offset covers every completion that
			// was folded into that partition entry since the last flush.
			t.progress.addCommitPending(-int64(pendingCompletions))
		}
		pending = make(map[int]kafka.Message)
		count = 0
		pendingCompletions = 0
	}

	ticker := time.NewTicker(t.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case <-t.stopCh:
			// Drain any completions that were already queued before stop.
			for {
				select {
				case m := <-t.ch:
					pending[m.Partition] = m
					count++
					pendingCompletions++
				default:
					flush()
					return
				}
			}
		case m := <-t.ch:
			pending[m.Partition] = m
			count++
			pendingCompletions++
			if count >= t.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}
