package kafka

import (
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// inflightKey identifies one dispatched message for progress accounting.
type inflightKey struct {
	partition int
	offset    int64
}

// consumerProgress is the concurrency-safe progress state shared by the fetch
// loop, commit tracker and dispatcher. It exists so readiness/stall metrics do
// not depend on kafka-go Reader.Stats(), which resets counters when the reader
// rebalances.
type consumerProgress struct {
	mu sync.Mutex

	startedAt     time.Time
	lastFetch     time.Time
	lastProcessed time.Time
	lastCommit    time.Time
	lastLagOK     time.Time

	inflight       map[inflightKey]time.Time
	oldestInflight time.Time

	commitPending   int64
	commitFailures  uint64
	fetchErrors     uint64
	dlqWriteFailure uint64
}

type consumerProgressSnapshot struct {
	StartedAt      time.Time
	LastFetch      time.Time
	LastProcessed  time.Time
	LastCommit     time.Time
	LastLagOK      time.Time
	OldestInflight time.Time

	Inflight        int64
	CommitPending   int64
	CommitFailures  uint64
	FetchErrors     uint64
	DLQWriteFailure uint64
}

func newConsumerProgress(now time.Time) *consumerProgress {
	return &consumerProgress{
		startedAt:     now,
		lastFetch:     now,
		lastProcessed: now,
		lastCommit:    now,
		lastLagOK:     now,
		inflight:      make(map[inflightKey]time.Time),
	}
}

func (p *consumerProgress) markFetch(now time.Time) {
	p.mu.Lock()
	p.lastFetch = now
	p.mu.Unlock()
}

func (p *consumerProgress) markProcessed(now time.Time) {
	p.mu.Lock()
	p.lastProcessed = now
	p.mu.Unlock()
}

func (p *consumerProgress) markCommit(now time.Time) {
	p.mu.Lock()
	p.lastCommit = now
	p.mu.Unlock()
}

func (p *consumerProgress) markLagSuccess(now time.Time) {
	p.mu.Lock()
	p.lastLagOK = now
	p.mu.Unlock()
}

func (p *consumerProgress) markInflightStart(msg kafka.Message, now time.Time) {
	key := inflightKey{partition: msg.Partition, offset: msg.Offset}
	p.mu.Lock()
	if _, exists := p.inflight[key]; !exists {
		p.inflight[key] = now
	}
	if p.oldestInflight.IsZero() || now.Before(p.oldestInflight) {
		p.oldestInflight = now
	}
	p.mu.Unlock()
}

func (p *consumerProgress) markInflightDone(msg kafka.Message) {
	key := inflightKey{partition: msg.Partition, offset: msg.Offset}
	p.mu.Lock()
	started, exists := p.inflight[key]
	if !exists {
		p.mu.Unlock()
		return
	}
	delete(p.inflight, key)
	if len(p.inflight) == 0 {
		p.oldestInflight = time.Time{}
		p.mu.Unlock()
		return
	}
	if started.Equal(p.oldestInflight) {
		var oldest time.Time
		for _, at := range p.inflight {
			if oldest.IsZero() || at.Before(oldest) {
				oldest = at
			}
		}
		p.oldestInflight = oldest
	}
	p.mu.Unlock()
}

func (p *consumerProgress) addCommitPending(delta int64) {
	p.mu.Lock()
	p.commitPending += delta
	if p.commitPending < 0 {
		p.commitPending = 0
	}
	p.mu.Unlock()
}

func (p *consumerProgress) markCommitFailure() {
	p.mu.Lock()
	p.commitFailures++
	p.mu.Unlock()
}

func (p *consumerProgress) markFetchError() {
	p.mu.Lock()
	p.fetchErrors++
	p.mu.Unlock()
}

func (p *consumerProgress) markDLQWriteFailure() {
	p.mu.Lock()
	p.dlqWriteFailure++
	p.mu.Unlock()
}

func (p *consumerProgress) snapshot() consumerProgressSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	return consumerProgressSnapshot{
		StartedAt:       p.startedAt,
		LastFetch:       p.lastFetch,
		LastProcessed:   p.lastProcessed,
		LastCommit:      p.lastCommit,
		LastLagOK:       p.lastLagOK,
		OldestInflight:  p.oldestInflight,
		Inflight:        int64(len(p.inflight)),
		CommitPending:   p.commitPending,
		CommitFailures:  p.commitFailures,
		FetchErrors:     p.fetchErrors,
		DLQWriteFailure: p.dlqWriteFailure,
	}
}
