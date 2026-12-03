package gateway

import "sync/atomic"

// queueBudget bounds the total number of bytes queued across all connections
// on one gateway. Per-connection caps alone are not a process memory bound:
// hundreds of slow clients can each fill their own queue and exhaust a 1 GiB
// container. The budget is shared by the data and stream lanes; control
// traffic is intentionally not budgeted because it is small and required for
// liveness.
type queueBudget struct {
	limit int64
	used  atomic.Int64
}

func newQueueBudget(limit int64) *queueBudget {
	return &queueBudget{limit: limit}
}

func (b *queueBudget) Reserve(n int64) bool {
	if b == nil || b.limit <= 0 || n <= 0 {
		return true
	}
	for {
		used := b.used.Load()
		if used+n > b.limit {
			return false
		}
		if b.used.CompareAndSwap(used, used+n) {
			return true
		}
	}
}

func (b *queueBudget) Release(n int64) {
	if b == nil || n <= 0 {
		return
	}
	if b.used.Add(-n) < 0 {
		b.used.Store(0)
	}
}

func (b *queueBudget) Used() int64 {
	if b == nil {
		return 0
	}
	return b.used.Load()
}
