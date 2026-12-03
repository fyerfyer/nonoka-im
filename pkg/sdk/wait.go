package sdk

import (
	"context"
	"sync"
	"time"
)

// defaultCloseWait bounds how long Close waits for SDK background goroutines.
// A user callback or realtime hook that blocks longer than this cannot stop
// Close from returning; the goroutine is expected to exit when the callback
// returns.
const defaultCloseWait = 2 * time.Second

// waitForDone waits until done is closed or timeout elapses. A nil channel is
// treated as already done, which keeps manually constructed clients and tests
// working without a background goroutine. A non-positive timeout is an already
// expired deadline.
func waitForDone(done <-chan struct{}, timeout time.Duration) bool {
	if done == nil {
		return true
	}
	if timeout < 0 {
		timeout = 0
	}
	select {
	case <-done:
		return true
	default:
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// waitForWaitGroup waits for wg with the same bound as waitForDone. The waiter
// goroutine exits as soon as the WaitGroup drains.
func waitForWaitGroup(wg *sync.WaitGroup, timeout time.Duration) bool {
	if wg == nil {
		return true
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	return waitForDone(done, timeout)
}

// sleepContext waits for delay or context cancellation with a stoppable timer.
// It avoids the timer leak of time.After inside retry loops.
func sleepContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
