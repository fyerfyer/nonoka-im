package maintenance

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

type transferLocker struct {
	held atomic.Bool
}

func (l *transferLocker) TryAdvisoryLock(context.Context, string) (func(), bool, error) {
	if !l.held.CompareAndSwap(false, true) {
		return nil, false, nil
	}
	return func() { l.held.Store(false) }, true, nil
}

func TestOnlyOneRunnerPassExecutes(t *testing.T) {
	locker := &transferLocker{}
	var runs atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})
	var once atomic.Bool
	task := Task{
		Name: "test", Interval: time.Hour, Timeout: time.Second,
		Run: func(context.Context) error {
			runs.Add(1)
			if once.CompareAndSwap(false, true) {
				close(started)
				<-release
			}
			return nil
		},
	}
	first := &Runner{Locker: locker, Tasks: []Task{task}}
	second := &Runner{Locker: locker, Tasks: []Task{task}}
	ctx := context.Background()
	go first.runOnce(ctx, task)
	<-started
	second.runOnce(ctx, task)
	if runs.Load() != 1 {
		t.Fatalf("runs = %d, want 1 while lock held", runs.Load())
	}
	close(release)
	deadline := time.Now().Add(time.Second)
	for locker.held.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	second.runOnce(ctx, task)
	if runs.Load() != 2 {
		t.Fatalf("runs = %d, want 2 after release", runs.Load())
	}
}
