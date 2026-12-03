// Package maintenance runs low-frequency Agent background tasks on one replica
// at a time. Each pass uses a PostgreSQL session advisory lock and releases it
// before returning, so a crashed or partitioned process cannot keep leadership
// forever.
package maintenance

import (
	"context"
	"sync"
	"time"

	agentmetrics "github.com/fyerfyer/nonoka-im/internal/agent/metrics"

	"github.com/go-kratos/kratos/v2/log"
)

// Locker is implemented by the PostgreSQL agent store.
type Locker interface {
	TryAdvisoryLock(ctx context.Context, name string) (func(), bool, error)
}

// Task is one periodic maintenance job.
type Task struct {
	Name     string
	Interval time.Duration
	Timeout  time.Duration
	Run      func(context.Context) error
}

// Runner starts one ticker per task. It is intentionally not a long-lived
// leader election: every pass contends for the lock, so a stale process cannot
// hold leadership after its database connection dies.
type Runner struct {
	Locker  Locker
	Tasks   []Task
	Metrics *agentmetrics.Metrics
	Log     *log.Helper
}

// Start blocks until ctx is canceled. Each task runs immediately once, then on
// its interval.
func (r *Runner) Start(ctx context.Context) {
	if r == nil || r.Locker == nil {
		return
	}
	var wg sync.WaitGroup
	for _, task := range r.Tasks {
		task := task
		if task.Run == nil || task.Interval <= 0 {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.loop(ctx, task)
		}()
	}
	wg.Wait()
}

func (r *Runner) loop(ctx context.Context, task Task) {
	// Stagger initial passes slightly so a deployment does not have every task
	// competing for a lock at the same instant.
	select {
	case <-ctx.Done():
		return
	case <-time.After(initialJitter(task.Name)):
	}
	r.runOnce(ctx, task)
	ticker := time.NewTicker(task.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.runOnce(ctx, task)
		}
	}
}

func (r *Runner) runOnce(parent context.Context, task Task) {
	timeout := task.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	release, leader, err := r.Locker.TryAdvisoryLock(ctx, "nonoka:agent:maintenance:"+task.Name)
	if r.Metrics != nil {
		r.Metrics.SetMaintenanceLeader(task.Name, leader)
	}
	if err != nil {
		r.MetricsObserve(task.Name, 0, err)
		r.log().Warnf("maintenance %s lock: %v", task.Name, err)
		return
	}
	if !leader {
		return
	}
	defer release()
	start := time.Now()
	err = task.Run(ctx)
	r.MetricsObserve(task.Name, time.Since(start), err)
	if err != nil {
		r.log().Warnf("maintenance %s: %v", task.Name, err)
	}
}

func (r *Runner) MetricsObserve(task string, duration time.Duration, err error) {
	if r.Metrics != nil {
		r.Metrics.ObserveMaintenance(task, duration.Seconds(), err)
	}
}

func (r *Runner) log() *log.Helper {
	if r.Log != nil {
		return r.Log
	}
	return log.NewHelper(log.DefaultLogger)
}

func initialJitter(name string) time.Duration {
	var hash uint32
	for i := 0; i < len(name); i++ {
		hash = hash*31 + uint32(name[i])
	}
	return time.Duration(hash%3000) * time.Millisecond
}
