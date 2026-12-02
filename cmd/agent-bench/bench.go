package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type latencyReport struct {
	Count  int     `json:"count"`
	MeanMS float64 `json:"mean_ms"`
	MinMS  float64 `json:"min_ms"`
	P50MS  float64 `json:"p50_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	MaxMS  float64 `json:"max_ms"`
}

type report struct {
	Scenario          string           `json:"scenario"`
	Mode              string           `json:"mode"`
	HotAgent          bool             `json:"hot_agent"`
	QuotaClaim        bool             `json:"quota_claim,omitempty"`
	BatchClaim        bool             `json:"batch_claim,omitempty"`
	BatchSize         int              `json:"batch_size,omitempty"`
	BufferedUsage     bool             `json:"buffered_usage,omitempty"`
	BenchID           string           `json:"bench_id"`
	Runs              int              `json:"runs"`
	Polls             int              `json:"polls,omitempty"`
	Steps             int              `json:"steps,omitempty"`
	Concurrency       int              `json:"concurrency"`
	SeedMS            float64          `json:"seed_ms,omitempty"`
	DurationMS        float64          `json:"duration_ms"`
	ThroughputPerSec  float64          `json:"throughput_per_sec"`
	Latency           latencyReport    `json:"latency_ms"`
	Created           int64            `json:"created"`
	Claimed           int64            `json:"claimed"`
	NotClaimed        int64            `json:"not_claimed"`
	RowsRunning       int64            `json:"rows_running"`
	RowsQueued        int64            `json:"rows_queued"`
	QueueDepth        int64            `json:"queue_depth"`
	EmptyPolls        int64            `json:"empty_polls"`
	DuplicateClaims   int64            `json:"duplicate_claims"`
	UsageEvents       int64            `json:"usage_events,omitempty"`
	UsageDuplicates   int64            `json:"usage_duplicates,omitempty"`
	RowsUpdated       int64            `json:"rows_updated,omitempty"`
	FairCandidates    int              `json:"fair_candidates,omitempty"`
	FairAgents        int              `json:"fair_agents,omitempty"`
	FairHotRuns       int              `json:"fair_hot_runs,omitempty"`
	ClassicCandidates int              `json:"classic_candidates,omitempty"`
	ClassicAgents     int              `json:"classic_agents,omitempty"`
	ClassicHotRuns    int              `json:"classic_hot_runs,omitempty"`
	FairOtherAgents   int              `json:"fair_other_agents,omitempty"`
	FairHeads         int              `json:"fair_heads,omitempty"`
	FairPerAgent      int              `json:"fair_per_agent,omitempty"`
	Errors            int64            `json:"errors"`
	ErrorSamples      []string         `json:"error_samples,omitempty"`
	Cleanup           bool             `json:"cleanup"`
	CleanupRows       map[string]int64 `json:"cleanup_rows,omitempty"`
	CleanupMS         float64          `json:"cleanup_ms,omitempty"`
	CleanupError      string           `json:"cleanup_error,omitempty"`
	Interrupted       bool             `json:"interrupted"`
	OK                bool             `json:"ok"`
	StartedAt         time.Time        `json:"started_at"`
	FinishedAt        time.Time        `json:"finished_at"`
}

func newReport(cfg config) *report {
	rep := &report{
		Mode:          cfg.mode,
		HotAgent:      cfg.hotAgent,
		QuotaClaim:    cfg.quota && cfg.mode == "claim",
		BatchClaim:    cfg.batchClaim && cfg.mode == "claim",
		BatchSize:     cfg.batchSize,
		BufferedUsage: cfg.buffer && cfg.mode == "usage",
		Runs:          cfg.runs,
		Concurrency:   cfg.concurrency,
		Cleanup:       cfg.cleanup,
		StartedAt:     time.Now().UTC(),
	}
	if cfg.mode == "poll" {
		rep.Polls = cfg.polls
	}
	if cfg.mode == "usage" {
		rep.Steps = cfg.steps
	}
	if cfg.mode == "fair" {
		rep.FairOtherAgents = cfg.fairOtherAgents
		rep.FairHeads = cfg.fairHeads
		rep.FairPerAgent = cfg.fairPerAgent
	}
	return rep
}

// measurement is the shared result of one concurrent phase. Latency is
// indexed by operation number so independent workers never append to a shared
// slice. Slots for operations that were not attempted stay zero.
type measurement struct {
	latencies []time.Duration
	completed int64
	errors    int64
	samples   []string
	elapsed   time.Duration
}

func runConcurrent(ctx context.Context, total, concurrency int, fn func(context.Context, int) error) *measurement {
	m := &measurement{latencies: make([]time.Duration, total)}
	if concurrency > total {
		concurrency = total
	}
	if concurrency < 1 {
		concurrency = 1
	}

	var next int64
	var completed, failed atomic.Int64
	var samplesMu sync.Mutex
	start := time.Now()

	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				i := int(atomic.AddInt64(&next, 1)) - 1
				if i >= total {
					return
				}
				begin := time.Now()
				err := fn(ctx, i)
				elapsed := time.Since(begin)
				if err != nil {
					// A canceled call is shutdown, not a failed operation.
					if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
						return
					}
					failed.Add(1)
					samplesMu.Lock()
					if len(m.samples) < 5 {
						m.samples = append(m.samples, fmt.Sprintf("op %d: %v", i, err))
					}
					samplesMu.Unlock()
					continue
				}
				m.latencies[i] = elapsed
				completed.Add(1)
			}
		}()
	}
	wg.Wait()

	m.elapsed = time.Since(start)
	m.completed = completed.Load()
	m.errors = failed.Load()
	return m
}

func (m *measurement) apply(rep *report) {
	rep.Errors = m.errors
	rep.ErrorSamples = append([]string(nil), m.samples...)
	rep.DurationMS = durationMS(m.elapsed)
	rep.Latency = buildLatencyReport(m.latencies)
}

func durationMS(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

func buildLatencyReport(samples []time.Duration) latencyReport {
	durations := make([]time.Duration, 0, len(samples))
	var sum time.Duration
	for _, d := range samples {
		if d <= 0 {
			continue
		}
		durations = append(durations, d)
		sum += d
	}
	out := latencyReport{Count: len(durations)}
	if len(durations) == 0 {
		return out
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	out.MeanMS = durationMS(sum / time.Duration(len(durations)))
	out.MinMS = durationMS(durations[0])
	out.MaxMS = durationMS(durations[len(durations)-1])
	out.P50MS = durationMS(percentile(durations, 0.50))
	out.P95MS = durationMS(percentile(durations, 0.95))
	out.P99MS = durationMS(percentile(durations, 0.99))
	return out
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(p*float64(len(sorted)))) - 1
	if rank < 0 {
		rank = 0
	}
	if rank >= len(sorted) {
		rank = len(sorted) - 1
	}
	return sorted[rank]
}

func printHumanReport(w io.Writer, rep *report) {
	fmt.Fprintf(w, "scenario:   %s\n", rep.Scenario)
	fmt.Fprintf(w, "mode:       %s (hot_agent=%t, quota_claim=%t, batch_claim=%t, buffered_usage=%t)\n", rep.Mode, rep.HotAgent, rep.QuotaClaim, rep.BatchClaim, rep.BufferedUsage)
	fmt.Fprintf(w, "runs:       %d  concurrency: %d  polls: %d\n", rep.Runs, rep.Concurrency, rep.Polls)
	if rep.SeedMS > 0 {
		fmt.Fprintf(w, "seed:       %.1f ms\n", rep.SeedMS)
	}
	fmt.Fprintf(w, "duration:   %.1f ms  throughput: %.1f/s\n", rep.DurationMS, rep.ThroughputPerSec)
	fmt.Fprintf(w, "latency:    p50=%.2fms p95=%.2fms p99=%.2fms min=%.2fms max=%.2fms (n=%d)\n",
		rep.Latency.P50MS, rep.Latency.P95MS, rep.Latency.P99MS, rep.Latency.MinMS, rep.Latency.MaxMS, rep.Latency.Count)
	switch rep.Mode {
	case "enqueue":
		fmt.Fprintf(w, "created:    %d\n", rep.Created)
	case "claim":
		fmt.Fprintf(w, "claim:      claimed=%d not_claimed=%d rows_running=%d rows_queued=%d duplicate_claims=%d\n",
			rep.Claimed, rep.NotClaimed, rep.RowsRunning, rep.RowsQueued, rep.DuplicateClaims)
	case "poll":
		fmt.Fprintf(w, "poll:       queue_depth=%d empty_polls=%d\n", rep.QueueDepth, rep.EmptyPolls)
	case "usage":
		fmt.Fprintf(w, "usage:      events=%d steps=%d duplicates=%d rows_updated=%d\n",
			rep.UsageEvents, rep.Steps, rep.UsageDuplicates, rep.RowsUpdated)
	case "fair":
		fmt.Fprintf(w, "fair:       candidates=%d agents=%d hot_runs=%d\n", rep.FairCandidates, rep.FairAgents, rep.FairHotRuns)
		fmt.Fprintf(w, "classic:    candidates=%d agents=%d hot_runs=%d\n", rep.ClassicCandidates, rep.ClassicAgents, rep.ClassicHotRuns)
	}
	fmt.Fprintf(w, "errors:     %d\n", rep.Errors)
	for _, sample := range rep.ErrorSamples {
		fmt.Fprintf(w, "            %s\n", sample)
	}
	if rep.Cleanup {
		fmt.Fprintf(w, "cleanup:    %v (%v) %.1fms\n", rep.CleanupError == "", rep.CleanupRows, rep.CleanupMS)
	}
	fmt.Fprintf(w, "interrupted: %t\n", rep.Interrupted)
	fmt.Fprintf(w, "ok:         %t\n", rep.OK)
}
