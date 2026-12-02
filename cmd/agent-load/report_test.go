package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestReportJSONContainsRequiredFields(t *testing.T) {
	report := &Report{
		Users: 2, Agents: 1, HotAgents: 1, Rate: 0.5, Duration: 30,
		Sent: 10, SendErrors: 1, RunsCompleted: 8, RunsFailed: 1, RunsCancelled: 0,
		TimedOut: 1, ThroughputPerSec: 0.27, PendingAtEnd: 0,
		LatencyMS:  LatencyStats{Count: 9, Mean: 150, Min: 140, P50: 150, P95: 160, P99: 170, Max: 170},
		Timestamps: ReportTimestamps{StartedAt: time.Now()},
	}
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, key := range []string{
		"users", "agents", "hot_agents", "rate", "duration", "sent", "send_errors",
		"runs_completed", "runs_failed", "runs_cancelled", "timed_out",
		"throughput_per_sec", "latency_ms", "send_latency_ms", "pending_at_end", "timestamps",
	} {
		if _, ok := decoded[key]; !ok {
			t.Fatalf("report JSON is missing %q: %s", key, data)
		}
	}
	latency, ok := decoded["latency_ms"].(map[string]any)
	if !ok {
		t.Fatalf("latency_ms = %T, want object", decoded["latency_ms"])
	}
	for _, key := range []string{"count", "mean", "min", "p50", "p95", "p99", "max"} {
		if _, ok := latency[key]; !ok {
			t.Fatalf("latency_ms is missing %q: %s", key, data)
		}
	}
}

func TestBuildLatencyStatsKnownValues(t *testing.T) {
	stats := buildLatencyStats([]float64{5, 1, 3, 2, 4})
	if stats.Count != 5 {
		t.Fatalf("count = %d, want 5", stats.Count)
	}
	if stats.Mean != 3 {
		t.Fatalf("mean = %v, want 3", stats.Mean)
	}
	if stats.Min != 1 || stats.Max != 5 {
		t.Fatalf("min/max = %v/%v, want 1/5", stats.Min, stats.Max)
	}
	if stats.P50 != 3 || stats.P95 != 5 || stats.P99 != 5 {
		t.Fatalf("percentiles = %+v, want p50=3 p95=5 p99=5", stats)
	}
}

func TestBuildLatencyStatsEmpty(t *testing.T) {
	stats := buildLatencyStats(nil)
	if stats.Count != 0 || stats.Mean != 0 || stats.Max != 0 {
		t.Fatalf("empty stats = %+v, want zero value", stats)
	}
}

func TestPercentileNearestRank(t *testing.T) {
	samples := make([]float64, 100)
	for i := range samples {
		samples[i] = float64(i + 1)
	}
	if got := percentile(samples, 50); got != 50 {
		t.Fatalf("p50 = %v, want 50", got)
	}
	if got := percentile(samples, 95); got != 95 {
		t.Fatalf("p95 = %v, want 95", got)
	}
	if got := percentile(samples, 99); got != 99 {
		t.Fatalf("p99 = %v, want 99", got)
	}
}
