package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// Report is the machine-readable result of one agent load run.
type Report struct {
	Users            int              `json:"users"`
	ConfiguredUsers  int              `json:"configured_users"`
	Agents           int              `json:"agents"`
	AgentCount       int              `json:"agent_count"`
	HotAgents        int              `json:"hot_agents"`
	Rate             float64          `json:"rate"`
	Duration         float64          `json:"duration"`
	Sent             int64            `json:"sent"`
	SendErrors       int64            `json:"send_errors"`
	RunsCompleted    int64            `json:"runs_completed"`
	RunsFailed       int64            `json:"runs_failed"`
	RunsCancelled    int64            `json:"runs_cancelled"`
	TimedOut         int64            `json:"timed_out"`
	ThroughputPerSec float64          `json:"throughput_per_sec"`
	LatencyMS        LatencyStats     `json:"latency_ms"`
	SendLatencyMS    LatencyStats     `json:"send_latency_ms"`
	PendingAtEnd     int64            `json:"pending_at_end"`
	PendingPeak      int64            `json:"pending_peak"`
	SkippedTicks     int64            `json:"skipped_ticks"`
	ConnectErrors    int64            `json:"connect_errors"`
	RunTokens        RunTokens        `json:"run_tokens"`
	BaseURL          string           `json:"base_url,omitempty"`
	Gateways         []string         `json:"gateways,omitempty"`
	Timestamps       ReportTimestamps `json:"timestamps"`
}

type LatencyStats struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean"`
	Min   float64 `json:"min"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
}

type RunTokens struct {
	Input  int64 `json:"input"`
	Output int64 `json:"output"`
	Total  int64 `json:"total"`
}

type ReportTimestamps struct {
	StartedAt         time.Time `json:"started_at"`
	WarmupStartedAt   time.Time `json:"warmup_started_at"`
	MeasuredStartedAt time.Time `json:"measured_started_at"`
	MeasuredEndedAt   time.Time `json:"measured_ended_at"`
	CooldownEndedAt   time.Time `json:"cooldown_ended_at"`
	FinishedAt        time.Time `json:"finished_at"`
}

func buildLatencyStats(samples []float64) LatencyStats {
	if len(samples) == 0 {
		return LatencyStats{}
	}
	sorted := append([]float64(nil), samples...)
	sort.Float64s(sorted)
	var sum float64
	for _, sample := range sorted {
		sum += sample
	}
	return LatencyStats{
		Count: len(sorted),
		Mean:  sum / float64(len(sorted)),
		Min:   sorted[0],
		P50:   percentile(sorted, 50),
		P95:   percentile(sorted, 95),
		P99:   percentile(sorted, 99),
		Max:   sorted[len(sorted)-1],
	}
}

// percentile uses the nearest-rank definition, matching the existing loadtest
// reports: index = ceil(p/100*n)-1 over an ascending slice.
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func printHuman(w io.Writer, report *Report) {
	fmt.Fprintln(w, "Agent load test")
	fmt.Fprintf(w, "  users: %d active / %d configured, agents: %d used / %d created, hot_agents: %d\n",
		report.Users, report.ConfiguredUsers, report.Agents, report.AgentCount, report.HotAgents)
	fmt.Fprintf(w, "  rate: %.2f msg/s/user, measured: %.1fs\n", report.Rate, report.Duration)
	fmt.Fprintf(w, "  sent: %d, send_errors: %d, connect_errors: %d, skipped_ticks: %d\n",
		report.Sent, report.SendErrors, report.ConnectErrors, report.SkippedTicks)
	fmt.Fprintf(w, "  runs: completed=%d failed=%d cancelled=%d timed_out=%d\n",
		report.RunsCompleted, report.RunsFailed, report.RunsCancelled, report.TimedOut)
	fmt.Fprintf(w, "  queue: pending_at_end=%d pending_peak=%d\n", report.PendingAtEnd, report.PendingPeak)
	fmt.Fprintf(w, "  throughput: %.2f completed runs/s\n", report.ThroughputPerSec)
	lat := report.LatencyMS
	fmt.Fprintf(w, "  latency (send attempt -> terminal event): count=%d mean=%.1fms min=%.1fms p50=%.1fms p95=%.1fms p99=%.1fms max=%.1fms\n",
		lat.Count, lat.Mean, lat.Min, lat.P50, lat.P95, lat.P99, lat.Max)
	sendLat := report.SendLatencyMS
	fmt.Fprintf(w, "  send latency (HTTP accept): count=%d mean=%.1fms min=%.1fms p50=%.1fms p95=%.1fms p99=%.1fms max=%.1fms\n",
		sendLat.Count, sendLat.Mean, sendLat.Min, sendLat.P50, sendLat.P95, sendLat.P99, sendLat.Max)
	fmt.Fprintf(w, "  tokens: input=%d output=%d total=%d\n",
		report.RunTokens.Input, report.RunTokens.Output, report.RunTokens.Total)
	fmt.Fprintf(w, "  timestamps: started=%s measured=%s..%s finished=%s\n",
		report.Timestamps.StartedAt.Format(time.RFC3339),
		report.Timestamps.MeasuredStartedAt.Format(time.RFC3339),
		report.Timestamps.MeasuredEndedAt.Format(time.RFC3339),
		report.Timestamps.FinishedAt.Format(time.RFC3339))
}

func writeReport(path string, report *Report) error {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp, err := os.CreateTemp(dir, ".agent-load-report-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
