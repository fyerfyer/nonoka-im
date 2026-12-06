package main

import (
	"fmt"
	"math"
	"sort"
	"sync/atomic"
)

const pushCountingScope = "originated_client_msg_ids"

// counterSnapshot is a thread-safe read of the atomic counters at a point in
// time. It is used to compare the measured window with the post-test drain.
type counterSnapshot struct {
	Sent         int64 `json:"sent"`
	Acked        int64 `json:"acked"`
	Pushed       int64 `json:"pushed"`
	Receipts     int64 `json:"receipts"`
	SendFailures int64 `json:"send_failures"`
}

type cooldownReport struct {
	DurationSec float64         `json:"duration_sec"`
	Measured    counterSnapshot `json:"measured_at_test_end"`
	After       counterSnapshot `json:"after_cooldown"`
}

// summary is the JSON report. Existing fields keep their names and meaning so
// older report tooling keeps working:
//
//   - users is the number of active clients in this process (historical field).
//   - active_users is the same value with an explicit name.
//   - total_users is the logical run size across all shards (-users).
//   - assigned_users is the number of tokens this shard attempted to connect.
//
// A process only counts pushes for client_msg_ids it originated. Total push
// throughput therefore requires summing all shard reports and cross-checking
// gateway metrics.
type summary struct {
	Users             int             `json:"users"`
	ActiveUsers       int             `json:"active_users"`
	TotalUsers        int             `json:"total_users"`
	AssignedUsers     int             `json:"assigned_users"`
	ShardIndex        int             `json:"shard_index"`
	ShardCount        int             `json:"shard_count"`
	Smooth            bool            `json:"smooth"`
	SDKPipeline       bool            `json:"sdk_pipeline"`
	SDKInflight       int             `json:"sdk_inflight"`
	PushCountingScope string          `json:"push_counting_scope"`
	DurationSec       float64         `json:"duration_sec"`
	MsgRatePerUser    float64         `json:"msg_rate_per_user"`
	MsgSize           int             `json:"msg_size"`
	TotalSent         int64           `json:"total_sent"`
	TotalAcked        int64           `json:"total_acked"`
	TotalPushed       int64           `json:"total_pushed"`
	TotalReceipts     int64           `json:"total_receipts"`
	Reconnects        int64           `json:"reconnects"`
	SendFailures      int64           `json:"send_failures"`
	AuthFailures      int64           `json:"auth_failures"`
	ConnectFailures   int64           `json:"connect_failures"`
	ExpectedSends     int64           `json:"expected_sends"`
	SentDeficit       int64           `json:"sent_deficit"`
	SentDeficitPct    float64         `json:"sent_deficit_pct"`
	SkippedTicks      int64           `json:"skipped_ticks"`
	AckLatency        latencies       `json:"ack_latency_ms"`
	PushLatency       latencies       `json:"push_latency_ms"`
	ReceiptLatency    latencies       `json:"receipt_latency_ms"`
	SchedulerLag      latencies       `json:"scheduler_lag_ms"`
	CooldownSec       float64         `json:"cooldown_sec,omitempty"`
	CooldownDrain     *cooldownReport `json:"cooldown_drain,omitempty"`
}

type latencies struct {
	Count int     `json:"count"`
	Min   float64 `json:"min_ms"`
	Max   float64 `json:"max_ms"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
}

func newSummary(activeUsers, totalUsers, assignedUsers int, reconnects, authFailures, connectFailures int64, final counterSnapshot, ack, push, receipt []float64, sched schedulerReport) summary {
	deficit := sched.Expected - final.Sent
	deficitPct := 0.0
	if sched.Expected > 0 {
		deficitPct = round(float64(deficit) / float64(sched.Expected) * 100)
	}
	pipeline := sdkPipelineActive()
	inflight := 0
	if pipeline {
		inflight = effectiveSDKInflight(*sdkInflight, *msgRate)
	}
	return summary{
		Users:             activeUsers,
		ActiveUsers:       activeUsers,
		TotalUsers:        totalUsers,
		AssignedUsers:     assignedUsers,
		ShardIndex:        *shardIndex,
		ShardCount:        *shardCount,
		Smooth:            *smooth,
		SDKPipeline:       pipeline,
		SDKInflight:       inflight,
		PushCountingScope: pushCountingScope,
		DurationSec:       duration.Seconds(),
		MsgRatePerUser:    *msgRate,
		MsgSize:           *msgSize,
		TotalSent:         final.Sent,
		TotalAcked:        final.Acked,
		TotalPushed:       final.Pushed,
		TotalReceipts:     final.Receipts,
		Reconnects:        reconnects,
		SendFailures:      final.SendFailures,
		AuthFailures:      authFailures,
		ConnectFailures:   connectFailures,
		ExpectedSends:     sched.Expected,
		SentDeficit:       deficit,
		SentDeficitPct:    deficitPct,
		SkippedTicks:      sched.Skipped,
		AckLatency:        computeLatencies(ack),
		PushLatency:       computeLatencies(push),
		ReceiptLatency:    computeLatencies(receipt),
		SchedulerLag:      computeLatencies(sched.Lags),
	}
}

func takeCounters(sent, acked, pushed, receipts, sendFailures *int64) counterSnapshot {
	return counterSnapshot{
		Sent:         atomic.LoadInt64(sent),
		Acked:        atomic.LoadInt64(acked),
		Pushed:       atomic.LoadInt64(pushed),
		Receipts:     atomic.LoadInt64(receipts),
		SendFailures: atomic.LoadInt64(sendFailures),
	}
}

func computeLatencies(values []float64) latencies {
	if len(values) == 0 {
		return latencies{}
	}
	sort.Float64s(values)
	sum := 0.0
	min := values[0]
	max := values[0]
	for _, v := range values {
		sum += v
		if v < min {
			min = v
		}
		if v > max {
			max = v
		}
	}
	return latencies{
		Count: len(values),
		Min:   round(min),
		Max:   round(max),
		Mean:  round(sum / float64(len(values))),
		P50:   round(percentile(values, 0.5)),
		P95:   round(percentile(values, 0.95)),
		P99:   round(percentile(values, 0.99)),
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p * float64(len(sorted)-1)))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round(v float64) float64 {
	return math.Round(v*1000) / 1000
}

func percent(part, total int64) float64 {
	if total == 0 {
		return 0
	}
	return float64(part) / float64(total) * 100
}

func printReport(r summary) {
	fmt.Println("\n========== Load Test Report ==========")
	fmt.Printf("Active users:        %d (assigned %d, total %d, shard %d/%d)\n",
		r.ActiveUsers, r.AssignedUsers, r.TotalUsers, r.ShardIndex, r.ShardCount)
	fmt.Printf("Duration:            %.1fs\n", r.DurationSec)
	if r.CooldownSec > 0 {
		fmt.Printf("Cooldown:            %.1fs (counters below read after drain)\n", r.CooldownSec)
	}
	fmt.Printf("Scheduler:           smooth=%t skipped_ticks=%d\n", r.Smooth, r.SkippedTicks)
	if *mode == "sdk" {
		fmt.Printf("SDK pipeline:        %t inflight_per_user=%d\n", r.SDKPipeline, r.SDKInflight)
	}
	fmt.Printf("Sends scheduled:     %d (deficit %d, %.2f%%)\n",
		r.ExpectedSends, r.SentDeficit, r.SentDeficitPct)
	fmt.Printf("Messages sent:       %d\n", r.TotalSent)
	fmt.Printf("Messages ACKed:      %d (%.2f%%)\n", r.TotalAcked, percent(r.TotalAcked, r.TotalSent))
	fmt.Printf("Messages pushed:     %d (only client_msg_ids originated by this process)\n", r.TotalPushed)
	fmt.Printf("Send receipts:       %d\n", r.TotalReceipts)
	fmt.Printf("Forced reconnects:   %d\n", r.Reconnects)
	fmt.Printf("Send failures:       %d\n", r.SendFailures)
	fmt.Printf("Connect failures:    %d\n", r.ConnectFailures)
	fmt.Printf("Auth failures:       %d\n", r.AuthFailures)
	fmt.Printf("Effective send rate: %.2f msg/s\n", float64(r.TotalSent)/r.DurationSec)
	fmt.Println("\nLatency (ms):")
	fmt.Printf("  ACK:      count=%d  min=%.3f  mean=%.3f  p50=%.3f  p95=%.3f  p99=%.3f  max=%.3f\n",
		r.AckLatency.Count, r.AckLatency.Min, r.AckLatency.Mean, r.AckLatency.P50, r.AckLatency.P95, r.AckLatency.P99, r.AckLatency.Max)
	fmt.Printf("  Push:     count=%d  min=%.3f  mean=%.3f  p50=%.3f  p95=%.3f  p99=%.3f  max=%.3f\n",
		r.PushLatency.Count, r.PushLatency.Min, r.PushLatency.Mean, r.PushLatency.P50, r.PushLatency.P95, r.PushLatency.P99, r.PushLatency.Max)
	fmt.Printf("  Receipt:  count=%d  min=%.3f  mean=%.3f  p50=%.3f  p95=%.3f  p99=%.3f  max=%.3f\n",
		r.ReceiptLatency.Count, r.ReceiptLatency.Min, r.ReceiptLatency.Mean, r.ReceiptLatency.P50, r.ReceiptLatency.P95, r.ReceiptLatency.P99, r.ReceiptLatency.Max)
	fmt.Printf("  Sched:    count=%d  min=%.3f  mean=%.3f  p50=%.3f  p95=%.3f  p99=%.3f  max=%.3f\n",
		r.SchedulerLag.Count, r.SchedulerLag.Min, r.SchedulerLag.Mean, r.SchedulerLag.P50, r.SchedulerLag.P95, r.SchedulerLag.P99, r.SchedulerLag.Max)
}

// printCooldownDrain prints what arrived after the measured window ended. A
// large delta usually means the client or pipeline was still draining when
// the timer stopped; it is not extra load, just late delivery.
func printCooldownDrain(r summary) {
	d := r.CooldownDrain
	if d == nil {
		return
	}
	fmt.Printf("\n========== Post-Cooldown Drain (%.1fs) ==========\n", d.DurationSec)
	fmt.Printf("%-14s %14s %14s %14s\n", "Counter", "test end", "after drain", "delta")
	fmt.Printf("%-14s %14d %14d %+14d\n", "ACKed", d.Measured.Acked, d.After.Acked, d.After.Acked-d.Measured.Acked)
	fmt.Printf("%-14s %14d %14d %+14d\n", "Pushed", d.Measured.Pushed, d.After.Pushed, d.After.Pushed-d.Measured.Pushed)
	fmt.Printf("%-14s %14d %14d %+14d\n", "Receipts", d.Measured.Receipts, d.After.Receipts, d.After.Receipts-d.Measured.Receipts)
	fmt.Printf("%-14s %13.2f%% %13.2f%%\n", "ACK ratio",
		percent(d.Measured.Acked, d.Measured.Sent), percent(d.After.Acked, d.After.Sent))
	fmt.Printf("%-14s %13.2f%% %13.2f%%\n", "Receipt ratio",
		percent(d.Measured.Receipts, d.Measured.Sent), percent(d.After.Receipts, d.After.Sent))
}
