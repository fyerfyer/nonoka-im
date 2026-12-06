package main

import (
	"encoding/json"
	"testing"
)

func TestEffectiveSDKInflight(t *testing.T) {
	cases := []struct {
		name       string
		configured int
		rate       float64
		want       int
	}{
		{name: "explicit value is honored", configured: 32, rate: 1, want: 32},
		{name: "explicit value above old cap is honored", configured: 64, rate: 1, want: 64},
		{name: "auto from rate", configured: 0, rate: 1, want: 2},
		{name: "auto has a floor", configured: 0, rate: 0.01, want: 1},
		{name: "auto is capped at 16", configured: 0, rate: 100, want: 16},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := effectiveSDKInflight(tc.configured, tc.rate); got != tc.want {
				t.Fatalf("effectiveSDKInflight(%d, %v) = %d, want %d",
					tc.configured, tc.rate, got, tc.want)
			}
		})
	}
}

func TestSDKPipelineReportFields(t *testing.T) {
	oldMode, oldPipeline, oldInflight := *mode, *sdkPipeline, *sdkInflight
	defer func() {
		*mode, *sdkPipeline, *sdkInflight = oldMode, oldPipeline, oldInflight
	}()

	*mode = "sdk"
	*sdkPipeline = true
	*sdkInflight = 32
	report := newSummary(100, 100, 100, 0, 0, 0,
		counterSnapshot{Sent: 95, Acked: 95}, nil, nil, nil,
		schedulerReport{Expected: 100})

	if !report.SDKPipeline {
		t.Fatal("sdk_pipeline = false, want true for SDK mode with -sdk-pipeline")
	}
	if report.SDKInflight != 32 {
		t.Fatalf("sdk_inflight = %d, want 32", report.SDKInflight)
	}
	if report.SentDeficitPct != 5 {
		t.Fatalf("sent_deficit_pct = %v, want 5", report.SentDeficitPct)
	}

	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	for _, key := range []string{
		"sdk_pipeline", "sdk_inflight",
		"total_sent", "total_acked", "expected_sends",
		"sent_deficit", "sent_deficit_pct", "skipped_ticks",
	} {
		if _, ok := fields[key]; !ok {
			t.Errorf("report JSON is missing existing/required field %q", key)
		}
	}
}

func TestSDKPipelineReportFieldsAreOffWhenNotUsed(t *testing.T) {
	oldMode, oldPipeline, oldInflight := *mode, *sdkPipeline, *sdkInflight
	defer func() {
		*mode, *sdkPipeline, *sdkInflight = oldMode, oldPipeline, oldInflight
	}()

	cases := []struct {
		name     string
		mode     string
		pipeline bool
	}{
		{name: "raw mode ignores sdk flags", mode: "raw", pipeline: true},
		{name: "sdk mode without pipeline", mode: "sdk", pipeline: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			*mode = tc.mode
			*sdkPipeline = tc.pipeline
			*sdkInflight = 32
			report := newSummary(10, 10, 10, 0, 0, 0,
				counterSnapshot{Sent: 10, Acked: 10}, nil, nil, nil,
				schedulerReport{Expected: 10})
			if report.SDKPipeline {
				t.Fatal("sdk_pipeline = true, want false when the pipelined path is not active")
			}
			if report.SDKInflight != 0 {
				t.Fatalf("sdk_inflight = %d, want 0 when the pipelined path is not active",
					report.SDKInflight)
			}
		})
	}
}
