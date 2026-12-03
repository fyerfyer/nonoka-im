package main

import (
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/pkg/sdk"
)

func TestTrackerMatchesEarlyTerminal(t *testing.T) {
	tr := newTracker()
	tr.setAcceptEarly(true)
	tr.terminal(1, &sdk.RunEvent{
		RunID: 7, Type: sdk.RunEventCompleted, TriggerMsgID: 42,
		InputTokens: 3, OutputTokens: 5,
	})
	tr.arm(1, 42, time.Now().Add(-20*time.Millisecond))

	snapshot := tr.snapshot()
	if snapshot.completed != 1 {
		t.Fatalf("completed = %d, want 1", snapshot.completed)
	}
	if len(snapshot.latencies) != 1 {
		t.Fatalf("latency count = %d, want 1", len(snapshot.latencies))
	}
	if snapshot.latencies[0] < 0 {
		t.Fatalf("latency = %v, want >= 0", snapshot.latencies[0])
	}
	if got := snapshot.inputTokens + snapshot.outputTokens; got != 8 {
		t.Fatalf("tokens = %d, want 8", got)
	}
	if pending := tr.pendingCount(); pending != 0 {
		t.Fatalf("pending = %d, want 0", pending)
	}
}

func TestTrackerMatchesArmedSend(t *testing.T) {
	tr := newTracker()
	started := time.Now().Add(-25 * time.Millisecond)
	tr.arm(9, 100, started)
	if pending := tr.pendingCount(); pending != 1 {
		t.Fatalf("pending = %d, want 1", pending)
	}
	tr.terminal(9, &sdk.RunEvent{Type: sdk.RunEventFailed, TriggerMsgID: 100})
	snapshot := tr.snapshot()
	if snapshot.failed != 1 || snapshot.completed != 0 {
		t.Fatalf("failed/completed = %d/%d, want 1/0", snapshot.failed, snapshot.completed)
	}
	if len(snapshot.latencies) != 1 || snapshot.latencies[0] < 0 {
		t.Fatalf("latencies = %v, want one non-negative sample", snapshot.latencies)
	}
}

func TestTrackerDoesNotMatchOtherTrigger(t *testing.T) {
	tr := newTracker()
	tr.arm(1, 10, time.Now())
	tr.terminal(1, &sdk.RunEvent{Type: sdk.RunEventCompleted, TriggerMsgID: 11})
	if pending := tr.pendingCount(); pending != 1 {
		t.Fatalf("pending = %d, want 1", pending)
	}
	if snapshot := tr.snapshot(); snapshot.completed != 0 || len(snapshot.latencies) != 0 {
		t.Fatalf("snapshot = %+v, want no matched terminal", snapshot)
	}
}

func TestTrackerDoesNotBufferEarlyOutsideMeasuredWindow(t *testing.T) {
	tr := newTracker()
	tr.terminal(1, &sdk.RunEvent{Type: sdk.RunEventCompleted, TriggerMsgID: 42})
	tr.arm(1, 42, time.Now())
	if snapshot := tr.snapshot(); snapshot.completed != 0 || len(snapshot.latencies) != 0 {
		t.Fatalf("snapshot = %+v, want warmup terminal ignored", snapshot)
	}
}

func TestTrackerAbandonPendingCountsTimeouts(t *testing.T) {
	tr := newTracker()
	tr.arm(1, 10, time.Now())
	tr.arm(1, 11, time.Now())
	if got := tr.abandonPending(); got != 2 {
		t.Fatalf("abandoned = %d, want 2", got)
	}
	if pending := tr.pendingCount(); pending != 0 {
		t.Fatalf("pending = %d, want 0", pending)
	}
	if snapshot := tr.snapshot(); snapshot.completed != 0 || len(snapshot.latencies) != 0 {
		t.Fatalf("snapshot = %+v, want no terminal samples", snapshot)
	}
}

func TestPlanAgents(t *testing.T) {
	tests := []struct {
		name               string
		users, agents, hot int
		wantCount          int
		wantPerUser        bool
		wantHot            int
	}{
		{name: "default hot pool", users: 8, agents: 0, hot: 1, wantCount: 1, wantHot: 1},
		{name: "hot zero is per user", users: 8, agents: 0, hot: 0, wantCount: 8, wantPerUser: true},
		{name: "hot equal users is per user", users: 8, agents: 0, hot: 8, wantCount: 8, wantPerUser: true},
		{name: "agents wins over hot", users: 8, agents: 4, hot: 1, wantCount: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := planAgents(tt.users, tt.agents, tt.hot)
			if plan.Count != tt.wantCount || plan.PerUser != tt.wantPerUser || plan.HotAgents != tt.wantHot {
				t.Fatalf("plan = %+v, want count=%d perUser=%t hot=%d",
					plan, tt.wantCount, tt.wantPerUser, tt.wantHot)
			}
		})
	}
}
