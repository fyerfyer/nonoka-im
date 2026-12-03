package main

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fyerfyer/nonoka-im/pkg/sdk"
)

type pendingKey struct {
	userID       int64
	triggerMsgID int64
}

type pendingSend struct {
	startedAt    time.Time
	triggerMsgID int64
	runID        uint64
}

type terminalRecord struct {
	at           time.Time
	runID        uint64
	eventType    sdk.RunEventType
	inputTokens  int64
	outputTokens int64
}

type trackerSnapshot struct {
	latencies     []float64
	sendLatencies []float64
	completed     int64
	failed        int64
	cancelled     int64
	inputTokens   int64
	outputTokens  int64
	peak          int
}

// tracker correlates (user, trigger message) pairs with terminal run events.
// It also buffers terminal events that arrive before the HTTP/WS send call has
// returned the trigger message ID: the run stream and the send receipt share a
// WebSocket, so that race is possible under load.
type tracker struct {
	mu sync.Mutex

	pending map[pendingKey]*pendingSend
	early   map[pendingKey]terminalRecord
	// acceptEarly buffers unmatched terminal events for the measured window
	// only. Warmup traffic is deliberately not correlated and would otherwise
	// grow this map under high rates.
	acceptEarly bool

	latencies     []float64
	sendLatencies []float64
	completed     int64
	failed        int64
	cancelled     int64
	inputTokens   int64
	outputTokens  int64
	peak          int
}

func newTracker() *tracker {
	return &tracker{
		pending: make(map[pendingKey]*pendingSend),
		early:   make(map[pendingKey]terminalRecord),
	}
}

func (t *tracker) recordSend(d time.Duration) {
	if d < 0 {
		d = 0
	}
	t.mu.Lock()
	t.sendLatencies = append(t.sendLatencies, float64(d)/float64(time.Millisecond))
	t.mu.Unlock()
}

func (t *tracker) arm(userID, triggerMsgID int64, startedAt time.Time) {
	if triggerMsgID <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := pendingKey{userID: userID, triggerMsgID: triggerMsgID}
	if early, ok := t.early[key]; ok {
		delete(t.early, key)
		t.recordLocked(early, startedAt)
		return
	}
	t.pending[key] = &pendingSend{startedAt: startedAt, triggerMsgID: triggerMsgID}
	if len(t.pending) > t.peak {
		t.peak = len(t.pending)
	}
}

func (t *tracker) observe(userID int64, event *sdk.RunEvent) {
	if event == nil || event.TriggerMsgID <= 0 || event.RunID == 0 {
		return
	}
	t.mu.Lock()
	if pending, ok := t.pending[pendingKey{userID: userID, triggerMsgID: event.TriggerMsgID}]; ok {
		pending.runID = event.RunID
	}
	t.mu.Unlock()
}

func (t *tracker) terminal(userID int64, event *sdk.RunEvent) {
	if event == nil || event.TriggerMsgID <= 0 || !event.Type.Terminal() {
		return
	}
	key := pendingKey{userID: userID, triggerMsgID: event.TriggerMsgID}
	record := terminalRecord{
		at: time.Now(), runID: event.RunID, eventType: event.Type,
		inputTokens: int64(event.InputTokens), outputTokens: int64(event.OutputTokens),
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if pending, ok := t.pending[key]; ok {
		delete(t.pending, key)
		t.recordLocked(record, pending.startedAt)
		return
	}
	// Unknown trigger: either the send call has not returned yet (early
	// terminal) or this is warmup/another process's event. Only the measured
	// window buffers early terminals; warmup event volume must not grow this
	// map.
	if !t.acceptEarly {
		return
	}
	t.early[key] = record
	t.pruneEarlyLocked(record.at)
}

// setAcceptEarly toggles the early-terminal buffer. Disabling it also drops
// buffered records, which are only useful during the measured window.
func (t *tracker) setAcceptEarly(accept bool) {
	t.mu.Lock()
	t.acceptEarly = accept
	if !accept {
		clear(t.early)
	}
	t.mu.Unlock()
}

func (t *tracker) recordLocked(record terminalRecord, startedAt time.Time) {
	latencyMS := float64(record.at.Sub(startedAt)) / float64(time.Millisecond)
	if latencyMS < 0 {
		latencyMS = 0
	}
	t.latencies = append(t.latencies, latencyMS)
	switch record.eventType {
	case sdk.RunEventCompleted:
		t.completed++
	case sdk.RunEventFailed:
		t.failed++
	case sdk.RunEventCancelled:
		t.cancelled++
	}
	t.inputTokens += record.inputTokens
	t.outputTokens += record.outputTokens
}

func (t *tracker) pruneEarlyLocked(now time.Time) {
	if len(t.early) <= 1024 {
		return
	}
	for key, record := range t.early {
		if now.Sub(record.at) > 2*time.Minute {
			delete(t.early, key)
		}
	}
	if len(t.early) > 8192 {
		clear(t.early)
	}
}

func (t *tracker) pendingCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.pending)
}

// abandonPending drops all sends that never produced a terminal event and
// returns their count. They are reported as timed_out.
func (t *tracker) abandonPending() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	remaining := int64(len(t.pending))
	clear(t.pending)
	return remaining
}

func (t *tracker) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pending = make(map[pendingKey]*pendingSend)
	t.early = make(map[pendingKey]terminalRecord)
	t.latencies = nil
	t.completed = 0
	t.failed = 0
	t.cancelled = 0
	t.inputTokens = 0
	t.outputTokens = 0
	t.peak = 0
	t.acceptEarly = false
}

func (t *tracker) snapshot() trackerSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return trackerSnapshot{
		latencies:     append([]float64(nil), t.latencies...),
		sendLatencies: append([]float64(nil), t.sendLatencies...),
		completed:     t.completed,
		failed:        t.failed,
		cancelled:     t.cancelled,
		inputTokens:   t.inputTokens,
		outputTokens:  t.outputTokens,
		peak:          t.peak,
	}
}

type loadCounters struct {
	sent              atomic.Int64
	sendErrors        atomic.Int64
	skippedTicks      atomic.Int64
	sendErrLogged     atomic.Bool
	unconfirmedLogged atomic.Bool
}

func (c *loadCounters) reset() {
	c.sent.Store(0)
	c.sendErrors.Store(0)
	c.skippedTicks.Store(0)
	c.sendErrLogged.Store(false)
	c.unconfirmedLogged.Store(false)
}

type loadUser struct {
	index     int
	userID    int64
	agentID   int64
	botUserID int64
	topic     string

	client    *sdk.Client
	events    <-chan sdk.RealtimeEvent
	cancelSub func()
	seq       atomic.Uint64
}

func runLoad(ctx context.Context, o options, state *setupState) (*Report, error) {
	startedAt := time.Now()
	logf("load: connecting %d users across %d gateway(s), rate %.2f msg/s/user, window %s",
		len(state.Users), len(o.GatewayURLs), o.Rate, o.Duration)

	users := make([]*loadUser, 0, len(state.Users))
	var usersMu sync.Mutex
	var connectErrors atomic.Int64
	var firstConnectError atomic.Bool
	err := concurrentEach(len(state.Users), o.SetupConcurrency, func(i int) error {
		su := state.Users[i]
		user, err := connectLoadUser(ctx, o, su)
		if err != nil {
			connectErrors.Add(1)
			if firstConnectError.CompareAndSwap(false, true) {
				logf("connect user %d (%d): %v", su.Index, su.UserID, err)
			}
			return nil
		}
		usersMu.Lock()
		users = append(users, user)
		usersMu.Unlock()
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(users, func(i, j int) bool { return users[i].index < users[j].index })
	if len(users) == 0 {
		return nil, fmt.Errorf("no users connected (%d connect errors); check -gateways and the stack", connectErrors.Load())
	}
	logf("load: %d/%d users connected (%d connect errors)", len(users), len(state.Users), connectErrors.Load())

	eventCtx, eventCancel := context.WithCancel(ctx)
	var eventWG sync.WaitGroup
	tr := newTracker()
	for _, user := range users {
		eventWG.Add(1)
		go func(user *loadUser) {
			defer eventWG.Done()
			user.eventLoop(eventCtx, tr)
		}(user)
	}

	stopUsers := func() {
		eventCancel()
		eventWG.Wait()
		for _, user := range users {
			if user.cancelSub != nil {
				user.cancelSub()
			}
			if user.client != nil {
				_ = user.client.Close()
			}
		}
	}

	counters := &loadCounters{}
	interval := time.Duration(float64(time.Second) / o.Rate)
	if interval < time.Millisecond {
		interval = time.Millisecond
	}

	warmupStartedAt := time.Now()
	if o.Warmup > 0 {
		logf("load: warmup for %s", o.Warmup)
		runSendWindow(ctx, users, warmupStartedAt, o.Warmup, interval, false, tr, counters)
		logf("load: warmup complete (%d sends, %d send errors); resetting measurements",
			counters.sent.Load(), counters.sendErrors.Load())
		tr.reset()
		counters.reset()
	}

	measuredStartedAt := time.Now()
	tr.setAcceptEarly(true)
	logf("load: measuring for %s", o.Duration)
	runSendWindow(ctx, users, measuredStartedAt, o.Duration, interval, true, tr, counters)
	measuredEndedAt := time.Now()
	pendingAtEnd := tr.pendingCount()
	logf("load: measured window closed (%d sent, %d send errors, %d pending)",
		counters.sent.Load(), counters.sendErrors.Load(), pendingAtEnd)

	if o.Cooldown > 0 {
		logf("load: cooling down for %s so in-flight runs can finish", o.Cooldown)
		timer := time.NewTimer(o.Cooldown)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	cooldownEndedAt := time.Now()
	timedOut := tr.abandonPending()
	tr.setAcceptEarly(false)
	snapshot := tr.snapshot()
	stopUsers()
	finishedAt := time.Now()

	agentSet := make(map[int64]struct{}, len(users))
	for _, user := range users {
		agentSet[user.agentID] = struct{}{}
	}

	measuredSeconds := measuredEndedAt.Sub(measuredStartedAt).Seconds()
	if measuredSeconds <= 0 {
		measuredSeconds = o.Duration.Seconds()
	}
	throughput := 0.0
	if measuredSeconds > 0 {
		throughput = float64(snapshot.completed) / measuredSeconds
	}

	report := &Report{
		Users:            len(users),
		ConfiguredUsers:  o.Users,
		Agents:           len(agentSet),
		AgentCount:       state.AgentCount,
		HotAgents:        state.HotAgents,
		Rate:             o.Rate,
		Duration:         measuredSeconds,
		Sent:             counters.sent.Load(),
		SendErrors:       counters.sendErrors.Load(),
		RunsCompleted:    snapshot.completed,
		RunsFailed:       snapshot.failed,
		RunsCancelled:    snapshot.cancelled,
		TimedOut:         timedOut,
		ThroughputPerSec: throughput,
		LatencyMS:        buildLatencyStats(snapshot.latencies),
		SendLatencyMS:    buildLatencyStats(snapshot.sendLatencies),
		PendingAtEnd:     int64(pendingAtEnd),
		PendingPeak:      int64(snapshot.peak),
		SkippedTicks:     counters.skippedTicks.Load(),
		ConnectErrors:    connectErrors.Load(),
		RunTokens:        RunTokens{Input: snapshot.inputTokens, Output: snapshot.outputTokens, Total: snapshot.inputTokens + snapshot.outputTokens},
		BaseURL:          o.BaseURL,
		Gateways:         append([]string(nil), o.GatewayURLs...),
		Timestamps: ReportTimestamps{
			StartedAt:         startedAt,
			WarmupStartedAt:   warmupStartedAt,
			MeasuredStartedAt: measuredStartedAt,
			MeasuredEndedAt:   measuredEndedAt,
			CooldownEndedAt:   cooldownEndedAt,
			FinishedAt:        finishedAt,
		},
	}
	return report, nil
}

func connectLoadUser(ctx context.Context, o options, su stateUser) (*loadUser, error) {
	client, err := sdk.New(sdk.Config{
		BaseURL:     o.BaseURL,
		TokenSource: sdk.StaticToken(su.Token),
		Timeout:     30 * time.Second,
		Realtime: sdk.RealtimeConfig{
			GatewayURLs: rotateGateways(o.GatewayURLs, su.Index),
			DeviceID:    fmt.Sprintf("agent-load-%d", su.Index),
		},
	})
	if err != nil {
		return nil, err
	}
	connectCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := client.Connect(connectCtx); err != nil {
		_ = client.Close()
		return nil, err
	}
	events, cancelSub := client.Realtime.SubscribeWithBuffer(2048)
	return &loadUser{
		index: su.Index, userID: su.UserID, agentID: su.AgentID, botUserID: su.BotUserID,
		topic: su.Topic, client: client, events: events, cancelSub: cancelSub,
	}, nil
}

func rotateGateways(urls []string, index int) []string {
	if len(urls) <= 1 {
		return append([]string(nil), urls...)
	}
	offset := index % len(urls)
	out := make([]string, 0, len(urls))
	out = append(out, urls[offset:]...)
	out = append(out, urls[:offset]...)
	return out
}

func (u *loadUser) eventLoop(ctx context.Context, tr *tracker) {
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-u.events:
			if !ok {
				return
			}
			if event.Type != sdk.RealtimeAgentRunEvent || event.RunEvent == nil {
				continue
			}
			if event.RunEvent.Type.Terminal() {
				tr.terminal(u.userID, event.RunEvent)
			} else {
				tr.observe(u.userID, event.RunEvent)
			}
		}
	}
}

func runSendWindow(ctx context.Context, users []*loadUser, start time.Time, window, interval time.Duration, measure bool, tr *tracker, counters *loadCounters) {
	if window <= 0 || len(users) == 0 || interval <= 0 {
		return
	}
	deadline := start.Add(window)
	var wg sync.WaitGroup
	for i, user := range users {
		phase := time.Duration(float64(interval) * float64(i) / float64(len(users)))
		wg.Add(1)
		go func(user *loadUser, phase time.Duration) {
			defer wg.Done()
			user.sendWindow(ctx, start, deadline, phase, interval, measure, tr, counters)
		}(user, phase)
	}
	wg.Wait()
}

func (u *loadUser) sendWindow(ctx context.Context, start, deadline time.Time, phase, interval time.Duration, measure bool, tr *tracker, counters *loadCounters) {
	defer waitUntil(ctx, deadline)
	next := start.Add(phase)
	if next.Before(time.Now()) {
		next = time.Now()
	}
	for {
		if !next.Before(deadline) {
			return
		}
		if wait := time.Until(next); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			return
		}
		u.sendOnce(ctx, tr, counters, measure)
		next = next.Add(interval)
		if now := time.Now(); !now.Before(next) {
			missed := int64(now.Sub(next)/interval) + 1
			counters.skippedTicks.Add(missed)
			next = next.Add(time.Duration(missed) * interval)
		}
	}
}

func waitUntil(ctx context.Context, deadline time.Time) {
	if wait := time.Until(deadline); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
}

func (u *loadUser) sendOnce(ctx context.Context, tr *tracker, counters *loadCounters, measure bool) {
	seq := u.seq.Add(1)
	content := fmt.Sprintf("agent-load message %d", seq)
	startedAt := time.Now()

	sendCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	result, err := u.client.Messages.SendText(sendCtx, u.topic, content)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		counters.sendErrors.Add(1)
		if counters.sendErrLogged.CompareAndSwap(false, true) {
			logf("load: first send error (user %d): %v", u.userID, err)
		}
		return
	}

	var triggerMsgID int64
	var clientMessageID string
	if result != nil {
		triggerMsgID = result.MessageID
		clientMessageID = result.ClientMessageID
	}
	if triggerMsgID == 0 && clientMessageID != "" {
		lookupCtx, lookupCancel := context.WithTimeout(ctx, 5*time.Second)
		sent, lookupErr := u.client.Messages.GetByClientID(lookupCtx, u.topic, clientMessageID)
		lookupCancel()
		if lookupErr == nil && sent != nil {
			triggerMsgID = sent.MessageID
		}
	}
	if triggerMsgID == 0 {
		counters.sendErrors.Add(1)
		if counters.unconfirmedLogged.CompareAndSwap(false, true) {
			logf("load: first unconfirmed send (user %d, client message %q)", u.userID, clientMessageID)
		}
		return
	}

	counters.sent.Add(1)
	if measure {
		tr.recordSend(time.Since(startedAt))
		tr.arm(u.userID, triggerMsgID, startedAt)
	}
}
