package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fyerfyer/nonoka-im/pkg/sdk"
)

var firstSDKError atomic.Bool

// sdkPipelineActive reports whether the current run actually enables the SDK
// pipelined send path. Raw mode ignores the SDK flags, so it must report false
// even when -sdk-pipeline was passed.
func sdkPipelineActive() bool {
	return *mode == "sdk" && *sdkPipeline
}

// effectiveSDKInflight returns the per-user in-flight limit for SDK sends.
// An explicit -sdk-inflight value is honored as-is; 0 derives a small capacity
// from the message rate and caps the automatic value at 16 so a high rate does
// not silently create an unbounded goroutine fan-out.
func effectiveSDKInflight(configured int, rate float64) int {
	if configured > 0 {
		return configured
	}
	capacity := int(math.Ceil(rate * 2))
	if capacity < 1 {
		capacity = 1
	}
	if capacity > 16 {
		capacity = 16
	}
	return capacity
}

type sdkUser struct {
	id          int64
	globalIndex int
	token       string
	client      *sdk.Client
	events      <-chan sdk.RealtimeEvent
	cancel      func()
	sendSem     chan struct{}

	// scheduler is the measured-window scheduler (nil during warmup).
	scheduler *sendScheduler
}

type latencyCollector struct {
	mu      sync.Mutex
	ack     []float64
	push    []float64
	receipt []float64
}

func (c *latencyCollector) addAck(sec float64) {
	c.mu.Lock()
	c.ack = append(c.ack, sec*1000)
	c.mu.Unlock()
}

func (c *latencyCollector) addPush(sec float64) {
	c.mu.Lock()
	c.push = append(c.push, sec*1000)
	c.mu.Unlock()
}

func (c *latencyCollector) addReceipt(sec float64) {
	c.mu.Lock()
	c.receipt = append(c.receipt, sec*1000)
	c.mu.Unlock()
}

func (c *latencyCollector) snapshot() (ack, push, receipt []float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]float64(nil), c.ack...), append([]float64(nil), c.push...), append([]float64(nil), c.receipt...)
}

func (c *latencyCollector) reset() {
	c.mu.Lock()
	c.ack = c.ack[:0]
	c.push = c.push[:0]
	c.receipt = c.receipt[:0]
	c.mu.Unlock()
}

// runSDKLoad drives the same P2P ring through the public SDK instead of the
// raw WebSocket protocol. It is intentionally a separate mode so the two
// clients can be compared without sharing implementation shortcuts.
func runSDKLoad(wsURLs []string) {
	fmt.Printf("SDK mode: BaseURL=%s, WS=%v, Users=%d, Duration=%s, MsgRate=%.2f/s, MsgSize=%d\n",
		*baseURL, wsURLs, *users, *duration, *msgRate, *msgSize)

	ctx := context.Background()
	creds, authFailures, totalUsers := loadCredentials()
	assigned := len(creds)

	ring := make([]*sdkUser, assigned)
	var connectFailures int64
	var reconnects int64
	connectSem := make(chan struct{}, *setupConc)
	var connectWg sync.WaitGroup
	for i, rec := range creds {
		if rec.token == "" {
			continue
		}
		connectWg.Add(1)
		go func(idx int, rec tokenRecord) {
			defer connectWg.Done()
			connectSem <- struct{}{}
			defer func() { <-connectSem }()

			client, err := sdk.New(sdk.Config{
				BaseURL:     *baseURL,
				TokenSource: sdk.StaticToken(rec.token),
				Realtime: sdk.RealtimeConfig{
					GatewayURLs:    wsURLs,
					DeviceID:       "loadtest-sdk",
					DisableAutoAck: true,
					Hooks: sdk.RealtimeHooks{
						// Automatic reconnects (for example after a gateway
						// pod is killed) must be visible in the report. The
						// reconnect-storm counter below adds forced reconnects.
						OnReconnect: func() { atomic.AddInt64(&reconnects, 1) },
					},
				},
			})
			if err != nil {
				fmt.Printf("sdk user %d client: %v\n", idx, err)
				atomic.AddInt64(&connectFailures, 1)
				return
			}
			if err := client.Connect(ctx); err != nil {
				fmt.Printf("sdk user %d connect: %v\n", idx, err)
				_ = client.Close()
				atomic.AddInt64(&connectFailures, 1)
				return
			}
			events, cancel := client.Realtime.Subscribe()
			capacity := effectiveSDKInflight(*sdkInflight, *msgRate)
			ring[idx] = &sdkUser{
				id: rec.userID, globalIndex: rec.index, token: rec.token,
				client: client, events: events, cancel: cancel,
				sendSem: make(chan struct{}, capacity),
			}
		}(i, rec)
	}
	connectWg.Wait()

	active := 0
	for _, user := range ring {
		if user != nil {
			active++
		}
	}
	fmt.Printf("SDK active clients: %d/%d (assigned to this process; total users %d)\n", active, assigned, totalUsers)
	if active < 1 || (*chatMode == "p2p" && active < 2) {
		fmt.Println("not enough active SDK clients")
		os.Exit(1)
	}

	collector := &latencyCollector{}
	starts := &sync.Map{}
	var totalSent, totalAcked, totalPushed, totalReceipts, sendFailures int64
	groupTopic := ""
	if *chatMode == "group" {
		memberIDs := make([]int64, 0, active)
		for _, user := range ring {
			if user != nil {
				memberIDs = append(memberIDs, user.id)
			}
		}
		first := firstActiveSDKUser(ring)
		topic, err := resolveGroupTopic(ctx, ring[first].token, memberIDs)
		if err != nil {
			fmt.Printf("create sdk loadtest group: %v\n", err)
			os.Exit(1)
		}
		groupTopic = topic
	}

	eventCtx, eventCancel := context.WithCancel(ctx)
	defer eventCancel()
	for _, user := range ring {
		if user == nil {
			continue
		}
		go user.eventLoop(eventCtx, collector, starts, &totalPushed, &totalReceipts)
	}
	if *reconnectEvery > 0 {
		go reconnectStorm(eventCtx, ring, &reconnects, &connectFailures)
	}

	interval := sendInterval(*msgRate)

	fmt.Println("Warming up...")
	warmupStart := time.Now()
	warmupCtx, warmupCancel := context.WithTimeout(eventCtx, *warmup)
	var warmupWg sync.WaitGroup
	var sendWG sync.WaitGroup
	for i, user := range ring {
		if user == nil {
			continue
		}
		sched := newSendScheduler(warmupStart, *warmup, interval, user.globalIndex, totalUsers, *smooth)
		warmupWg.Add(1)
		go func(idx int, item *sdkUser, s *sendScheduler) {
			defer warmupWg.Done()
			item.sendLoop(warmupCtx, s, idx, ring, groupTopic, true, collector, starts, &totalSent, &totalAcked, &sendFailures, &sendWG)
		}(i, user, sched)
	}
	warmupWg.Wait()
	warmupCancel()
	atomic.StoreInt64(&totalSent, 0)
	atomic.StoreInt64(&totalAcked, 0)
	atomic.StoreInt64(&totalPushed, 0)
	atomic.StoreInt64(&totalReceipts, 0)
	atomic.StoreInt64(&sendFailures, 0)
	collector.reset()
	starts.Range(func(key, _ any) bool { starts.Delete(key); return true })

	fmt.Println("SDK load test running...")
	testStart := time.Now()
	testCtx, testCancel := context.WithTimeout(eventCtx, *duration)
	var testWg sync.WaitGroup
	for i, user := range ring {
		if user == nil {
			continue
		}
		sched := newSendScheduler(testStart, *duration, interval, user.globalIndex, totalUsers, *smooth)
		user.scheduler = sched
		testWg.Add(1)
		go func(idx int, item *sdkUser, s *sendScheduler) {
			defer testWg.Done()
			item.sendLoop(testCtx, s, idx, ring, groupTopic, false, collector, starts, &totalSent, &totalAcked, &sendFailures, &sendWG)
		}(i, user, sched)
	}
	testWg.Wait()
	sendWG.Wait()
	testCancel()

	measured := takeCounters(&totalSent, &totalAcked, &totalPushed, &totalReceipts, &sendFailures)
	if *cooldown > 0 {
		fmt.Printf("Cooling down for %s (clients stay connected so in-flight ACKs/pushes/receipts can arrive)...\n", *cooldown)
		time.Sleep(*cooldown)
	}

	time.Sleep(5 * time.Second)

	for _, user := range ring {
		if user == nil {
			continue
		}
		user.cancel()
		_ = user.client.Close()
	}
	eventCancel()

	ack, push, receipt := collector.snapshot()
	final := takeCounters(&totalSent, &totalAcked, &totalPushed, &totalReceipts, &sendFailures)
	var schedulers []*sendScheduler
	for _, user := range ring {
		if user != nil {
			schedulers = append(schedulers, user.scheduler)
		}
	}
	report := newSummary(active, totalUsers, assigned, atomic.LoadInt64(&reconnects),
		authFailures, atomic.LoadInt64(&connectFailures), final, ack, push, receipt,
		collectSchedulerStats(schedulers))
	if *cooldown > 0 {
		report.CooldownSec = (*cooldown).Seconds()
		report.CooldownDrain = &cooldownReport{
			DurationSec: (*cooldown).Seconds(),
			Measured:    measured,
			After:       final,
		}
	}
	printReport(report)
	printCooldownDrain(report)
	if *outFile != "" {
		data, _ := json.MarshalIndent(report, "", "  ")
		_ = os.WriteFile(*outFile, data, 0644)
		fmt.Printf("Report written to %s\n", *outFile)
	}
}

func (u *sdkUser) eventLoop(ctx context.Context, collector *latencyCollector, starts *sync.Map, totalPushed, totalReceipts *int64) {
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-u.events:
			if !ok {
				return
			}
			switch event.Type {
			case sdk.RealtimeMessage:
				if event.Message == nil {
					continue
				}
				if start, ok := starts.Load(event.Message.ClientMessageID); ok {
					atomic.AddInt64(totalPushed, 1)
					collector.addPush(time.Since(start.(time.Time)).Seconds())
				}
			case sdk.RealtimeSendReceipt:
				if event.SendReceipt == nil {
					continue
				}
				atomic.AddInt64(totalReceipts, 1)
				if start, ok := starts.Load(event.SendReceipt.ClientMessageID); ok {
					collector.addReceipt(time.Since(start.(time.Time)).Seconds())
					starts.Delete(event.SendReceipt.ClientMessageID)
				}
			}
		}
	}
}

func (u *sdkUser) sendLoop(ctx context.Context, sched *sendScheduler, idx int, ring []*sdkUser, groupTopic string, warmup bool, collector *latencyCollector, starts *sync.Map, totalSent, totalAcked, sendFailures *int64, sendWG *sync.WaitGroup) {
	defer sched.Close()
	content := make([]byte, *msgSize)
	for i := range content {
		content[i] = byte('a' + i%26)
	}
	for {
		if !sched.Wait(ctx) {
			return
		}
		if ctx.Err() != nil {
			return
		}
		receiver := pickSDKReceiver(idx, ring, u.id)
		if groupTopic == "" && receiver == nil {
			continue
		}
		clientID := fmt.Sprintf("sdkl-%d-%d-%d", u.globalIndex, time.Now().UnixNano(), u.id)
		topic := groupTopic
		if topic == "" {
			topic = fmt.Sprintf("p2p_%d_%d", min64(u.id, receiver.id), max64(u.id, receiver.id))
		}
		start := time.Now()
		if !warmup {
			starts.Store(clientID, start)
		}
		if !warmup && *sdkPipeline {
			select {
			case u.sendSem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			sendWG.Add(1)
			go func() {
				defer sendWG.Done()
				defer func() { <-u.sendSem }()
				sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				defer cancel()
				_, err := u.client.Messages.Send(sendCtx, sdk.SendRequest{
					Topic: topic, Type: sdk.MessageTypeText, Content: content, ClientMessageID: clientID,
				})
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						starts.Delete(clientID)
						return
					}
					if firstSDKError.CompareAndSwap(false, true) {
						fmt.Printf("sdk send error: %v\n", err)
					}
					atomic.AddInt64(sendFailures, 1)
					starts.Delete(clientID)
					return
				}
				// total_sent means a completed send, matching closed-loop SDK
				// mode. Enqueueing must not inflate delivered/offered counts.
				atomic.AddInt64(totalSent, 1)
				atomic.AddInt64(totalAcked, 1)
				collector.addAck(time.Since(start).Seconds())
			}()
			continue
		}
		_, err := u.client.Messages.Send(ctx, sdk.SendRequest{
			Topic: topic, Type: sdk.MessageTypeText, Content: content, ClientMessageID: clientID,
		})
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				starts.Delete(clientID)
				return
			}
			if firstSDKError.CompareAndSwap(false, true) {
				fmt.Printf("sdk send error: %v\n", err)
			}
			atomic.AddInt64(sendFailures, 1)
			starts.Delete(clientID)
			continue
		}
		if !warmup {
			atomic.AddInt64(totalSent, 1)
			atomic.AddInt64(totalAcked, 1)
			collector.addAck(time.Since(start).Seconds())
		}
	}
}

func pickSDKReceiver(idx int, ring []*sdkUser, self int64) *sdkUser {
	target := (idx + 1) % len(ring)
	for attempts := 0; attempts < len(ring); attempts++ {
		user := ring[target]
		if user != nil && user.id != self {
			return user
		}
		target = (target + 1) % len(ring)
	}
	return nil
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func firstActiveSDKUser(ring []*sdkUser) int {
	for i, user := range ring {
		if user != nil {
			return i
		}
	}
	return 0
}

func reconnectStorm(ctx context.Context, ring []*sdkUser, reconnects, failures *int64) {
	ticker := time.NewTicker(*reconnectEvery)
	defer ticker.Stop()
	cursor := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		attempted := 0
		for i := 0; i < len(ring) && attempted < *reconnectUsers; i++ {
			user := ring[(cursor+i)%len(ring)]
			if user == nil {
				continue
			}
			attempted++
			_ = user.client.Realtime.Disconnect()
			if err := user.client.Connect(ctx); err != nil {
				atomic.AddInt64(failures, 1)
				continue
			}
			atomic.AddInt64(reconnects, 1)
		}
		cursor = (cursor + *reconnectUsers) % len(ring)
	}
}
