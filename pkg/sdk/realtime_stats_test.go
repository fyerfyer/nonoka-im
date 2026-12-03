package sdk

import (
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	rt "github.com/fyerfyer/nonoka-im/pkg/sdk/internal/realtime"
)

func TestRealtimeSubscribeWithBufferAndDropStats(t *testing.T) {
	client := &RealtimeClient{
		cfg:      Config{Realtime: RealtimeConfig{DisableAutoAck: true}},
		subs:     map[uint64]chan RealtimeEvent{},
		receipts: map[sendReceiptKey]chan *SendReceipt{},
	}
	var dropHook atomic.Int32
	client.SetHooks(RealtimeHooks{OnDrop: func(RealtimeDropInfo) {
		dropHook.Add(1)
	}})

	events, cancel := client.SubscribeWithBuffer(2)
	defer cancel()
	if got := cap(events); got != 2 {
		t.Fatalf("buffer = %d, want 2", got)
	}

	client.emit(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2", TopicSeq: 1}})
	client.emit(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2", TopicSeq: 2}})
	client.emit(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2", TopicSeq: 3}})
	client.emit(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2", TopicSeq: 4}})

	stats := client.Stats()
	if stats.DroppedSubscriptions != 2 {
		t.Fatalf("dropped subscriptions = %d, want 2", stats.DroppedSubscriptions)
	}
	if stats.DroppedEvents != 0 {
		t.Fatalf("dropped events = %d, want 0 (no dispatcher here)", stats.DroppedEvents)
	}
	if got := dropHook.Load(); got != 2 {
		t.Fatalf("drop hook calls = %d, want 2", got)
	}
	drained := drainRealtimeEvents(events)
	if len(drained) != 2 || drained[0].Message.TopicSeq != 1 || drained[1].Message.TopicSeq != 2 {
		t.Fatalf("buffered events = %+v, want seq 1 and 2", drained)
	}

	client.ResetStats()
	stats = client.Stats()
	if stats.DroppedSubscriptions != 0 || stats.ReceivedMessages != 0 || stats.Gaps != 0 {
		t.Fatalf("stats were not reset: %+v", stats)
	}
}

func TestRealtimeSubscribeUsesDefaultBuffer(t *testing.T) {
	client := &RealtimeClient{subs: map[uint64]chan RealtimeEvent{}}
	events, cancel := client.Subscribe()
	defer cancel()
	if got := cap(events); got != DefaultSubscriberBuffer {
		t.Fatalf("default buffer = %d, want %d", got, DefaultSubscriberBuffer)
	}
}

func TestClientDispatcherDropsAreCountedAndHooked(t *testing.T) {
	var hookCalls atomic.Int32
	client, err := New(Config{
		BaseURL: "http://127.0.0.1:1",
		Realtime: RealtimeConfig{
			InlineDispatch:    false,
			DispatcherWorkers: 1,
			DispatcherQueue:   1,
			Hooks: RealtimeHooks{OnDrop: func(info RealtimeDropInfo) {
				if info.Source == RealtimeDropDispatcher {
					hookCalls.Add(1)
				}
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	conv := client.Conversations.Get("p2p_1_2")
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	conv.SetOnMessage(func(*Message) {
		started <- struct{}{}
		<-release
	})
	waitUntil(t, time.Second, func() bool {
		client.Realtime.mu.Lock()
		defer client.Realtime.mu.Unlock()
		return len(client.Realtime.subs) == 1
	})

	client.Realtime.emit(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2", TopicSeq: 1}})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("callback did not start")
	}
	for seq := uint64(2); seq <= 4; seq++ {
		client.Realtime.emit(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2", TopicSeq: seq}})
	}
	waitUntil(t, time.Second, func() bool {
		return client.Realtime.Stats().DroppedEvents == 2
	})
	if got := hookCalls.Load(); got != 2 {
		t.Fatalf("dispatcher drop hook calls = %d, want 2", got)
	}
}

func TestRealtimeStatsAndHooks(t *testing.T) {
	client := newGapTestRealtime()
	events, cancel := client.Subscribe()
	defer cancel()

	var reconnects, gaps atomic.Int32
	var lastGap RealtimeEvent
	client.SetHooks(RealtimeHooks{
		OnReconnect: func() { reconnects.Add(1) },
		OnGap: func(event RealtimeEvent) {
			gaps.Add(1)
			lastGap = event
		},
	})

	client.handlePacket(pushPacket("p2p_1_2", 1))
	client.handlePacket(pushPacket("p2p_1_2", 2))
	client.handlePacket(pushPacket("p2p_1_2", 5))
	client.handlePacket(pushPacket("p2p_1_2", 6))

	client.handlePacket(&v1.Packet{
		Cmd: v1.Command_CMD_SEND_RECEIPT,
		Payload: &v1.Packet_SendReceipt{SendReceipt: &v1.SendReceipt{
			ClientMsgId: "client-1", MsgId: 42, Topic: "p2p_1_2", TopicSeq: 6,
		}},
	})

	rtEvents := make(chan rt.Event, 1)
	done := make(chan struct{})
	go func() {
		client.pump(rtEvents)
		close(done)
	}()
	rtEvents <- rt.Event{Type: rt.EventReconnecting}
	close(rtEvents)
	<-done

	stats := client.Stats()
	if stats.ReceivedMessages != 4 {
		t.Fatalf("received messages = %d, want 4", stats.ReceivedMessages)
	}
	if stats.Gaps != 1 {
		t.Fatalf("gaps = %d, want 1", stats.Gaps)
	}
	if stats.SendReceipts != 1 {
		t.Fatalf("send receipts = %d, want 1", stats.SendReceipts)
	}
	if stats.Reconnects != 1 {
		t.Fatalf("reconnects = %d, want 1", stats.Reconnects)
	}
	if stats.State != "disconnected" {
		t.Fatalf("state = %q, want disconnected without a connection", stats.State)
	}
	if reconnects.Load() != 1 || gaps.Load() != 1 {
		t.Fatalf("hooks reconnects=%d gaps=%d, want 1/1", reconnects.Load(), gaps.Load())
	}
	if lastGap.Type != RealtimeGap || lastGap.Topic != "p2p_1_2" || lastGap.ExpectedSeq != 3 || lastGap.GotSeq != 5 {
		t.Fatalf("OnGap event = %+v, want p2p_1_2 gap 3->5", lastGap)
	}

	gapEvents := gapsFrom(drainRealtimeEvents(events))
	if len(gapEvents) != 1 {
		t.Fatalf("emitted gap events = %d, want 1", len(gapEvents))
	}
}
