package sdk

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitUntil(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition did not become true before timeout")
}

func TestEventDispatcherKeepsTopicOrder(t *testing.T) {
	var mu sync.Mutex
	var got []uint64
	dispatcher := newEventDispatcher(4, 256, func(event RealtimeEvent) {
		mu.Lock()
		got = append(got, event.Message.TopicSeq)
		mu.Unlock()
	}, nil)
	defer dispatcher.close()

	const total = 200
	for seq := uint64(1); seq <= total; seq++ {
		if !dispatcher.enqueue(RealtimeEvent{Type: RealtimeMessage, Message: &Message{
			Topic: "p2p_1_2", TopicSeq: seq,
		}}) {
			t.Fatalf("enqueue %d was dropped", seq)
		}
	}
	waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == total
	})
	mu.Lock()
	defer mu.Unlock()
	for i, seq := range got {
		if seq != uint64(i+1) {
			t.Fatalf("out of order at %d: got %d want %d", i, seq, i+1)
		}
	}
}

func TestEventDispatcherRunsDifferentTopicsConcurrently(t *testing.T) {
	topicA := topicForWorker(t, 0, 2)
	topicB := topicForWorker(t, 1, 2)

	started := make(chan string, 2)
	release := make(chan struct{})
	dispatcher := newEventDispatcher(2, 8, func(event RealtimeEvent) {
		started <- event.Message.Topic
		<-release
	}, nil)
	defer dispatcher.close()

	if !dispatcher.enqueue(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: topicA}}) {
		t.Fatal("topic A was dropped")
	}
	if !dispatcher.enqueue(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: topicB}}) {
		t.Fatal("topic B was dropped")
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("first topic did not start")
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("second topic did not run concurrently; cross-topic work is serialized")
	}
	close(release)
}

func topicForWorker(t *testing.T, worker, workers int) string {
	t.Helper()
	for i := 0; i < 10000; i++ {
		topic := "p2p_1_" + string(rune('a'+i%26)) + string(rune('a'+(i/26)%26)) + string(rune('a'+(i/676)%26))
		if dispatcherWorker(topic, workers) == worker {
			return topic
		}
	}
	t.Fatalf("no topic found for worker %d/%d", worker, workers)
	return ""
}

func TestEventDispatcherDropsWhenQueueIsFull(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var dropped atomic.Int32
	dispatcher := newEventDispatcher(1, 1, func(RealtimeEvent) {
		started <- struct{}{}
		<-release
	}, func(RealtimeEvent) {
		dropped.Add(1)
	})
	defer func() {
		close(release)
		dispatcher.close()
		dispatcher.done.Wait()
	}()

	message := func(seq uint64) RealtimeEvent {
		return RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2", TopicSeq: seq}}
	}
	if !dispatcher.enqueue(message(1)) {
		t.Fatal("first event was dropped")
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	if !dispatcher.enqueue(message(2)) {
		t.Fatal("second event should fit in the one-slot queue")
	}
	if dispatcher.enqueue(message(3)) {
		t.Fatal("third event should have been dropped")
	}
	if got := dispatcher.drops.Load(); got != 1 {
		t.Fatalf("dispatcher drops = %d, want 1", got)
	}
	if got := dropped.Load(); got != 1 {
		t.Fatalf("drop hook calls = %d, want 1", got)
	}
}

func TestDispatchLoopEnqueuesInsteadOfBlockingOnCallback(t *testing.T) {
	realtime := &RealtimeClient{
		cfg:      Config{Realtime: RealtimeConfig{DisableAutoAck: true}},
		subs:     map[uint64]chan RealtimeEvent{},
		receipts: map[sendReceiptKey]chan *SendReceipt{},
	}
	conversations := &ConversationsResource{clients: map[string]*ConversationClient{}}
	conv := conversations.Get("p2p_1_2")
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	conv.SetOnMessage(func(*Message) {
		started <- struct{}{}
		<-release
	})

	client := &Client{Realtime: realtime, Conversations: conversations}
	client.dispatcher = newEventDispatcher(1, 8, client.dispatchConversationEvent, realtime.noteDispatcherDrop)
	loopDone := make(chan struct{})
	go func() {
		client.dispatchLoop()
		close(loopDone)
	}()
	defer func() {
		close(release)
		realtime.closeEvents()
		<-loopDone
	}()
	waitUntil(t, time.Second, func() bool {
		realtime.mu.Lock()
		defer realtime.mu.Unlock()
		return len(realtime.subs) == 1
	})

	realtime.emit(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2", TopicSeq: 1}})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("callback did not run")
	}

	// The callback is blocked, but the dispatch loop must keep consuming. A
	// second event should reach the worker queue instead of stalling the loop.
	realtime.emit(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2", TopicSeq: 2}})
	waitUntil(t, time.Second, func() bool {
		worker := dispatcherWorker("p2p_1_2", len(client.dispatcher.queues))
		return len(client.dispatcher.queues[worker]) == 1
	})
}
