package sdk

import (
	"fmt"
	"sync/atomic"
	"testing"
)

func TestConversationClientCacheEvictsLeastRecentlyUsed(t *testing.T) {
	resource := &ConversationsResource{
		clients:    map[string]*ConversationClient{},
		maxClients: 2,
	}
	a := resource.Get("p2p_1_2")
	var aCalls atomic.Int32
	a.SetOnMessage(func(*Message) { aCalls.Add(1) })

	b := resource.Get("p2p_1_3")
	var bCalls atomic.Int32
	b.SetOnMessage(func(*Message) { bCalls.Add(1) })

	// Touching a through dispatch must protect it from the next eviction.
	resource.dispatch(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_2"}})
	if got := aCalls.Load(); got != 1 {
		t.Fatalf("a callback calls = %d, want 1", got)
	}

	c := resource.Get("p2p_1_4")
	if c == nil {
		t.Fatal("Get returned nil")
	}
	resource.mu.Lock()
	size := len(resource.clients)
	_, bPresent := resource.clients["p2p_1_3"]
	resource.mu.Unlock()
	if size != 2 {
		t.Fatalf("cache size = %d, want 2", size)
	}
	if bPresent {
		t.Fatal("least recently used conversation was not evicted")
	}
	if got := resource.Get("p2p_1_2"); got != a {
		t.Fatal("recently used conversation pointer was replaced")
	}

	// The evicted client keeps existing for callers that still hold it, but it
	// is no longer wired to dispatcher events.
	resource.dispatch(RealtimeEvent{Type: RealtimeMessage, Message: &Message{Topic: "p2p_1_3"}})
	if got := bCalls.Load(); got != 0 {
		t.Fatalf("evicted callback calls = %d, want 0", got)
	}
	fresh := resource.Get("p2p_1_3")
	if fresh == b {
		t.Fatal("Get after eviction returned the stale client")
	}
	fresh.mu.RLock()
	handler := fresh.onMessage
	fresh.mu.RUnlock()
	if handler != nil {
		t.Fatal("fresh client after eviction kept the old callback")
	}
}

func TestConversationClientCacheStaysBounded(t *testing.T) {
	resource := &ConversationsResource{
		clients:    map[string]*ConversationClient{},
		maxClients: 4,
	}
	for i := 0; i < 50; i++ {
		resource.Get(fmt.Sprintf("grp_1_%d", i))
	}
	resource.mu.Lock()
	size := len(resource.clients)
	ordered := resource.clientOrder.Len()
	resource.mu.Unlock()
	if size != 4 {
		t.Fatalf("cache size = %d, want 4", size)
	}
	if ordered != 4 {
		t.Fatalf("LRU order size = %d, want 4", ordered)
	}
}

func TestRealtimeTopicSeqCacheEvictionReseedsTracker(t *testing.T) {
	client := newGapTestRealtime()
	client.maxTopicSeq = 2
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(pushPacket("p2p_1_2", 10))
	client.handlePacket(pushPacket("p2p_1_3", 20))
	client.handlePacket(pushPacket("p2p_1_4", 30)) // evicts p2p_1_2

	client.seqMu.Lock()
	size := len(client.lastTopicSeq)
	_, tracked := client.lastTopicSeq["p2p_1_2"]
	client.seqMu.Unlock()
	if size != 2 {
		t.Fatalf("topic seq cache size = %d, want 2", size)
	}
	if tracked {
		t.Fatal("least recently pushed topic was not evicted")
	}

	// The evicted topic re-seeds on its next push; the SDK cannot distinguish
	// that from a fresh subscription, so it must not report a false gap.
	client.handlePacket(pushPacket("p2p_1_2", 12))
	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
		t.Fatalf("gap after re-seeding an evicted topic = %+v, want none", gaps)
	}

	// Once re-seeded, normal gap detection applies again.
	client.handlePacket(pushPacket("p2p_1_2", 14))
	gaps := gapsFrom(drainRealtimeEvents(events))
	if len(gaps) != 1 || gaps[0].ExpectedSeq != 13 || gaps[0].GotSeq != 14 {
		t.Fatalf("gaps = %+v, want one gap expected 13 got 14", gaps)
	}

	client.seqMu.Lock()
	size = len(client.lastTopicSeq)
	client.seqMu.Unlock()
	if size > 2 {
		t.Fatalf("topic seq cache grew to %d, want at most 2", size)
	}
}

func TestRealtimeTopicSeqCacheKeepsRecentlyPushedTopic(t *testing.T) {
	client := newGapTestRealtime()
	client.maxTopicSeq = 2
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(pushPacket("p2p_1_2", 10))
	client.handlePacket(pushPacket("p2p_1_3", 20))
	client.handlePacket(pushPacket("p2p_1_2", 11)) // refresh p2p_1_2
	client.handlePacket(pushPacket("p2p_1_4", 30)) // evicts p2p_1_3

	client.seqMu.Lock()
	_, aTracked := client.lastTopicSeq["p2p_1_2"]
	_, bTracked := client.lastTopicSeq["p2p_1_3"]
	client.seqMu.Unlock()
	if !aTracked || bTracked {
		t.Fatalf("tracked a=%v b=%v, want a retained and b evicted", aTracked, bTracked)
	}

	client.handlePacket(pushPacket("p2p_1_2", 12))
	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
		t.Fatalf("gap for retained topic = %+v, want none", gaps)
	}
}
