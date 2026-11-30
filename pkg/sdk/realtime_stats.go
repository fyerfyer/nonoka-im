package sdk

import "sync/atomic"

// RealtimeStats is a snapshot of realtime delivery counters. Counters are
// cumulative until ResetStats is called; State is sampled at snapshot time.
type RealtimeStats struct {
	// Reconnects counts reconnect attempts scheduled after a disconnect.
	Reconnects uint64
	// Gaps counts RealtimeGap events detected per topic.
	Gaps uint64
	// DroppedEvents counts events discarded because the keyed callback
	// dispatcher queue was full.
	DroppedEvents uint64
	// DroppedSubscriptions counts events that could not be delivered to a
	// subscriber channel because its buffer was full.
	DroppedSubscriptions uint64
	// ReceivedMessages counts CMD_NOTIFY_BATCH messages received.
	ReceivedMessages uint64
	// SendReceipts counts CMD_SEND_RECEIPT packets received.
	SendReceipts uint64
	// State is the connection state at snapshot time (authed, connected,
	// disconnected or closed).
	State string
}

// RealtimeDropSource identifies which realtime stage dropped an event.
type RealtimeDropSource string

const (
	RealtimeDropDispatcher   RealtimeDropSource = "dispatcher"
	RealtimeDropSubscription RealtimeDropSource = "subscription"
)

// RealtimeDropInfo describes one dropped realtime event. Topic is empty for
// lifecycle events that do not belong to a topic.
type RealtimeDropInfo struct {
	Source    RealtimeDropSource
	Topic     string
	EventType RealtimeEventType
}

// RealtimeHooks are optional observability callbacks. They run on SDK
// event/dispatch goroutines, so they must return quickly and must not block or
// call back into the same event path synchronously.
type RealtimeHooks struct {
	// OnReconnect runs when a reconnect attempt is scheduled.
	OnReconnect func()
	// OnGap runs after a gap event is emitted.
	OnGap func(RealtimeEvent)
	// OnDrop runs for every event dropped by a full dispatcher queue or a
	// full subscriber buffer.
	OnDrop func(RealtimeDropInfo)
}

type realtimeCounters struct {
	reconnects           atomic.Uint64
	gaps                 atomic.Uint64
	droppedEvents        atomic.Uint64
	droppedSubscriptions atomic.Uint64
	receivedMessages     atomic.Uint64
	sendReceipts         atomic.Uint64
}

// SetHooks replaces the realtime observability hooks. Pass an empty
// RealtimeHooks to remove them. It is safe to call while the client runs.
func (c *RealtimeClient) SetHooks(hooks RealtimeHooks) {
	if c == nil {
		return
	}
	c.hooksMu.Lock()
	c.hooks = hooks
	c.hooksMu.Unlock()
}

// Stats returns a consistent-enough snapshot of realtime delivery counters.
// State is read from the live connection.
func (c *RealtimeClient) Stats() RealtimeStats {
	if c == nil {
		return RealtimeStats{State: "uninitialized"}
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	state := "disconnected"
	if c.conn != nil {
		state = c.conn.State()
	} else if closed {
		state = "closed"
	}
	return RealtimeStats{
		Reconnects:           c.stats.reconnects.Load(),
		Gaps:                 c.stats.gaps.Load(),
		DroppedEvents:        c.stats.droppedEvents.Load(),
		DroppedSubscriptions: c.stats.droppedSubscriptions.Load(),
		ReceivedMessages:     c.stats.receivedMessages.Load(),
		SendReceipts:         c.stats.sendReceipts.Load(),
		State:                state,
	}
}

// ResetStats zeroes all cumulative counters. The current connection state is
// not affected.
func (c *RealtimeClient) ResetStats() {
	if c == nil {
		return
	}
	c.stats.reconnects.Store(0)
	c.stats.gaps.Store(0)
	c.stats.droppedEvents.Store(0)
	c.stats.droppedSubscriptions.Store(0)
	c.stats.receivedMessages.Store(0)
	c.stats.sendReceipts.Store(0)
}

func (c *RealtimeClient) callOnReconnect() {
	c.hooksMu.RLock()
	hook := c.hooks.OnReconnect
	c.hooksMu.RUnlock()
	if hook != nil {
		hook()
	}
}

func (c *RealtimeClient) callOnGap(event RealtimeEvent) {
	c.hooksMu.RLock()
	hook := c.hooks.OnGap
	c.hooksMu.RUnlock()
	if hook != nil {
		hook(event)
	}
}

func (c *RealtimeClient) callOnDrop(info RealtimeDropInfo) {
	c.hooksMu.RLock()
	hook := c.hooks.OnDrop
	c.hooksMu.RUnlock()
	if hook != nil {
		hook(info)
	}
}

// noteDispatcherDrop records an event discarded by the async callback
// dispatcher.
func (c *RealtimeClient) noteDispatcherDrop(event RealtimeEvent) {
	c.stats.droppedEvents.Add(1)
	c.callOnDrop(RealtimeDropInfo{
		Source: RealtimeDropDispatcher, Topic: eventTopic(event), EventType: event.Type,
	})
}

// noteSubscriptionDrop records an event that missed one subscriber buffer.
func (c *RealtimeClient) noteSubscriptionDrop(event RealtimeEvent) {
	c.stats.droppedSubscriptions.Add(1)
	c.callOnDrop(RealtimeDropInfo{
		Source: RealtimeDropSubscription, Topic: eventTopic(event), EventType: event.Type,
	})
}

func eventTopic(event RealtimeEvent) string {
	if event.Topic != "" {
		return event.Topic
	}
	switch {
	case event.Message != nil:
		return event.Message.Topic
	case event.SendReceipt != nil:
		return event.SendReceipt.Topic
	case event.DeliveryReceipt != nil:
		return event.DeliveryReceipt.Topic
	case event.ReadReceipt != nil:
		return event.ReadReceipt.Topic
	case event.Recall != nil:
		return event.Recall.Topic
	case event.RunEvent != nil:
		return event.RunEvent.Topic
	default:
		return ""
	}
}
