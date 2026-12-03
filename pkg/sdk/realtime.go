package sdk

import (
	"container/list"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	rt "github.com/fyerfyer/nonoka-im/pkg/sdk/internal/realtime"
)

type sendReceiptKey struct {
	topic           string
	clientMessageID string
}

type RealtimeClient struct {
	cfg  Config
	conn *rt.Client
	stop func()
	// pumpDone is closed when the event pump exits. It is nil for manually
	// constructed test clients that drive pump directly.
	pumpDone  chan struct{}
	closeOnce sync.Once
	closeErr  error

	mu      sync.Mutex
	subs    map[uint64]chan RealtimeEvent
	nextSub uint64
	// receipts resolves one send in O(1) without creating a full event
	// subscription per message.
	receipts map[sendReceiptKey]chan *SendReceipt
	closed   bool

	// seqMu guards lastTopicSeq, the highest push seq observed per topic. The
	// map is a bounded LRU: seqOrder/seqOrderEntries evict the least recently
	// pushed topic once maxTopicSeq is reached. It is intentionally not reset
	// on reconnect: a push missed while offline must surface as a gap on the
	// first push after the socket comes back.
	seqMu           sync.Mutex
	lastTopicSeq    map[string]uint64
	seqOrder        *list.List
	seqOrderEntries map[string]*list.Element
	maxTopicSeq     int

	stats realtimeCounters

	hooksMu sync.RWMutex
	hooks   RealtimeHooks
}

// newRealtimeClient constructs the public event layer over the internal
// connection state machine.
func newRealtimeClient(cfg Config, httpTransport *apiTransport) *RealtimeClient {
	conn := rt.New(rt.Config{
		GatewayURLs:          cfg.Realtime.GatewayURLs,
		Origin:               cfg.Realtime.Origin,
		DeviceID:             cfg.Realtime.DeviceID,
		HeartbeatInterval:    cfg.Realtime.HeartbeatInterval,
		HeartbeatTimeout:     cfg.Realtime.HeartbeatTimeout,
		ReconnectInterval:    cfg.Realtime.ReconnectInterval,
		MaxReconnectDelay:    cfg.Realtime.MaxReconnectDelay,
		MaxReconnectAttempts: cfg.Realtime.MaxReconnectAttempts,
		DialTimeout:          cfg.Realtime.DialTimeout,
		DisableAutoReconnect: cfg.Realtime.DisableAutoReconnect,
	}, cfg.TokenSource, &dispatchAdapter{http: httpTransport})
	client := &RealtimeClient{
		cfg: cfg, conn: conn,
		pumpDone:     make(chan struct{}),
		subs:         map[uint64]chan RealtimeEvent{},
		receipts:     map[sendReceiptKey]chan *SendReceipt{},
		lastTopicSeq: map[string]uint64{},
		maxTopicSeq:  DefaultTopicSeqCacheSize,
		hooks:        cfg.Realtime.Hooks,
	}
	events, stop := conn.Subscribe()
	client.stop = stop
	go client.pump(events)
	return client
}

type dispatchAdapter struct {
	http *apiTransport
}

func (d *dispatchAdapter) GatewayURLs(ctx context.Context, token string) ([]string, error) {
	userID := userIDFromToken(token)
	if userID <= 0 || d.http == nil {
		return nil, fmt.Errorf("gateway URLs are required")
	}
	query := url.Values{}
	query.Set("userId", strconv.FormatInt(userID, 10))
	var reply v1.GetGatewayReply
	if err := d.http.doProto(ctx, http.MethodGet, "/v1/dispatch/gateway", query, nil, &reply); err != nil {
		return nil, err
	}
	selected := reply.GetGatewayUrl()
	urls := reply.GetGatewayUrls()
	if selected == "" && len(urls) == 0 {
		return nil, fmt.Errorf("gateway URLs are required")
	}
	// Keep the selected gateway first but retain the advertised fallback
	// list; a single-node reply must not disable failover.
	out := make([]string, 0, len(urls)+1)
	if selected != "" {
		out = append(out, selected)
	}
	for _, url := range urls {
		if url == "" || url == selected {
			continue
		}
		out = append(out, url)
	}
	return out, nil
}

func (c *RealtimeClient) pump(events <-chan rt.Event) {
	if c.pumpDone != nil {
		defer close(c.pumpDone)
	}
	for event := range events {
		switch event.Type {
		case rt.EventConnected:
			c.emit(RealtimeEvent{Type: RealtimeConnected})
		case rt.EventAuthed:
			c.emit(RealtimeEvent{Type: RealtimeAuthed})
		case rt.EventDisconnected:
			c.failSendReceipts()
			// Keep lastTopicSeq: messages missed while offline become a gap on
			// the first push after reconnect.
			c.emit(RealtimeEvent{Type: RealtimeDisconnected, Err: event.Err})
		case rt.EventReconnecting:
			c.stats.reconnects.Add(1)
			c.emit(RealtimeEvent{Type: RealtimeReconnecting})
			c.callOnReconnect()
		case rt.EventPacket:
			c.handlePacket(event.Packet)
		case rt.EventError:
			c.emit(RealtimeEvent{Type: RealtimeError, Err: event.Err})
		}
	}
}

// Events returns one ordered realtime event subscription. Multiple callers
// receive independent copies; each channel is closed after Close.
func (c *RealtimeClient) Events() <-chan RealtimeEvent {
	events, _ := c.Subscribe()
	return events
}

// Subscribe returns an independent event channel with DefaultSubscriberBuffer
// capacity and a cancel function.
func (c *RealtimeClient) Subscribe() (<-chan RealtimeEvent, func()) {
	return c.SubscribeWithBuffer(DefaultSubscriberBuffer)
}

// SubscribeWithBuffer returns an independent event channel with the requested
// capacity and a cancel function. A size <= 0 uses DefaultSubscriberBuffer.
// Emission never blocks: when a subscriber buffer is full the event is dropped
// for that subscriber and counted in RealtimeStats.DroppedSubscriptions.
func (c *RealtimeClient) SubscribeWithBuffer(size int) (<-chan RealtimeEvent, func()) {
	if size <= 0 {
		size = DefaultSubscriberBuffer
	}
	c.mu.Lock()
	if c.closed {
		ch := make(chan RealtimeEvent)
		close(ch)
		c.mu.Unlock()
		return ch, func() {}
	}
	c.nextSub++
	id := c.nextSub
	ch := make(chan RealtimeEvent, size)
	c.subs[id] = ch
	c.mu.Unlock()
	cancel := func() {
		c.mu.Lock()
		if existing, ok := c.subs[id]; ok {
			delete(c.subs, id)
			close(existing)
		}
		c.mu.Unlock()
	}
	return ch, cancel
}

// waitSendReceipt registers a one-shot waiter for a send receipt. It must be
// registered before publishing so a fast server cannot race the waiter. The
// waiter is keyed by (topic, client message id): the same idempotency key may
// be used on two different topics, and receipts must resolve to the right one.
func (c *RealtimeClient) waitSendReceipt(topic, clientMsgID string) (<-chan *SendReceipt, func(), error) {
	key := sendReceiptKey{topic: topic, clientMessageID: clientMsgID}
	c.mu.Lock()
	if c.closed {
		ch := make(chan *SendReceipt)
		close(ch)
		c.mu.Unlock()
		return ch, func() {}, ErrConnectionClosed
	}
	if _, exists := c.receipts[key]; exists {
		c.mu.Unlock()
		return nil, func() {}, fmt.Errorf("send with client message id %q on topic %q is already in flight", clientMsgID, topic)
	}
	ch := make(chan *SendReceipt, 1)
	c.receipts[key] = ch
	c.mu.Unlock()
	cancel := func() {
		c.mu.Lock()
		if existing, ok := c.receipts[key]; ok && existing == ch {
			delete(c.receipts, key)
			close(existing)
		}
		c.mu.Unlock()
	}
	return ch, cancel, nil
}

func (c *RealtimeClient) resolveSendReceipt(receipt *SendReceipt) {
	if receipt == nil {
		return
	}
	key := sendReceiptKey{topic: receipt.Topic, clientMessageID: receipt.ClientMessageID}
	c.mu.Lock()
	ch, ok := c.receipts[key]
	if ok {
		delete(c.receipts, key)
		ch <- receipt
		close(ch)
	}
	c.mu.Unlock()
}

func (c *RealtimeClient) failSendReceipts() {
	c.mu.Lock()
	for id, ch := range c.receipts {
		delete(c.receipts, id)
		close(ch)
	}
	c.mu.Unlock()
}

// IsConnected reports whether the WebSocket is currently open and authed.
func (c *RealtimeClient) IsConnected() bool { return c.conn.IsConnected() }

// State returns a human-readable connection state.
func (c *RealtimeClient) State() string { return c.conn.State() }

// Connect opens and authenticates the WebSocket. It is safe to call again
// after a disconnect, including when automatic reconnects are disabled.
func (c *RealtimeClient) Connect(ctx context.Context) error {
	return c.conn.Connect(ctx)
}

// sendAckBatch acknowledges a whole CMD_NOTIFY_BATCH with one frame.
func (c *RealtimeClient) sendAckBatch(acks []*v1.AckRequest) {
	if len(acks) == 0 {
		return
	}
	_ = c.conn.Send(&v1.Packet{
		Cmd: v1.Command_CMD_ACK_BATCH, Seq: c.conn.NextSeq(),
		Payload: &v1.Packet_AckBatchReq{AckBatchReq: &v1.AckBatchRequest{Acks: acks}},
	})
}

// SendReadReceipt marks a conversation read through the live connection.
func (c *RealtimeClient) SendReadReceipt(topic string, upToSeq uint64) error {
	return c.conn.Send(&v1.Packet{
		Cmd: v1.Command_CMD_READ_RECEIPT, Seq: c.conn.NextSeq(),
		Payload: &v1.Packet_ReadReceipt{ReadReceipt: &v1.ReadReceipt{Topic: topic, UpToSeq: upToSeq}},
	})
}

// Recall requests a message recall.
func (c *RealtimeClient) Recall(topic string, topicSeq uint64, messageID int64) error {
	return c.conn.Send(&v1.Packet{
		Cmd: v1.Command_CMD_RECALL, Seq: c.conn.NextSeq(),
		Payload: &v1.Packet_RecallReq{RecallReq: &v1.RecallRequest{Topic: topic, TopicSeq: topicSeq, MsgId: messageID}},
	})
}

func (c *RealtimeClient) request(ctx context.Context, packet *v1.Packet, timeout time.Duration) (*v1.Packet, error) {
	return c.conn.Request(ctx, packet, timeout)
}

func (c *RealtimeClient) writePacket(packet *v1.Packet) error {
	return c.conn.Send(packet)
}

func (c *RealtimeClient) nextSeq() uint64 {
	return c.conn.NextSeq()
}

func (c *RealtimeClient) emit(event RealtimeEvent) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	dropped := 0
	for _, ch := range c.subs {
		select {
		case ch <- event:
		default:
			// Never block the WebSocket read path for a slow subscriber.
			dropped++
		}
	}
	c.mu.Unlock()
	for i := 0; i < dropped; i++ {
		c.noteSubscriptionDrop(event)
	}
}

func (c *RealtimeClient) closeEvents() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	for id, ch := range c.subs {
		delete(c.subs, id)
		close(ch)
	}
	for id, ch := range c.receipts {
		delete(c.receipts, id)
		close(ch)
	}
	c.mu.Unlock()
}

// Disconnect closes the current WebSocket but keeps subscriptions and the
// client reusable via Connect.
func (c *RealtimeClient) Disconnect() error {
	c.failSendReceipts()
	return c.conn.Disconnect()
}

// Close stops reconnect/heartbeat, closes the WebSocket and subscriptions, and
// waits up to defaultCloseWait for the event pump to exit. It is idempotent;
// later calls return the first call's error. A hook that blocks on the pump
// goroutine can outlive Close; hooks must not block.
func (c *RealtimeClient) Close() error {
	return c.closeWithTimeout(defaultCloseWait)
}

func (c *RealtimeClient) closeWithTimeout(timeout time.Duration) error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		if c.conn != nil {
			c.closeErr = c.conn.Close()
		}
		if c.stop != nil {
			c.stop()
		}
		c.closeEvents()
		waitForDone(c.pumpDone, timeout)
	})
	return c.closeErr
}

func (c *RealtimeClient) setTokenSource(source TokenSource) {
	c.cfg.TokenSource = source
	c.conn.SetTokenSource(source)
}
