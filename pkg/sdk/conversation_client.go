package sdk

import (
	"context"
	"sync"
)

// conversationEvent reports whether an event is handled by ConversationClient
// callbacks. Lifecycle, receipt and agent-run events are not enqueued on the
// conversation dispatcher, so high-volume deltas cannot crowd out messages.
func conversationEvent(event RealtimeEvent) bool {
	switch event.Type {
	case RealtimeMessage:
		return event.Message != nil
	case RealtimeReadReceipt:
		return event.ReadReceipt != nil
	default:
		return false
	}
}

// ConversationClient is a lightweight, stateless convenience wrapper around a
// topic. It does not keep a message cache; callers own their store.
//
// ConversationsResource.Get caches clients in a bounded LRU. When the cache is
// full, the least recently used topic is evicted together with its callbacks;
// a later Get for that topic returns a fresh client. Hold the returned pointer
// for the lifetime of an active conversation, or reinstall callbacks after a
// cache miss.
type ConversationClient struct {
	Topic string

	mu            sync.RWMutex
	onMessage     func(*Message)
	onReadReceipt func(upToSeq uint64)

	messages *MessagesResource
	api      *ConversationsResource
}

// SetOnMessage installs the message callback. It is safe to call while the
// realtime dispatcher is running.
func (c *ConversationClient) SetOnMessage(fn func(*Message)) {
	c.mu.Lock()
	c.onMessage = fn
	c.mu.Unlock()
}

// SetOnReadReceipt installs the read-receipt callback.
func (c *ConversationClient) SetOnReadReceipt(fn func(uint64)) {
	c.mu.Lock()
	c.onReadReceipt = fn
	c.mu.Unlock()
}

func (c *ConversationClient) messageHandler() func(*Message) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.onMessage
}

func (c *ConversationClient) readReceiptHandler() func(uint64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.onReadReceipt
}

func (c *ConversationClient) SendText(ctx context.Context, text string) (*SendResult, error) {
	return c.messages.SendText(ctx, c.Topic, text)
}

func (c *ConversationClient) Send(ctx context.Context, req SendRequest) (*SendResult, error) {
	req.Topic = c.Topic
	return c.messages.Send(ctx, req)
}

func (c *ConversationClient) LoadHistory(ctx context.Context, limit int32) ([]*Message, error) {
	page, err := c.messages.Pull(ctx, PullRequest{Topic: c.Topic, Limit: limit})
	if err != nil {
		return nil, err
	}
	return page.Messages, nil
}

// SendBatch sends multiple messages through the bounded client-side pipeline.
// Every request uses this conversation's topic.
func (c *ConversationClient) SendBatch(ctx context.Context, requests []SendRequest, opts BatchOptions) ([]BatchSendResult, error) {
	prepared := make([]SendRequest, len(requests))
	copy(prepared, requests)
	for i := range prepared {
		prepared[i].Topic = c.Topic
	}
	return c.messages.SendBatch(ctx, prepared, opts)
}

// Sync pulls messages after afterSeq to recover from a dropped/reordered push.
func (c *ConversationClient) Sync(ctx context.Context, afterSeq uint64, maxMessages int32) ([]*Message, uint64, error) {
	return c.messages.Sync(ctx, c.Topic, afterSeq, maxMessages)
}

// SyncAndMark pulls and then advances the realtime gap tracker in one step.
// The tracker is advanced only after Sync succeeds; use the returned cursor to
// persist your own resume position. Most gap-recovery code should prefer this
// over calling Messages.Sync and Realtime.MarkSynced separately.
func (c *ConversationClient) SyncAndMark(ctx context.Context, afterSeq uint64, maxMessages int32) ([]*Message, uint64, error) {
	messages, cursor, err := c.messages.Sync(ctx, c.Topic, afterSeq, maxMessages)
	if err != nil {
		return messages, cursor, err
	}
	var lastApplied uint64
	for _, message := range messages {
		if message != nil && message.TopicSeq > lastApplied {
			lastApplied = message.TopicSeq
		}
	}
	if lastApplied > 0 && c.messages != nil && c.messages.client != nil && c.messages.client.Realtime != nil {
		c.messages.client.Realtime.MarkSynced(c.Topic, lastApplied)
	}
	return messages, cursor, nil
}

func (c *ConversationClient) MarkRead(ctx context.Context) error {
	return c.api.MarkRead(ctx, c.Topic)
}

// MarkReadUpTo advances the server read cursor through upToSeq. Use it when
// the app knows the highest message it actually displayed.
func (c *ConversationClient) MarkReadUpTo(ctx context.Context, upToSeq uint64) error {
	return c.api.MarkReadUpTo(ctx, c.Topic, upToSeq)
}

// Get returns the lightweight client for a topic. Clients are cached in a
// bounded LRU (DefaultConversationCacheSize topics). When the cache is full,
// the least recently used ConversationClient is evicted; a later Get returns a
// fresh client with no callbacks installed. Eviction only removes the topic
// helper and its callbacks; it never touches stored messages. Applications
// with a larger active set should keep the returned pointers or reinstall
// callbacks after a cache miss.
func (r *ConversationsResource) Get(topic string) *ConversationClient {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.initClientsLocked()
	if existing := r.lookupClientLocked(topic); existing != nil {
		return existing
	}
	maxClients := r.maxClients
	if maxClients <= 0 {
		maxClients = DefaultConversationCacheSize
	}
	for len(r.clients) >= maxClients {
		oldest := r.clientOrder.Front()
		if oldest == nil {
			break
		}
		evicted := oldest.Value.(*conversationCacheEntry)
		r.clientOrder.Remove(oldest)
		delete(r.clientOrderIndex, evicted.topic)
		delete(r.clients, evicted.topic)
	}
	client := &ConversationClient{Topic: topic, messages: r.messages, api: r}
	r.clients[topic] = client
	r.clientOrderIndex[topic] = r.clientOrder.PushBack(&conversationCacheEntry{topic: topic, client: client})
	return client
}

// dispatchLoop consumes the realtime event stream for conversation callbacks.
// It only enqueues conversation events: application callbacks never run on the
// WebSocket read path. InlineDispatch executes them on this loop instead.
func (c *Client) dispatchLoop() {
	if c.loopDone != nil {
		defer close(c.loopDone)
	}
	if c.Realtime == nil {
		return
	}
	defer func() {
		if c.dispatcher != nil {
			c.dispatcher.close()
		}
	}()
	events := c.Realtime.Events()
	for event := range events {
		if c.Conversations == nil || !conversationEvent(event) {
			continue
		}
		if c.dispatcher == nil {
			c.Conversations.dispatch(event)
			continue
		}
		c.dispatcher.enqueue(event)
	}
}

// dispatchConversationEvent is the dispatcher worker entry point.
func (c *Client) dispatchConversationEvent(event RealtimeEvent) {
	if c.Conversations != nil {
		c.Conversations.dispatch(event)
	}
}

func (r *ConversationsResource) dispatch(event RealtimeEvent) {
	if event.Type != RealtimeMessage && event.Type != RealtimeReadReceipt {
		return
	}
	topic := ""
	if event.Type == RealtimeMessage && event.Message != nil {
		topic = event.Message.Topic
	}
	if event.Type == RealtimeReadReceipt && event.ReadReceipt != nil {
		topic = event.ReadReceipt.Topic
	}
	r.mu.Lock()
	client := r.lookupClientLocked(topic)
	r.mu.Unlock()
	if client == nil {
		return
	}
	if event.Type == RealtimeMessage {
		if fn := client.messageHandler(); fn != nil {
			fn(event.Message)
		}
		return
	}
	if fn := client.readReceiptHandler(); fn != nil {
		fn(event.ReadReceipt.UpToSeq)
	}
}
