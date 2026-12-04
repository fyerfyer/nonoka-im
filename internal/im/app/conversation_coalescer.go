package app

import (
	"context"
	"sync"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
)

const maxConversationPreviewBytes = 512

// compactConversationMessage keeps only the bytes needed to build a preview.
// The coalescer holds one message per topic; storing full 64 KiB payloads for
// 100k topics would be a multi-gigabyte memory hazard.
func compactConversationMessage(msg domain.Message) domain.Message {
	if len(msg.Content) > maxConversationPreviewBytes {
		msg.Content = append([]byte(nil), msg.Content[:maxConversationPreviewBytes]...)
	}
	return msg
}

// ConversationCoalescer turns the per-message conversation-summary write into
// one bounded, periodic write per topic. Group messages are the main reason:
// a 1000-member group would otherwise UPSERT 1000 PostgreSQL rows for every
// single message, on the Kafka consume path.
//
// The latest message (highest topic_seq) wins; recipients are unioned so a
// burst of messages still updates every participant. A final flush runs on
// shutdown.
type ConversationCoalescer struct {
	repo          ConversationRepository
	log           *log.Helper
	metrics       *metrics.Metrics
	flushInterval time.Duration
	maxTopics     int
	workers       int

	mu      sync.Mutex
	pending map[string]*pendingConversation

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

type pendingConversation struct {
	msg        domain.Message
	recipients map[int64]struct{}
	unread     map[int64]int32
}

// NewConversationCoalescer creates an asynchronous summary writer. A nil repo
// disables the coalescer (Enqueue becomes a no-op).
func NewConversationCoalescer(repo ConversationRepository, logger log.Logger, flushInterval time.Duration, maxTopics, workers int) *ConversationCoalescer {
	if flushInterval <= 0 {
		flushInterval = 100 * time.Millisecond
	}
	if maxTopics <= 0 {
		maxTopics = 10000
	}
	if workers <= 0 {
		workers = 4
	}
	return &ConversationCoalescer{
		repo:          repo,
		log:           log.NewHelper(logger),
		flushInterval: flushInterval,
		maxTopics:     maxTopics,
		workers:       workers,
		pending:       make(map[string]*pendingConversation),
		stopCh:        make(chan struct{}),
	}
}

// SetMetrics installs optional Prometheus metrics. Must be called before Start.
func (c *ConversationCoalescer) SetMetrics(m *metrics.Metrics) { c.metrics = m }

func (c *ConversationCoalescer) Start(ctx context.Context) {
	if c == nil || c.repo == nil {
		return
	}
	c.wg.Add(1)
	go c.loop(ctx)
}

// Stop flushes pending summaries and waits for the loop to exit.
func (c *ConversationCoalescer) Stop() {
	if c == nil || c.repo == nil {
		return
	}
	c.stopOnce.Do(func() { close(c.stopCh) })
	c.wg.Wait()
	c.flush()
}

func (c *ConversationCoalescer) loop(ctx context.Context) {
	defer c.wg.Done()
	ticker := time.NewTicker(c.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		case <-ticker.C:
			c.flush()
		}
	}
}

// Enqueue records one message for eventual summary update. The normal path
// never blocks the Kafka handler. At topic capacity it evicts one entry and
// writes that entry synchronously before admitting the new topic, trading a
// rare bounded stall for not losing its unread delta.
func (c *ConversationCoalescer) Enqueue(update ConversationUpdate) {
	if c == nil || c.repo == nil || update.Message.Topic == "" {
		return
	}
	recipients := conversationRecipients(update)
	if len(recipients) == 0 {
		return
	}

	compact := compactConversationMessage(update.Message)
	c.updatePending(update.Message.Topic, len(recipients), func(entry *pendingConversation) {
		// Out-of-order/duplicate delivery must not regress the summary cursor.
		if entry.msg.TopicSeq == 0 || compact.TopicSeq >= entry.msg.TopicSeq {
			entry.msg = compact
		}
		for _, id := range recipients {
			entry.recipients[id] = struct{}{}
			if !update.Duplicate && id != update.Message.SenderID {
				entry.unread[id]++
			}
		}
	})
}

// EnqueueBatch folds every persisted message of one group batch into the
// pending entry for its topic. The consumer resolves group membership once and
// calls this once per batch; without it a 100-message batch would recompute the
// same recipient set (and take the mutex) 100 times.
//
// Only messages marked Inserted contribute unread; a duplicate is still folded
// into the cursor/recipient set so a replayed batch can repair a summary that
// was lost between persistence and enqueue.
func (c *ConversationCoalescer) EnqueueBatch(update ConversationBatchUpdate) {
	if c == nil || c.repo == nil || len(update.Messages) == 0 {
		return
	}
	topic := update.Messages[0].Topic
	if topic == "" {
		return
	}
	for i := range update.Messages {
		if update.Messages[i].Topic != topic {
			return
		}
	}
	recipients := conversationBatchRecipients(update)
	if len(recipients) == 0 {
		return
	}
	// Only members are eligible for unread. A sender who has left the group is
	// still a summary recipient (so their own preview/cursor stays sane), but
	// the old per-message path never gave them unread for messages they did not
	// receive as members.
	unreadRecipients := conversationBatchUnreadRecipients(update)

	// Inserted is parallel to Messages. A nil slice means the caller already
	// filtered the batch down to genuinely new messages.
	allNew := len(update.Inserted) != len(update.Messages)
	var newCount int32
	senderCounts := make(map[int64]int32, len(update.Messages))
	for i := range update.Messages {
		if !allNew && !update.Inserted[i] {
			continue
		}
		newCount++
		senderCounts[update.Messages[i].SenderID]++
	}
	c.updatePending(topic, len(recipients), func(entry *pendingConversation) {
		for i := range update.Messages {
			msg := compactConversationMessage(update.Messages[i])
			if entry.msg.TopicSeq == 0 || msg.TopicSeq >= entry.msg.TopicSeq {
				entry.msg = msg
			}
		}
		// A recipient gets one unread per new message except their own. Computing
		// that as newCount - ownMessages is O(messages + recipients) instead of
		// walking the recipient set once per message.
		if newCount > 0 {
			for _, id := range unreadRecipients {
				delta := newCount - senderCounts[id]
				if delta > 0 {
					entry.unread[id] += delta
				}
			}
		}
		for _, id := range recipients {
			entry.recipients[id] = struct{}{}
		}
	})
}

// updatePending applies one update to its topic entry. At capacity it evicts
// and synchronously flushes a victim entry instead of dropping the incoming
// update: unread counts are user-visible state, and silently losing a delta
// would make the badge wrong until a full recount.
func (c *ConversationCoalescer) updatePending(topic string, recipientCount int, update func(*pendingConversation)) {
	for {
		c.mu.Lock()
		entry, ok := c.pendingEntryLocked(topic, recipientCount)
		if ok {
			update(entry)
			pending := len(c.pending)
			c.mu.Unlock()
			if c.metrics != nil {
				c.metrics.SetConversationPending(pending)
			}
			return
		}
		victim := c.popPendingLocked()
		pending := len(c.pending)
		c.mu.Unlock()
		if c.metrics != nil {
			c.metrics.SetConversationPending(pending)
		}
		if victim == nil {
			c.drop(topic)
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		c.writeEntry(ctx, victim, false)
		cancel()
	}
}

func (c *ConversationCoalescer) popPendingLocked() *pendingConversation {
	for topic, entry := range c.pending {
		delete(c.pending, topic)
		return entry
	}
	return nil
}

// pendingEntryLocked returns the per-topic entry, creating it when the topic
// map has capacity. The caller must hold c.mu.
func (c *ConversationCoalescer) pendingEntryLocked(topic string, recipientCount int) (*pendingConversation, bool) {
	if entry, ok := c.pending[topic]; ok {
		return entry, true
	}
	if len(c.pending) >= c.maxTopics {
		return nil, false
	}
	entry := &pendingConversation{
		recipients: make(map[int64]struct{}, recipientCount),
		unread:     make(map[int64]int32, recipientCount),
	}
	c.pending[topic] = entry
	return entry, true
}

// drop counts and logs a summary update that could not be queued. Callers must
// not hold c.mu.
func (c *ConversationCoalescer) drop(topic string) {
	if c.metrics != nil {
		c.metrics.IncConversationDropped()
	}
	if c.log != nil {
		c.log.Debugf("conversation queue full; dropping summary update: topic=%s", topic)
	}
}

func conversationRecipients(update ConversationUpdate) []int64 {
	seen := make(map[int64]struct{}, len(update.RecipientIDs)+len(update.GroupMembers)+1)
	out := make([]int64, 0, len(update.RecipientIDs)+len(update.GroupMembers)+1)
	add := func(id int64) {
		if id <= 0 {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	if update.IsGroup {
		for _, id := range update.GroupMembers {
			add(id)
		}
	} else {
		for _, id := range update.RecipientIDs {
			add(id)
		}
	}
	// The sender may have left the group after publishing; keep their own
	// summary consistent as well.
	add(update.Message.SenderID)
	return out
}

func conversationBatchRecipients(update ConversationBatchUpdate) []int64 {
	seen := make(map[int64]struct{}, len(update.RecipientIDs)+len(update.GroupMembers)+len(update.Messages))
	out := make([]int64, 0, len(update.RecipientIDs)+len(update.GroupMembers)+len(update.Messages))
	add := func(id int64) {
		if id <= 0 {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	if update.IsGroup {
		for _, id := range update.GroupMembers {
			add(id)
		}
	} else {
		for _, id := range update.RecipientIDs {
			add(id)
		}
	}
	// Include every sender, including one who left the group before this
	// batch was persisted.
	for i := range update.Messages {
		add(update.Messages[i].SenderID)
	}
	return out
}

// conversationBatchUnreadRecipients mirrors the old per-message unread fan-out:
// group members are recipients of every message, while a sender who is no
// longer a member only gets their own summary repaired.
func conversationBatchUnreadRecipients(update ConversationBatchUpdate) []int64 {
	ids := update.RecipientIDs
	if update.IsGroup {
		ids = update.GroupMembers
	}
	seen := make(map[int64]struct{}, len(ids))
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// Flush forces a synchronous drain. It is used by tests and shutdown.
func (c *ConversationCoalescer) Flush() {
	if c == nil {
		return
	}
	c.flush()
}

func (c *ConversationCoalescer) flush() {
	c.mu.Lock()
	if len(c.pending) == 0 {
		c.mu.Unlock()
		return
	}
	pending := c.pending
	c.pending = make(map[string]*pendingConversation)
	c.mu.Unlock()
	if c.metrics != nil {
		c.metrics.SetConversationPending(0)
	}
	start := time.Now()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	jobs := make(chan *pendingConversation, len(pending))
	for _, entry := range pending {
		jobs <- entry
	}
	close(jobs)

	var wg sync.WaitGroup
	for i := 0; i < c.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for entry := range jobs {
				c.write(ctx, entry)
			}
		}()
	}
	wg.Wait()
	if c.metrics != nil {
		c.metrics.ObserveConversationFlush(len(pending), time.Since(start).Seconds())
	}
}

func (c *ConversationCoalescer) write(ctx context.Context, entry *pendingConversation) {
	c.writeEntry(ctx, entry, true)
}

func (c *ConversationCoalescer) writeEntry(ctx context.Context, entry *pendingConversation, requeue bool) {
	users := make([]int64, 0, len(entry.recipients))
	for id := range entry.recipients {
		users = append(users, id)
	}
	if len(users) == 0 {
		return
	}
	var err error
	if unreadRepo, ok := c.repo.(ConversationUnreadRepository); ok {
		err = unreadRepo.UpsertConversationsWithUnread(ctx, users, &entry.msg, entry.msg.TopicSeq, entry.unread)
	} else {
		err = c.repo.UpsertConversations(ctx, users, &entry.msg, entry.msg.TopicSeq)
	}
	if err != nil {
		if c.log != nil {
			c.log.Warnf("coalesced conversation update failed: topic=%s users=%d seq=%d err=%v",
				entry.msg.Topic, len(users), entry.msg.TopicSeq, err)
		}
		if !requeue {
			if c.metrics != nil {
				c.metrics.IncConversationDropped()
			}
			return
		}
		// Requeue the latest update for a later tick. If a newer message
		// arrived meanwhile, keep the newer one and union the recipients.
		c.mu.Lock()
		existing, ok := c.pending[entry.msg.Topic]
		if !ok {
			if len(c.pending) < c.maxTopics {
				c.pending[entry.msg.Topic] = entry
			} else if c.metrics != nil {
				c.metrics.IncConversationDropped()
			}
		} else {
			for id := range entry.recipients {
				existing.recipients[id] = struct{}{}
			}
			for id, n := range entry.unread {
				existing.unread[id] += n
			}
			if entry.msg.TopicSeq > existing.msg.TopicSeq {
				existing.msg = entry.msg
			}
		}
		c.mu.Unlock()
	}
}
