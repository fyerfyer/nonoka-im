package app

import (
	"context"
	"sync"
	"time"

	"nonoka-im/internal/im/domain"
	"nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
)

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
		maxTopics = 100000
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

// Enqueue records one message for eventual summary update. It never blocks the
// Kafka handler. If the topic map is at capacity, the update is dropped; the
// next message for that topic repairs the summary.
func (c *ConversationCoalescer) Enqueue(update ConversationUpdate) {
	if c == nil || c.repo == nil || update.Message.Topic == "" {
		return
	}
	recipients := conversationRecipients(update)
	if len(recipients) == 0 {
		return
	}

	c.mu.Lock()
	entry, ok := c.pending[update.Message.Topic]
	if !ok {
		if len(c.pending) >= c.maxTopics {
			c.mu.Unlock()
			if c.metrics != nil {
				c.metrics.IncConversationDropped()
			}
			if c.log != nil {
				c.log.Debugf("conversation queue full; dropping summary update: topic=%s", update.Message.Topic)
			}
			return
		}
		entry = &pendingConversation{
			recipients: make(map[int64]struct{}, len(recipients)),
			unread:     make(map[int64]int32, len(recipients)),
		}
		c.pending[update.Message.Topic] = entry
	}
	// Out-of-order/duplicate delivery must not regress the summary cursor.
	if entry.msg.TopicSeq == 0 || update.Message.TopicSeq >= entry.msg.TopicSeq {
		entry.msg = update.Message
	}
	for _, id := range recipients {
		entry.recipients[id] = struct{}{}
		if !update.Duplicate && id != update.Message.SenderID {
			entry.unread[id]++
		}
	}
	pending := len(c.pending)
	c.mu.Unlock()
	if c.metrics != nil {
		c.metrics.SetConversationPending(pending)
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
