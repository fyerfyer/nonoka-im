// Package consumer is the Kafka adapter for the IM write pipeline. It maps
// wire messages to domain objects, invokes the application services and owns
// the process lifecycle exposed to Kratos.
package consumer

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/im/app"
	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	imgroup "github.com/fyerfyer/nonoka-im/internal/im/group"
	mongostore "github.com/fyerfyer/nonoka-im/internal/im/storage/mongo"
	"github.com/fyerfyer/nonoka-im/internal/kafka"
	"github.com/fyerfyer/nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
	segkafka "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/proto"
)

// Worker consumes upstream messages and drives persistence + delivery.
type Worker struct {
	Consumer *kafka.Consumer
	Store    *mongostore.Store
	Messages *app.MessageService
	Push     *app.PushService
	Outbox   *app.OutboxService
	Metrics  *metrics.Metrics
	Log      *log.Helper

	PushWorkers int
	// Background loops (bot index refresh, push retry queue) are started with
	// the worker context and stop when it is canceled.
	Background []func(context.Context)

	// Each shard owns a subset of topics. Routing by topic keeps messages from
	// one conversation in order while preserving cross-topic concurrency.
	pushShards   []chan deliveryTask
	pushStopCh   chan struct{}
	pushStopOnce sync.Once
	pushWg       sync.WaitGroup
	handlerMu    sync.Mutex
	inflight     sync.WaitGroup
	started      atomic.Bool
	stopping     atomic.Bool

	// runCancel stops background loops (outbox relay, retry queue, search
	// relay) that are not owned by the Kafka consumer. bgWG lets Stop wait for
	// them instead of relying on process exit.
	runCancel context.CancelFunc
	bgWG      sync.WaitGroup

	pushQueuedBytes atomic.Int64
}

type deliveryTask struct {
	results []app.HandleResult
	bytes   int64
}

// Bound one opportunistic drain so a deep queue cannot turn into an
// unbounded gRPC payload or a long stop latency.
const (
	maxPushDrainTasks    = 8
	maxPushDrainMessages = 64
	// maxPushQueuedBytes bounds queued live-push payloads per msgworker.
	// Durable messages are always recoverable via pull; shedding a live push
	// is safer than letting a slow gateway consume the container's memory.
	maxPushQueuedBytes = 128 << 20
	maxPushShardBuffer = 256
)

// resetPushShards creates one ordered queue per push worker. It is called
// before any consumer handler can run.
func (w *Worker) resetPushShards() {
	shards := make([]chan deliveryTask, w.PushWorkers)
	for i := range shards {
		shards[i] = make(chan deliveryTask, maxPushShardBuffer)
	}
	w.pushShards = shards
}

// pushShard routes a topic to a stable queue. A topic always lands on the same
// worker, so delivery order matches the persisted topic_seq order.
func (w *Worker) pushShard(topic string) chan deliveryTask {
	if len(w.pushShards) == 0 {
		return nil
	}
	const offset32 = 2166136261
	h := uint32(offset32)
	for i := 0; i < len(topic); i++ {
		h ^= uint32(topic[i])
		h *= 16777619
	}
	return w.pushShards[h%uint32(len(w.pushShards))]
}

func NewWorker(consumer *kafka.Consumer, messages *app.MessageService, push *app.PushService, outbox *app.OutboxService, logger log.Logger, m ...*metrics.Metrics) *Worker {
	w := &Worker{
		Consumer: consumer, Messages: messages, Push: push, Outbox: outbox,
		pushStopCh: make(chan struct{}), Log: log.NewHelper(logger),
	}
	// runtime.NumCPU() reflects the host, not a cgroup CPU limit. automaxprocs
	// updates GOMAXPROCS in the job process, so use that for a container-aware
	// shard count.
	w.PushWorkers = runtime.GOMAXPROCS(0) * 2
	if w.PushWorkers < 4 {
		w.PushWorkers = 4
	}
	if w.PushWorkers > 64 {
		w.PushWorkers = 64
	}
	w.resetPushShards()
	if len(m) > 0 {
		w.Metrics = m[0]
	}
	if consumer != nil {
		consumer.SetHandler(w.HandleMessage)
	}
	return w
}

// Start implements transport.Server. It starts background loops and blocks on
// the Kafka consumer until the context is canceled.
func (w *Worker) Start(ctx context.Context) error {
	w.handlerMu.Lock()
	if w.stopping.Load() {
		w.handlerMu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	w.runCancel = cancel
	w.handlerMu.Unlock()
	w.started.Store(true)
	w.Log.Info("msgworker started")

	if len(w.pushShards) != w.PushWorkers {
		w.resetPushShards()
	}
	if w.Push != nil {
		w.Push.Start(runCtx)
	}
	if w.Outbox != nil {
		w.bgWG.Add(1)
		go func() {
			defer w.bgWG.Done()
			w.Outbox.Run(runCtx, 250*time.Millisecond)
		}()
	}
	for _, run := range w.Background {
		w.bgWG.Add(1)
		go func(fn func(context.Context)) {
			defer w.bgWG.Done()
			fn(runCtx)
		}(run)
	}
	for i := range w.pushShards {
		w.pushWg.Add(1)
		go w.pushLoop(runCtx, w.pushShards[i])
	}
	if w.Consumer == nil {
		// Tests and embedders may drive the push pipeline directly. Start must
		// return so they can continue; Stop cancels the background loops.
		return nil
	}
	err := w.Consumer.Start(runCtx)
	cancel()
	return err
}

// Stop implements transport.Server. It drains in-flight work.
func (w *Worker) Stop(ctx context.Context) error {
	w.handlerMu.Lock()
	if w.stopping.Load() {
		w.handlerMu.Unlock()
		return nil
	}
	// Set stopping while holding the same gate used by HandleMessage, so no
	// handler can Add to inflight after Stop starts waiting.
	w.stopping.Store(true)
	w.handlerMu.Unlock()
	w.Log.Info("msgworker stopping")
	if w.Consumer != nil {
		if err := w.Consumer.Stop(); err != nil {
			w.Log.Warnf("stop consumer: %v", err)
		}
	}
	// The Kafka reader may have handed a message to HandleMessage just before
	// Stop. Wait for those handlers before waking push workers; otherwise a
	// handler can enqueue after the queue owners have exited.
	done := make(chan struct{})
	go func() {
		w.inflight.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		w.Log.Warn("msgworker stop grace elapsed while handlers are still running; uncommitted messages will be redelivered")
	}
	w.pushStopOnce.Do(func() { close(w.pushStopCh) })
	w.pushWg.Wait()
	if w.Push != nil {
		w.Push.Stop()
	}
	// The outbox relay, retry queue and search relay use the worker context,
	// not the Kafka consumer's. Cancel and wait for them before returning.
	w.handlerMu.Lock()
	cancel := w.runCancel
	w.handlerMu.Unlock()
	if cancel != nil {
		cancel()
	}
	bgDone := make(chan struct{})
	go func() {
		w.bgWG.Wait()
		close(bgDone)
	}()
	select {
	case <-bgDone:
	case <-ctx.Done():
		w.Log.Warn("msgworker background loops did not stop before the shutdown deadline")
	case <-time.After(5 * time.Second):
		w.Log.Warn("msgworker background loops did not stop within the grace period")
	}
	return nil
}

// Ready reports whether the worker has started, is not draining, and its Kafka
// consumer has connected (or already delivered a message).
func (w *Worker) Ready() bool {
	return !w.stopping.Load() && w.started.Load() && w.Consumer != nil && w.Consumer.Ready()
}

func (w *Worker) pushLoop(ctx context.Context, shard chan deliveryTask) {
	defer w.pushWg.Done()

	deliver := func(tasks []deliveryTask) {
		defer func() {
			for _, task := range tasks {
				if task.bytes > 0 {
					w.pushQueuedBytes.Add(-task.bytes)
				}
			}
			if r := recover(); r != nil {
				w.Log.Errorf("push panic recovered: %v", r)
			}
		}()
		if w.Push == nil || len(tasks) == 0 {
			return
		}
		// Tasks are drained in queue order. Grouping by topic preserves each
		// topic's order while keeping unrelated topics out of one batch RPC.
		byTopic := make(map[string][]app.HandleResult)
		order := make([]string, 0, len(tasks))
		for _, task := range tasks {
			for _, result := range task.results {
				topic := result.Message.Topic
				if _, ok := byTopic[topic]; !ok {
					order = append(order, topic)
				}
				byTopic[topic] = append(byTopic[topic], result)
			}
		}
		pushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, topic := range order {
			w.Push.DeliverBatch(pushCtx, byTopic[topic])
		}
	}

	drain := func(first deliveryTask) []deliveryTask {
		tasks := []deliveryTask{first}
		messages := len(first.results)
		for len(tasks) < maxPushDrainTasks && messages < maxPushDrainMessages {
			select {
			case next := <-shard:
				tasks = append(tasks, next)
				messages += len(next.results)
			default:
				return tasks
			}
		}
		return tasks
	}

	for {
		select {
		case <-w.pushStopCh:
			// Drain this shard for a bounded grace period. Persisted messages
			// remain recoverable through pull if delivery cannot finish.
			deadline := time.NewTimer(5 * time.Second)
			defer deadline.Stop()
			for {
				select {
				case task := <-shard:
					deliver([]deliveryTask{task})
				case <-deadline.C:
					w.Log.Warn("push shard drain grace elapsed; remaining deliveries will be pulled")
					return
				default:
					return
				}
			}
		case <-ctx.Done():
			return
		case task := <-shard:
			deliver(drain(task))
		}
	}
}

// HandleMessage is the Kafka message callback.
func (w *Worker) HandleMessage(ctx context.Context, key, value []byte, headers map[string]string) (err error) {
	start := time.Now()
	w.handlerMu.Lock()
	if w.stopping.Load() {
		w.handlerMu.Unlock()
		// Do not acknowledge a message that was read during shutdown. The
		// consumer has not committed it yet, so it will be redelivered.
		return context.Canceled
	}
	w.inflight.Add(1)
	w.handlerMu.Unlock()
	defer w.inflight.Done()
	defer func() {
		if r := recover(); r != nil {
			w.Log.Errorf("HandleMessage panic recovered: %v", r)
			err = fmt.Errorf("panic recovered: %v", r)
		}
	}()
	msg, err := upstreamToDomain(value)
	if err != nil {
		return err
	}
	ctx, span := startConsumeSpan(ctx, headers[kafka.TraceParentHeader], "im.persist",
		attribute.String("messaging.topic", msg.Topic),
		attribute.Int64("messaging.sender_id", msg.SenderID))
	defer span.End()
	result, err := w.Messages.HandleIncoming(ctx, msg)
	if err != nil {
		span.RecordError(err)
		return err
	}
	w.enqueuePushBatch([]app.HandleResult{result})
	w.Log.Debugf("message persisted: msg_id=%d topic=%s seq=%d elapsed=%s",
		result.Message.ID, result.Message.Topic, result.Message.TopicSeq, time.Since(start))
	return nil
}

// HandleBatch persists a batch of same-key messages. The consumer calls this
// only when the batch handler is enabled; non-group topics fall back to the
// normal per-message handler so their ordering and retry behavior is unchanged.
func (w *Worker) HandleBatch(ctx context.Context, msgs []segkafka.Message) (err error) {
	if len(msgs) == 0 {
		return nil
	}
	if len(msgs) == 1 || domain.ParseTopicType(string(msgs[0].Key)) != domain.TopicTypeGroup {
		for _, msg := range msgs {
			headers := make(map[string]string, len(msg.Headers))
			for _, h := range msg.Headers {
				headers[h.Key] = string(h.Value)
			}
			if err := w.HandleMessage(ctx, msg.Key, msg.Value, headers); err != nil {
				return err
			}
		}
		return nil
	}

	start := time.Now()
	w.handlerMu.Lock()
	if w.stopping.Load() {
		w.handlerMu.Unlock()
		return context.Canceled
	}
	w.inflight.Add(len(msgs))
	w.handlerMu.Unlock()
	defer func() {
		for range msgs {
			w.inflight.Done()
		}
	}()
	defer func() {
		if r := recover(); r != nil {
			w.Log.Errorf("HandleBatch panic recovered: count=%d err=%v", len(msgs), r)
			err = fmt.Errorf("panic recovered: %v", r)
		}
	}()

	domainMsgs := make([]domain.Message, len(msgs))
	for i, msg := range msgs {
		domainMsgs[i], err = upstreamToDomain(msg.Value)
		if err != nil {
			return err
		}
		if domainMsgs[i].Topic != string(msgs[0].Key) {
			return fmt.Errorf("batch topic mismatch: key=%s message=%s", string(msgs[0].Key), domainMsgs[i].Topic)
		}
	}
	ctx, span := startConsumeSpan(ctx, traceParentFromKafkaHeaders(msgs[0].Headers), "im.persist_batch",
		attribute.String("messaging.topic", domainMsgs[0].Topic),
		attribute.Int("messaging.count", len(domainMsgs)))
	defer span.End()
	results, err := w.Messages.HandleIncomingGroupBatch(ctx, domainMsgs)
	if len(results) > 0 {
		// A partial batch insert returns both the committed subset and an
		// error. Push the committed rows before Kafka retries the batch; the
		// retry sees them as duplicates and suppresses a second fan-out.
		w.enqueuePushBatch(results)
	}
	if err != nil {
		span.RecordError(err)
		return err
	}
	w.Log.Debugf("group batch persisted: topic=%s count=%d elapsed=%s",
		string(msgs[0].Key), len(msgs), time.Since(start))
	return nil
}

func upstreamToDomain(value []byte) (domain.Message, error) {
	var upstream v1.UpstreamMessage
	if err := proto.Unmarshal(value, &upstream); err != nil {
		return domain.Message{}, fmt.Errorf("unmarshal upstream message: %w", err)
	}
	return domain.Message{
		Topic: upstream.GetTopic(), SenderID: upstream.GetSenderId(), Type: domain.MessageType(upstream.GetMsgType()),
		Content: upstream.GetContent(), Timestamp: upstream.GetTimestamp(), ClientMsgID: upstream.GetClientMsgId(),
		MentionedUserIDs: upstream.GetMentionedUserIds(),
	}, nil
}

// enqueuePushBatch hands one persisted group batch (or a single P2P result) to
// the topic-ordered push pipeline. A full/stopped queue drops only the live
// push; the durable messages remain available through pull/gap sync.
func (w *Worker) enqueuePushBatch(results []app.HandleResult) {
	if len(results) == 0 {
		return
	}
	byTopic := make(map[string][]app.HandleResult)
	order := make([]string, 0, 1)
	for _, result := range results {
		// A plain duplicate has already been fanned out and needs no work. A
		// receipt-only repair still goes through the push pipeline so the
		// sender gets a canonical send receipt on the same ordered shard.
		if result.Duplicate && !result.ReceiptOnly {
			continue
		}
		topic := result.Message.Topic
		if _, ok := byTopic[topic]; !ok {
			order = append(order, topic)
		}
		byTopic[topic] = append(byTopic[topic], result)
	}
	for _, topic := range order {
		w.enqueueTopicBatch(topic, byTopic[topic])
	}
}

func (w *Worker) enqueueTopicBatch(topic string, results []app.HandleResult) {
	if len(results) == 0 {
		return
	}
	shard := w.pushShard(topic)
	if shard == nil {
		w.Log.Warnf("push shard unavailable, delivery dropped: topic=%s count=%d", topic, len(results))
		return
	}
	bytes := int64(0)
	for _, result := range results {
		bytes += int64(len(result.Message.Content)) + 256
	}
	if w.pushQueuedBytes.Add(bytes) > maxPushQueuedBytes {
		w.pushQueuedBytes.Add(-bytes)
		if w.Metrics != nil {
			for range results {
				w.Metrics.IncPushDropped()
			}
		}
		w.Log.Debugf("push byte budget full; delivery remains available via pull: topic=%s count=%d", topic, len(results))
		return
	}
	select {
	case shard <- deliveryTask{results: results, bytes: bytes}:
	case <-w.pushStopCh:
		w.pushQueuedBytes.Add(-bytes)
		// Messages are already durable. Pull/offline sync is the recovery path
		// when a shutdown races the push handoff.
		w.Log.Debugf("push queue stopped; delivery remains available via pull: topic=%s count=%d", topic, len(results))
	default:
		// Persistence must not be held hostage by a slow push pipeline. The
		// messages are durable; clients detect the seq gap and pull them.
		w.pushQueuedBytes.Add(-bytes)
		if w.Metrics != nil {
			for range results {
				w.Metrics.IncPushDropped()
			}
		}
		w.Log.Debugf("push queue full; delivery remains available via pull: topic=%s count=%d", topic, len(results))
	}
}

// MessagesService exposes the application message service for integration tests.
func (w *Worker) MessagesService() *app.MessageService { return w.Messages }

// Storage exposes the MongoDB adapter for integration tests.
func (w *Worker) Storage() *mongostore.Store { return w.Store }

// SetBotIndex wires the bot directory into persistence and push usecases.
func (w *Worker) SetBotIndex(index *imgroup.BotIndex) {
	if w.Messages != nil {
		w.Messages.Bots = index
	}
	if w.Push != nil {
		w.Push.Bots = index
	}
}

// SetGroupMemberService wires group membership into persistence and push.
func (w *Worker) SetGroupMemberService(svc app.GroupMemberReader) {
	if w.Messages != nil {
		w.Messages.GroupMembers = svc
		if checker, ok := svc.(app.GroupMembershipChecker); ok {
			w.Messages.MemberChecker = checker
		}
	}
	if w.Push != nil {
		w.Push.GroupMembers = svc
	}
}

// SetConversationRepo wires conversation summaries into persistence.
func (w *Worker) SetConversationRepo(repo app.ConversationRepository) {
	if w.Messages != nil {
		w.Messages.Conversations = repo
	}
}
