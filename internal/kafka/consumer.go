package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"

	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/fyerfyer/nonoka-im/internal/transient"
)

// MessageHandler is the callback for processing consumed messages.
type MessageHandler func(ctx context.Context, key, value []byte, headers map[string]string) error

// BatchMessageHandler processes several messages that share one key. The
// messages are in fetch order and the key is the same for the whole slice.
type BatchMessageHandler func(ctx context.Context, msgs []kafka.Message) error

const (
	// retryHeaderKey tracks how many times a message has been retried.
	retryHeaderKey = RetryCountHeader
	// dlqTopicSuffix is appended to the original topic name to form the DLQ topic.
	dlqTopicSuffix = DLQSuffix
	// defaultHandlerTimeout is the per-attempt timeout for message handlers.
	// Message persistence involves multiple storage round-trips; 10s was too
	// short under load and caused retries that reallocated sequence numbers.
	defaultHandlerTimeout = 30 * time.Second
	// defaultRetryBackoff is the base backoff between local retry attempts.
	defaultRetryBackoff = 100 * time.Millisecond
	// defaultCommitBatchSize is the number of messages to batch before committing offsets.
	defaultCommitBatchSize = 100
	// defaultCommitInterval is the maximum time between offset commits.
	defaultCommitInterval = 1 * time.Second
	// unlimitedTransientRetries is the sentinel for retrying transient errors
	// until the dependency recovers. It is the default so a long outage can
	// never move valid traffic to the DLQ.
	unlimitedTransientRetries = -1
	// defaultTransientBackoff is the base backoff between transient retries.
	defaultTransientBackoff = time.Second
	// maxTransientBackoff caps exponential transient retry backoff.
	maxTransientBackoff = 30 * time.Second
	// defaultDrainTimeout bounds how long Stop waits for a handler that does
	// not observe its context. Unresponsive handlers cannot be killed, but the
	// consumer must not block shutdown indefinitely on them.
	defaultDrainTimeout = 10 * time.Second
	// defaultStopWait bounds Stop's wait for Start to finish draining.
	defaultStopWait = 15 * time.Second
)

// dlqMessageWriter is the subset of kafka.Writer used for dead-lettering.
// It is an interface so failure paths can be tested without a broker.
type dlqMessageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// Consumer consumes messages from Kafka.
type Consumer struct {
	reader        *kafka.Reader
	dlqWriter     dlqMessageWriter
	metrics       *metrics.Metrics
	handler       MessageHandler
	batchHandler  BatchMessageHandler
	batchSize     int
	log           *log.Helper
	stopCh        chan struct{}
	stopOnce      sync.Once
	started       atomic.Bool
	stopped       atomic.Bool
	ready         atomic.Bool
	metadataReady atomic.Bool

	brokers []string
	topic   string
	groupID string

	// progress is the concurrency-safe fetch/commit/dispatcher progress state
	// used by the stall metrics reporter. It is created in Start.
	progress *consumerProgress

	// workerCount controls the shared keyed-worker pool. It is intentionally
	// independent of the partition count; messages for one key (topic) are
	// still handled sequentially.
	workerCount int
	maxInflight int

	dispatcher    *keyedDispatcher
	commits       *commitTracker
	doneCh        chan struct{}
	doneOnce      sync.Once
	lifecycleMu   sync.Mutex
	fetchCancel   context.CancelFunc
	handlerCancel context.CancelFunc

	// maxRetries is the number of local retry attempts before sending to DLQ.
	maxRetries int

	// handlerTimeout is the timeout for each handler invocation.
	handlerTimeout time.Duration

	// retryBackoff is the base backoff duration between local retries.
	retryBackoff time.Duration

	// transientMaxRetries bounds retries of transient infra errors independently
	// from poison attempts. -1 (the default) means retry until the dependency
	// recovers; a positive value caps the attempts.
	transientMaxRetries int

	// transientBackoff is the base backoff between transient retries.
	transientBackoff time.Duration

	// commitBatchSize is the number of messages to batch before committing offsets.
	commitBatchSize int

	// commitFlushInterval is the maximum time between offset commits.
	commitFlushInterval time.Duration
}

// ConsumerConfig holds consumer configuration.
type ConsumerConfig struct {
	Brokers             []string
	Topic               string
	GroupID             string
	MinBytes            int
	MaxBytes            int
	MaxWait             time.Duration
	ReadTimeout         time.Duration // bounds protocol reads; 0 uses the default
	CommitInterval      time.Duration // 0 means manual commit
	StartOffset         int64         // kafka.FirstOffset or kafka.LastOffset
	WorkerCount         int           // number of keyed workers; independent of partitions
	MaxInflight         int           // global in-flight/queued message budget; 0 uses WorkerCount*256
	MaxRetries          int           // local retry attempts before DLQ; 0 means DLQ on first failure
	HandlerTimeout      time.Duration // per-attempt handler timeout
	RetryBackoff        time.Duration // base backoff between local retries
	TransientMaxRetries int           // transient infra retries; 0/-1 means unlimited (default)
	TransientBackoff    time.Duration // base backoff between transient retries (default 1s)
	CommitBatchSize     int           // number of messages to batch before committing offsets
	CommitFlushInterval time.Duration // maximum time between offset commits
	DLQTopic            string        // explicit dead-letter topic; defaults to <topic>-dlq
}

// NewConsumer creates a new Kafka consumer.
func NewConsumer(cfg ConsumerConfig, handler MessageHandler, logger log.Logger) *Consumer {
	if cfg.MinBytes == 0 {
		cfg.MinBytes = 1
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = 10e6 // 10MB
	}
	if cfg.MaxWait == 0 {
		cfg.MaxWait = 500 * time.Millisecond
	}
	if cfg.CommitInterval != 0 {
		// Manual commit is enforced to preserve ordering and exactly-once-ish
		// semantics: we only commit after the handler succeeds or the message
		// lands in DLQ. Inform the caller if a non-zero interval was supplied.
		log.NewHelper(logger).Infof("kafka.Consumer ignores CommitInterval; manual commit is enforced")
	}
	if cfg.WorkerCount <= 0 {
		cfg.WorkerCount = runtime.NumCPU() * 2
		if cfg.WorkerCount < 4 {
			cfg.WorkerCount = 4
		}
	}
	if cfg.WorkerCount > 256 {
		cfg.WorkerCount = 256
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if cfg.HandlerTimeout <= 0 {
		cfg.HandlerTimeout = defaultHandlerTimeout
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = defaultRetryBackoff
	}
	if cfg.TransientMaxRetries <= 0 {
		// Zero config means unlimited (the secure default): a Mongo/Redis/
		// OpenFGA outage must not move valid traffic to the DLQ.
		cfg.TransientMaxRetries = unlimitedTransientRetries
	}
	if cfg.TransientBackoff <= 0 {
		cfg.TransientBackoff = defaultTransientBackoff
	}
	if cfg.CommitBatchSize <= 0 {
		cfg.CommitBatchSize = defaultCommitBatchSize
	}
	if cfg.CommitFlushInterval <= 0 {
		cfg.CommitFlushInterval = defaultCommitInterval
	}

	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = defaultKafkaReadTimeout
	}
	readerCfg := kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		MinBytes:       cfg.MinBytes,
		MaxBytes:       cfg.MaxBytes,
		MaxWait:        cfg.MaxWait,
		CommitInterval: 0, // manual commit
		Dialer:         newKafkaDialer(cfg.ReadTimeout),
	}
	if cfg.StartOffset != 0 {
		readerCfg.StartOffset = cfg.StartOffset
	}

	reader := kafka.NewReader(readerCfg)

	// DLQ writer for poison messages.
	dlqTopic := cfg.DLQTopic
	if dlqTopic == "" {
		dlqTopic = cfg.Topic + dlqTopicSuffix
	}
	dlqWriter := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        dlqTopic,
		Async:        false,
		Compression:  kafka.Lz4,
		WriteTimeout: 5 * time.Second,
		MaxAttempts:  3,
	}

	return &Consumer{
		reader:              reader,
		dlqWriter:           dlqWriter,
		handler:             handler,
		log:                 log.NewHelper(logger),
		stopCh:              make(chan struct{}),
		doneCh:              make(chan struct{}),
		brokers:             append([]string(nil), cfg.Brokers...),
		topic:               cfg.Topic,
		groupID:             cfg.GroupID,
		workerCount:         cfg.WorkerCount,
		maxInflight:         cfg.MaxInflight,
		maxRetries:          cfg.MaxRetries,
		handlerTimeout:      cfg.HandlerTimeout,
		retryBackoff:        cfg.RetryBackoff,
		transientMaxRetries: cfg.TransientMaxRetries,
		transientBackoff:    cfg.TransientBackoff,
		commitBatchSize:     cfg.CommitBatchSize,
		commitFlushInterval: cfg.CommitFlushInterval,
	}
}

// Start begins consuming messages. It uses a keyed worker pool rather than one
// worker per partition: messages for the same key are processed in order, while
// unrelated keys run concurrently regardless of how many partitions the topic
// has. Offsets commit only at the per-partition low watermark.
func (c *Consumer) Start(ctx context.Context) error {
	c.lifecycleMu.Lock()
	if c.started.Load() {
		c.lifecycleMu.Unlock()
		return fmt.Errorf("kafka consumer already started")
	}
	c.started.Store(true)
	c.lifecycleMu.Unlock()
	defer c.doneOnce.Do(func() { close(c.doneCh) })

	// Fetch has its own cancellation handle so Stop can unblock FetchMessage
	// without closing the reader before in-flight work drains and commits.
	fetchCtx, fetchCancel := context.WithCancel(ctx)
	// Handlers get their own context: Stop cancels it so handlers blocked on a
	// dependency return immediately instead of keeping shutdown hanging.
	handlerCtx, handlerCancel := context.WithCancel(ctx)
	c.lifecycleMu.Lock()
	c.fetchCancel = fetchCancel
	c.handlerCancel = handlerCancel
	c.lifecycleMu.Unlock()
	defer fetchCancel()
	defer handlerCancel()

	// Readiness must not depend on the first message: an idle topic is still
	// healthy. Probe topic metadata (and therefore broker connectivity) in the
	// background, while the consumer group joins independently.
	go c.probeMetadata(fetchCtx)

	c.progress = newConsumerProgress(time.Now())
	c.commits = newCommitTracker(c.reader, c.commitBatchSize, c.commitFlushInterval, c.log.Logger())
	c.commits.progress = c.progress
	if c.metrics != nil {
		c.commits.onCommitFailure = c.metrics.IncKafkaCommitFailure
	}
	// The committer must outlive the fetch context: it drains completions from
	// the dispatcher during graceful shutdown before Stop closes the reader.
	c.commits.start(context.Background())

	// The progress reporter must never block FetchMessage. lag lookups are
	// bounded internally and run less often than the cheap gauge snapshot.
	if c.metrics != nil {
		go c.runProgressReporter(fetchCtx)
		go c.runLagReporter(fetchCtx)
	}

	maxInflight := c.maxInflight
	if maxInflight <= 0 {
		maxInflight = c.workerCount * 256
	}
	var batchHandler func(context.Context, []kafka.Message) bool
	if c.batchHandler != nil && c.batchSize > 1 {
		batchHandler = func(handlerCtx context.Context, msgs []kafka.Message) bool {
			return c.handleBatch(handlerCtx, msgs)
		}
	}
	c.dispatcher = newKeyedDispatcherWithBatch(c.workerCount, maxInflight, c.batchSize,
		func(handlerCtx context.Context, msg kafka.Message) bool {
			return c.handleMessage(handlerCtx, msg)
		},
		batchHandler,
		func(msg kafka.Message, ok bool) {
			c.progress.markInflightDone(msg)
			c.commits.complete(msg, ok)
		},
		c.log.Logger())
	if c.progress != nil {
		c.dispatcher.onStart = func(msg kafka.Message) {
			c.progress.markInflightStart(msg, time.Now())
		}
	}
	c.dispatcher.start(handlerCtx)

	defer func() {
		drainCtx, cancel := context.WithTimeout(context.Background(), defaultDrainTimeout)
		c.dispatcher.stopAndDrain(drainCtx)
		cancel()
		c.commits.stop()
	}()

	for {
		select {
		case <-fetchCtx.Done():
			return nil
		case <-c.stopCh:
			return nil
		default:
		}

		// FetchMessage never commits. Completion is tracked by commitTracker,
		// which commits the lowest unfinished offset per partition.
		msg, err := c.reader.FetchMessage(fetchCtx)
		if err != nil {
			if fetchCtx.Err() != nil || c.isStopped() || isShutdownError(err) {
				return nil
			}
			if c.metrics != nil {
				c.metrics.IncKafkaFetchError()
			}
			if c.progress != nil {
				c.progress.markFetchError()
			}
			c.log.Errorf("read message error: %v", err)
			// A broker outage should not turn into a tight error/log loop.
			select {
			case <-time.After(500 * time.Millisecond):
			case <-ctx.Done():
				return ctx.Err()
			case <-c.stopCh:
				return nil
			}
			continue
		}

		c.ready.Store(true)
		if c.progress != nil {
			c.progress.markFetch(time.Now())
		}
		c.commits.trackFetched(msg)
		c.log.Debugf("consumed message: topic=%s partition=%d offset=%d key=%s",
			msg.Topic, msg.Partition, msg.Offset, string(msg.Key))

		if !c.dispatcher.dispatch(fetchCtx, msg) {
			return nil
		}
	}
}

// workerLoop processes messages from a single work channel sequentially.
// Assigning the same partition to the same worker preserves ordering.
// Offsets are committed in batches to reduce Kafka round-trips.
// Started reports whether Start has been called.
func (c *Consumer) Started() bool { return c.started.Load() }

// Ready reports whether the consumer has connected to Kafka. It must not wait
// for the first message: an idle topic would otherwise keep the worker
// permanently unready. It also must not read Reader.Stats(), because those
// counters reset on rebalance and can flap readiness.
func (c *Consumer) Ready() bool {
	if !c.started.Load() {
		return false
	}
	return c.ready.Load() || c.metadataReady.Load()
}

const (
	progressReportInterval = 5 * time.Second
	lagReportInterval      = 10 * time.Second
)

// runProgressReporter publishes cheap progress gauges every 5s. It stops with
// the fetch context so a stopped consumer does not keep touching metrics.
func (c *Consumer) runProgressReporter(ctx context.Context) {
	ticker := time.NewTicker(progressReportInterval)
	defer ticker.Stop()
	c.publishProgress()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.publishProgress()
		}
	}
}

func (c *Consumer) publishProgress() {
	if c == nil || c.metrics == nil || c.progress == nil {
		return
	}
	snapshot := c.progress.snapshot()
	now := time.Now()
	c.metrics.SetKafkaConsumerProgress(metrics.ConsumerProgress{
		Ready:                    c.Ready(),
		LastFetchAgeSeconds:      secondsSince(now, snapshot.LastFetch),
		LastProcessedAgeSeconds:  secondsSince(now, snapshot.LastProcessed),
		LastCommitAgeSeconds:     secondsSince(now, snapshot.LastCommit),
		LagLastSuccessAgeSeconds: secondsSince(now, snapshot.LastLagOK),
		InflightMessages:         snapshot.Inflight,
		OldestInflightAgeSeconds: secondsSince(now, snapshot.OldestInflight),
		CommitPending:            snapshot.CommitPending,
	})
}

// runLagReporter queries broker-side committed group lag every 10s. It runs in
// its own goroutine so a slow coordinator cannot delay progress reporting.
func (c *Consumer) runLagReporter(ctx context.Context) {
	ticker := time.NewTicker(lagReportInterval)
	defer ticker.Stop()
	c.publishLag(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.publishLag(ctx)
		}
	}
}

func (c *Consumer) publishLag(ctx context.Context) {
	if c == nil || c.metrics == nil || c.progress == nil || c.groupID == "" {
		return
	}
	lookupCtx, cancel := context.WithTimeout(ctx, groupLagTimeout)
	defer cancel()
	lag, err := c.GroupLag(lookupCtx)
	if err != nil {
		if ctx.Err() == nil {
			c.metrics.IncKafkaLagLookupError()
			c.log.Debugf("kafka group lag lookup failed: group=%s err=%v", c.groupID, err)
		}
		return
	}
	c.metrics.SetKafkaLag(lag.Total)
	c.metrics.ResetKafkaPartitionLag()
	for _, partition := range lag.Partitions {
		c.metrics.SetKafkaPartitionLag(partition.Partition, partition.Lag)
	}
	c.progress.markLagSuccess(time.Now())
}

func secondsSince(now, then time.Time) float64 {
	if then.IsZero() {
		return 0
	}
	if age := now.Sub(then).Seconds(); age > 0 {
		return age
	}
	return 0
}

// probeMetadata marks the consumer ready once the topic exists and the broker
// answers metadata. It retries until the topic is created or the consumer stops,
// so a deployment that creates topics after the process starts converges
// without requiring a worker restart.
func (c *Consumer) probeMetadata(ctx context.Context) {
	if len(c.brokers) == 0 || c.topic == "" {
		return
	}
	if c.metadataReady.Load() {
		return
	}
	dialer := &kafka.Dialer{Timeout: 3 * time.Second, ClientID: "nonoka-metadata-probe"}
	for {
		var lastErr error
		for _, broker := range c.brokers {
			probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_, err := dialer.LookupPartitions(probeCtx, "tcp", broker, c.topic)
			cancel()
			if err == nil {
				c.metadataReady.Store(true)
				c.log.Debugf("kafka topic metadata ready: topic=%s broker=%s", c.topic, broker)
				return
			}
			lastErr = err
			if ctx.Err() != nil {
				return
			}
		}
		if c.isStopped() || ctx.Err() != nil {
			return
		}
		c.log.Debugf("kafka topic metadata not ready yet: topic=%s err=%v", c.topic, lastErr)
		select {
		case <-time.After(2 * time.Second):
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		}
	}
}

// isStopped reports whether Stop has been called.
func (c *Consumer) isStopped() bool { return c.stopped.Load() }

// isShutdownError reports errors that are expected when the reader is closed
// during a normal shutdown, so they do not pollute error logs/alerts.
func isShutdownError(err error) bool {
	return err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.ErrClosedPipe) || errors.Is(err, io.EOF)
}

// isTransientHandlerError classifies infrastructure failures separately from
// poison messages. Handlers wrap database/network calls with the per-attempt
// context, so a failover longer than HandlerTimeout appears here as a
// DeadlineExceeded error. Storage adapters translate driver-specific failures
// (Mongo stepdown, Postgres deadlock/serialization, connection loss) into
// transient.ErrTransient, keeping this shared transport driver-free.
func isTransientHandlerError(err error) bool {
	return transient.Is(err)
}

// handleMessage invokes the handler with two independent retry budgets:
// transient infrastructure errors (DB/Redis/OpenFGA timeouts, network failures)
// and poison-message errors. A transient error must never consume the poison
// budget, otherwise a short dependency outage moves valid traffic to the DLQ.
// It returns true if the message was fully processed (success or DLQ) and false
// if processing was interrupted by shutdown/context cancellation.
func (c *Consumer) handleMessage(ctx context.Context, msg kafka.Message) bool {
	headers := make(map[string]string)
	for _, h := range msg.Headers {
		headers[h.Key] = string(h.Value)
	}

	var lastErr error
	poisonAttempts := 0
	transientAttempts := 0
	dlqClass := DLQClassPoison
	for {
		if c.isStopped() || ctx.Err() != nil {
			// Shutdown started before or during this attempt. Leave the offset
			// uncommitted so Kafka redelivers it after restart.
			return false
		}

		handlerCtx, cancel := context.WithTimeout(ctx, c.handlerTimeout)
		lastErr = c.invokeHandler(handlerCtx, msg.Key, msg.Value, headers)
		cancel()
		if lastErr == nil {
			if c.isStopped() || ctx.Err() != nil {
				// The handler may have finished successfully while shutdown
				// started. Do not commit: at-least-once redelivery is safer
				// than committing after the consumer has stopped.
				return false
			}
			return true
		}
		if c.isStopped() || (errors.Is(lastErr, context.Canceled) && ctx.Err() != nil) {
			// The handler refused the message because shutdown started. Leave
			// the offset uncommitted so Kafka redelivers it after restart.
			return false
		}
		if isTransientHandlerError(lastErr) {
			transientAttempts++
			if c.transientMaxRetries > 0 && transientAttempts > c.transientMaxRetries {
				dlqClass = DLQClassTransient
				c.log.Errorf("transient handler error exceeded %d attempts; moving to DLQ: key=%s err=%v",
					c.transientMaxRetries, string(msg.Key), lastErr)
				break
			}
			if c.metrics != nil {
				c.metrics.IncKafkaTransientRetry()
			}
			backoff := c.transientBackoff * time.Duration(1<<min(transientAttempts-1, 5))
			if backoff < 100*time.Millisecond {
				backoff = 100 * time.Millisecond
			}
			if backoff > maxTransientBackoff {
				backoff = maxTransientBackoff
			}
			if c.transientMaxRetries > 0 {
				c.log.Warnf("transient handler error; retrying without consuming poison budget (attempt=%d/%d): key=%s err=%v",
					transientAttempts, c.transientMaxRetries, string(msg.Key), lastErr)
			} else {
				c.log.Warnf("transient handler error; retrying until dependency recovers (attempt=%d unlimited): key=%s err=%v",
					transientAttempts, string(msg.Key), lastErr)
			}
			select {
			case <-time.After(backoff):
				continue
			case <-ctx.Done():
				return false
			case <-c.stopCh:
				return false
			}
		}

		c.log.Warnf("handle message failed: attempt=%d/%d key=%s err=%v",
			poisonAttempts+1, c.maxRetries+1, string(msg.Key), lastErr)
		if poisonAttempts < c.maxRetries {
			// Exponential backoff: 100ms, 200ms, 400ms, ... capped at 5s.
			backoff := c.retryBackoff * time.Duration(1<<min(poisonAttempts, 6))
			const maxBackoff = 5 * time.Second
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			poisonAttempts++
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				c.log.Warnf("context canceled during retry backoff: key=%s", string(msg.Key))
				return false
			case <-c.stopCh:
				c.log.Warnf("consumer stopped during retry backoff: key=%s", string(msg.Key))
				return false
			}
			continue
		}
		break
	}

	if err := c.handleProcessingError(ctx, msg, headers, dlqClass, lastErr); err != nil {
		return false
	}
	return true
}

// handleBatch tries the batch handler once, then falls back to the normal
// per-message retry/DLQ path. The fallback is important: a batch handler may
// fail because one message is poison, and we must not lose the other messages
// or skip DLQ accounting. Batch and per-message paths are idempotent by
// client_msg_id, so a partial batch followed by fallback is safe.
func (c *Consumer) handleBatch(ctx context.Context, msgs []kafka.Message) bool {
	if len(msgs) == 0 {
		return true
	}
	if c.batchHandler == nil || len(msgs) == 1 {
		for _, msg := range msgs {
			if !c.handleMessage(ctx, msg) {
				return false
			}
		}
		return true
	}

	handlerCtx, cancel := context.WithTimeout(ctx, c.handlerTimeout)
	err := c.batchHandler(handlerCtx, msgs)
	cancel()
	if err == nil {
		return true
	}
	if c.isStopped() || (errors.Is(err, context.Canceled) && ctx.Err() != nil) {
		return false
	}
	if c.handler == nil {
		c.log.Errorf("batch handler failed and no per-message handler is configured: key=%s err=%v",
			string(msgs[0].Key), err)
		return false
	}

	c.log.Warnf("batch handler failed; falling back to per-message handling: count=%d key=%s err=%v",
		len(msgs), string(msgs[0].Key), err)
	for _, msg := range msgs {
		if !c.handleMessage(ctx, msg) {
			return false
		}
	}
	return true
}

// invokeHandler contains a panic from one message so the worker remains
// alive. Letting it escape the goroutine would silently kill that partition's
// consumer and stall the reader when its queue fills.
func (c *Consumer) invokeHandler(ctx context.Context, key, value []byte, headers map[string]string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return c.handler(ctx, key, value, headers)
}

// handleProcessingError routes failed messages to DLQ.
// It returns the DLQ send error so the caller can decide whether to commit offset.
func (c *Consumer) handleProcessingError(ctx context.Context, msg kafka.Message, headers map[string]string, class string, procErr error) error {
	retryCount := getRetryCount(headers)
	c.log.Errorf("handle message failed after retries: key=%s class=%s retry_count=%d err=%v",
		string(msg.Key), class, retryCount, procErr)
	return c.sendToDLQ(ctx, msg, retryCount, class, procErr)
}

// sendToDLQ sends a failed message to the DLQ topic with classification and
// source metadata. It returns any error encountered while writing to DLQ; the
// caller must not commit the offset unless it returns nil.
func (c *Consumer) sendToDLQ(ctx context.Context, msg kafka.Message, retryCount int, class string, procErr error) error {
	sourceTopic := msg.Topic
	if sourceTopic == "" {
		sourceTopic = c.topic
	}
	dlqHeaders := cloneHeaders(msg.Headers)
	dlqHeaders = upsertHeader(dlqHeaders, RetryCountHeader, strconv.Itoa(retryCount))
	dlqHeaders = upsertHeader(dlqHeaders, DLQClassHeader, class)
	dlqHeaders = upsertHeader(dlqHeaders, DLQReasonHeader, procErr.Error())
	dlqHeaders = upsertHeader(dlqHeaders, DLQTimeHeader, time.Now().UTC().Format(time.RFC3339))
	dlqHeaders = upsertHeader(dlqHeaders, DLQSourceTopicHeader, sourceTopic)
	dlqHeaders = upsertHeader(dlqHeaders, DLQSourcePartitionHeader, strconv.Itoa(msg.Partition))
	dlqHeaders = upsertHeader(dlqHeaders, DLQSourceOffsetHeader, strconv.FormatInt(msg.Offset, 10))

	dlqMsg := kafka.Message{
		Key:     msg.Key,
		Value:   msg.Value,
		Headers: dlqHeaders,
	}

	for {
		err := c.dlqWriter.WriteMessages(ctx, dlqMsg)
		if err == nil {
			if c.metrics != nil {
				c.metrics.IncKafkaDLQ(class)
			}
			c.log.Warnf("message sent to DLQ: key=%s class=%s retry_count=%d source=%s/%d/%d",
				string(msg.Key), class, retryCount, sourceTopic, msg.Partition, msg.Offset)
			return nil
		}
		if c.metrics != nil {
			c.metrics.IncKafkaDLQWriteFailure()
		}
		if c.progress != nil {
			c.progress.markDLQWriteFailure()
		}
		c.log.Errorf("send to DLQ failed; will retry: key=%s err=%v", string(msg.Key), err)
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return ctx.Err()
		case <-c.stopCh:
			return fmt.Errorf("consumer stopped while sending to DLQ")
		}
	}
}

// cloneHeaders copies kafka headers into a slice that can be modified without
// touching the fetched message.
func cloneHeaders(headers []kafka.Header) []kafka.Header {
	out := make([]kafka.Header, len(headers))
	copy(out, headers)
	return out
}

// upsertHeader replaces an existing header with the same key (so a replayed
// message never carries conflicting duplicates) and appends it otherwise.
func upsertHeader(headers []kafka.Header, key, value string) []kafka.Header {
	for i := range headers {
		if headers[i].Key == key {
			headers[i].Value = []byte(value)
			return headers
		}
	}
	return append(headers, kafka.Header{Key: key, Value: []byte(value)})
}

// getRetryCount extracts the retry count from message headers.
func getRetryCount(headers map[string]string) int {
	if v, ok := headers[retryHeaderKey]; ok {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return 0
}

// SetHandler sets the message handler (useful when handler needs reference to the consumer's owner).
func (c *Consumer) SetHandler(handler MessageHandler) {
	c.handler = handler
}

// SetMetrics attaches Prometheus metrics. Call it before Start; nil disables
// metric accounting, which keeps existing callers and tests working.
func (c *Consumer) SetMetrics(m *metrics.Metrics) {
	c.metrics = m
}

// SetBatchHandler enables same-key batching. The handler receives up to
// batchSize messages in one call. A batchSize below 2 disables batching and
// keeps the per-message path. Must be called before Start.
func (c *Consumer) SetBatchHandler(handler BatchMessageHandler, batchSize int) {
	c.batchHandler = handler
	if batchSize < 2 {
		batchSize = 0
	}
	c.batchSize = batchSize
}

// Stop stops the consumer.
func (c *Consumer) Stop() error {
	c.stopped.Store(true)
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
	// Unblock FetchMessage and cancel handler contexts without closing the
	// reader yet: Start still needs the reader to commit drained low-watermark
	// offsets. Canceling handlers is what keeps shutdown bounded when a
	// dependency call honors its context.
	c.lifecycleMu.Lock()
	fetchCancel := c.fetchCancel
	handlerCancel := c.handlerCancel
	c.lifecycleMu.Unlock()
	if fetchCancel != nil {
		fetchCancel()
	}
	if handlerCancel != nil {
		handlerCancel()
	}
	var closeErr error
	if c.started.Load() {
		select {
		case <-c.doneCh:
		case <-time.After(defaultStopWait):
			c.log.Warn("consumer stop grace elapsed; uncommitted messages will be redelivered")
		}
	}
	if c.reader != nil {
		if err := c.reader.Close(); err != nil {
			closeErr = err
		}
	}
	if c.dlqWriter != nil {
		if err := c.dlqWriter.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	return closeErr
}
