package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"

	"github.com/fyerfyer/nonoka-im/internal/metrics"
)

const (
	// defaultDLQMaxReplays bounds how many times one message may be replayed
	// before it is parked. Replaying a message whose dependency is still down
	// must not create an infinite loop.
	defaultDLQMaxReplays = 3
	// defaultDLQReplayInterval paces replays so a recovered dependency is not
	// hit by the entire DLQ backlog at once.
	defaultDLQReplayInterval = time.Second
	// defaultDLQRetryDelay is the delay before retrying a failed DLQ, source
	// or park write.
	defaultDLQRetryDelay = time.Second
	// defaultDLQStopWait bounds Stop's wait for a blocked fetch or write.
	defaultDLQStopWait = 10 * time.Second
)

// replayReader is the subset of kafka.Reader used by the DLQ replayer.
type replayReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// replayWriter is the subset of kafka.Writer used by the DLQ replayer.
type replayWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// DLQReplayer consumes one dead-letter topic and republishes transient
// failures to their source topic. Poison messages are committed and left in
// the DLQ; messages that exceed MaxReplays are moved to a park topic.
type DLQReplayer struct {
	cfg          DLQReplayerConfig
	reader       replayReader
	sourceWriter replayWriter
	parkWriter   replayWriter
	log          *log.Helper

	mu       sync.Mutex
	cancel   context.CancelFunc
	stopCh   chan struct{}
	stopOnce sync.Once
	doneCh   chan struct{}
	doneOnce sync.Once

	closeOnce sync.Once
	closeErr  error

	started atomic.Bool
	stopped atomic.Bool
}

// DLQReplayerConfig configures one DLQ replayer. It intentionally uses a
// consumer group independent from the main consumer so replay does not compete
// with live traffic.
type DLQReplayerConfig struct {
	Brokers     []string
	SourceTopic string        // topic that failed messages are replayed to
	DLQTopic    string        // dead-letter topic; defaults to SourceTopic + "-dlq"
	ParkTopic   string        // destination after MaxReplays; defaults to DLQTopic + "-parked"
	GroupID     string        // defaults to "nonoka-dlq-replayer-" + SourceTopic
	MaxReplays  int           // 0 uses the default (3); negative means unlimited
	Interval    time.Duration // minimum pace between replays; 0 uses 1s
	ReadTimeout time.Duration // bounds protocol reads; 0 uses the default
	Metrics     *metrics.Metrics
}

// NewDLQReplayer creates a replayer backed by real Kafka clients.
func NewDLQReplayer(cfg DLQReplayerConfig, logger log.Logger) *DLQReplayer {
	cfg = normalizeDLQReplayerConfig(cfg)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.DLQTopic,
		GroupID:        cfg.GroupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        500 * time.Millisecond,
		CommitInterval: 0, // manual commit: never lose a message whose replay failed
		StartOffset:    kafka.FirstOffset,
		Dialer:         newKafkaDialer(cfg.ReadTimeout),
	})
	sourceWriter := newReplayWriter(cfg.Brokers, cfg.SourceTopic)
	parkWriter := newReplayWriter(cfg.Brokers, cfg.ParkTopic)
	return newDLQReplayerWithClients(cfg, reader, sourceWriter, parkWriter, logger)
}

func newReplayWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Murmur2Balancer{},
		RequiredAcks: kafka.RequireAll,
		Async:        false,
		Compression:  kafka.Lz4,
		BatchTimeout: 10 * time.Millisecond,
		WriteTimeout: 5 * time.Second,
		MaxAttempts:  3,
	}
}

func normalizeDLQReplayerConfig(cfg DLQReplayerConfig) DLQReplayerConfig {
	if cfg.DLQTopic == "" && cfg.SourceTopic != "" {
		cfg.DLQTopic = cfg.SourceTopic + DLQSuffix
	}
	if cfg.ParkTopic == "" && cfg.DLQTopic != "" {
		cfg.ParkTopic = cfg.DLQTopic + "-parked"
	}
	if cfg.GroupID == "" && cfg.SourceTopic != "" {
		cfg.GroupID = "nonoka-dlq-replayer-" + cfg.SourceTopic
	}
	if cfg.MaxReplays == 0 {
		cfg.MaxReplays = defaultDLQMaxReplays
	}
	if cfg.Interval <= 0 {
		cfg.Interval = defaultDLQReplayInterval
	}
	return cfg
}

// newDLQReplayerWithClients is the injectable constructor used by tests.
func newDLQReplayerWithClients(cfg DLQReplayerConfig, reader replayReader, sourceWriter, parkWriter replayWriter, logger log.Logger) *DLQReplayer {
	cfg = normalizeDLQReplayerConfig(cfg)
	if logger == nil {
		logger = log.DefaultLogger
	}
	return &DLQReplayer{
		cfg:          cfg,
		reader:       reader,
		sourceWriter: sourceWriter,
		parkWriter:   parkWriter,
		log:          log.NewHelper(logger),
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
}

// Start consumes the DLQ until Stop or ctx cancellation. It blocks, matching
// the Kratos transport.Server contract.
func (r *DLQReplayer) Start(ctx context.Context) error {
	if r == nil {
		return errors.New("kafka: nil dlq replayer")
	}
	if r.stopped.Load() {
		return errors.New("kafka: dlq replayer already stopped")
	}
	if r.reader == nil || r.sourceWriter == nil || r.parkWriter == nil {
		return errors.New("kafka: dlq replayer missing reader or writer")
	}
	if r.cfg.SourceTopic == "" || r.cfg.DLQTopic == "" || r.cfg.ParkTopic == "" {
		return errors.New("kafka: dlq replayer requires source, dlq and park topics")
	}
	if !r.started.CompareAndSwap(false, true) {
		return errors.New("kafka: dlq replayer already started")
	}

	runCtx, cancel := context.WithCancel(ctx)
	r.mu.Lock()
	r.cancel = cancel
	r.mu.Unlock()
	defer cancel()
	// doneCh must close last: Stop waits for it before reading closeErr.
	defer r.doneOnce.Do(func() { close(r.doneCh) })
	defer r.closeClients()

	r.log.Infof("dlq replayer started: dlq=%s source=%s park=%s group=%s max_replays=%d interval=%s",
		r.cfg.DLQTopic, r.cfg.SourceTopic, r.cfg.ParkTopic, r.cfg.GroupID, r.cfg.MaxReplays, r.cfg.Interval)

	for {
		if r.stopped.Load() || runCtx.Err() != nil {
			return nil
		}

		msg, err := r.reader.FetchMessage(runCtx)
		if err != nil {
			if r.stopped.Load() || runCtx.Err() != nil || isShutdownError(err) {
				return nil
			}
			r.log.Errorf("dlq replayer fetch failed: dlq=%s err=%v", r.cfg.DLQTopic, err)
			if !r.wait(runCtx, defaultDLQRetryDelay) {
				return nil
			}
			continue
		}

		action, err := r.processWithRetry(runCtx, msg)
		if err != nil {
			// Only shutdown can surface here; write/commit failures are
			// retried in place so the DLQ offset stays uncommitted.
			return nil
		}
		if action != dlqSkip {
			if !r.wait(runCtx, r.cfg.Interval) {
				return nil
			}
		}
	}
}

// Stop stops the replayer. It is idempotent and interrupts a blocked fetch,
// write or pacing wait.
func (r *DLQReplayer) Stop() error {
	if r == nil {
		return nil
	}
	r.stopped.Store(true)
	r.stopOnce.Do(func() {
		close(r.stopCh)
	})
	r.mu.Lock()
	cancel := r.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}

	if r.started.Load() {
		select {
		case <-r.doneCh:
		case <-time.After(defaultDLQStopWait):
			r.log.Warn("dlq replayer stop grace elapsed; uncommitted messages will be redelivered")
		}
	}
	return r.closeClients()
}

// processWithRetry retries a failed DLQ/source/park write in place. The offset
// is committed only after the destination write succeeds, so a failed park
// write leaves the message in the DLQ for redelivery.
func (r *DLQReplayer) processWithRetry(ctx context.Context, msg kafka.Message) (dlqAction, error) {
	for {
		action, err := r.processMessage(ctx, msg)
		if err == nil {
			return action, nil
		}
		if r.stopped.Load() || ctx.Err() != nil {
			return action, ctx.Err()
		}
		r.log.Errorf("dlq replay processing failed; will retry: dlq_offset=%d err=%v", msg.Offset, err)
		if !r.wait(ctx, defaultDLQRetryDelay) {
			return action, ctx.Err()
		}
	}
}

// processMessage applies one decision and commits the DLQ offset only when the
// resulting action succeeded.
func (r *DLQReplayer) processMessage(ctx context.Context, msg kafka.Message) (dlqAction, error) {
	decision := decideDLQMessage(msg.Headers, r.cfg.MaxReplays)
	switch decision.action {
	case dlqReplay:
		replayed := buildReplayMessage(msg, r.cfg.SourceTopic, decision.replayCount+1, time.Now())
		if err := r.sourceWriter.WriteMessages(ctx, replayed); err != nil {
			return dlqReplay, fmt.Errorf("replay to %s: %w", r.cfg.SourceTopic, err)
		}
		if err := r.reader.CommitMessages(ctx, msg); err != nil {
			return dlqReplay, fmt.Errorf("commit replay offset: %w", err)
		}
		if r.cfg.Metrics != nil {
			r.cfg.Metrics.IncKafkaDLQReplay()
		}
		r.log.Infof("dlq message replayed: key=%s replay_count=%d source=%s/%d/%d",
			string(msg.Key), decision.replayCount+1, decision.sourceTopic, decision.sourcePartition, decision.sourceOffset)
		return dlqReplay, nil

	case dlqPark:
		parked := buildParkMessage(msg, decision.replayCount, time.Now())
		if err := r.parkWriter.WriteMessages(ctx, parked); err != nil {
			// No commit: the next run redelivers and retries parking.
			return dlqPark, fmt.Errorf("park to %s: %w", r.cfg.ParkTopic, err)
		}
		if err := r.reader.CommitMessages(ctx, msg); err != nil {
			return dlqPark, fmt.Errorf("commit parked offset: %w", err)
		}
		if r.cfg.Metrics != nil {
			r.cfg.Metrics.IncKafkaDLQParked()
		}
		r.log.Warnf("dlq message parked after %d replays: key=%s park=%s",
			decision.replayCount, string(msg.Key), r.cfg.ParkTopic)
		return dlqPark, nil

	default:
		if err := r.reader.CommitMessages(ctx, msg); err != nil {
			return dlqSkip, fmt.Errorf("commit skipped dlq message: %w", err)
		}
		r.log.Infof("dlq message skipped (not transient): class=%q key=%s offset=%d", decision.class, string(msg.Key), msg.Offset)
		return dlqSkip, nil
	}
}

// wait sleeps for d but returns false when the replayer stops first.
func (r *DLQReplayer) wait(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	case <-r.stopCh:
		return false
	}
}

func (r *DLQReplayer) closeClients() error {
	r.closeOnce.Do(func() {
		var errs []error
		if r.reader != nil {
			if err := r.reader.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if r.sourceWriter != nil {
			if err := r.sourceWriter.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if r.parkWriter != nil {
			if err := r.parkWriter.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		r.closeErr = errors.Join(errs...)
	})
	return r.closeErr
}

type dlqAction int

const (
	dlqSkip dlqAction = iota
	dlqReplay
	dlqPark
)

func (a dlqAction) String() string {
	switch a {
	case dlqReplay:
		return "replay"
	case dlqPark:
		return "park"
	default:
		return "skip"
	}
}

type dlqDecision struct {
	action          dlqAction
	class           string
	replayCount     int
	sourceTopic     string
	sourcePartition int
	sourceOffset    int64
}

// decideDLQMessage is the pure routing rule: only transient failures may be
// replayed; once the replay budget is exhausted the message is parked. Poison
// and unclassified messages stay untouched in the DLQ.
func decideDLQMessage(headers []kafka.Header, maxReplays int) dlqDecision {
	d := dlqDecision{
		action:      dlqSkip,
		class:       headerValue(headers, DLQClassHeader),
		replayCount: headerInt(headers, DLQReplayCountHeader),
		sourceTopic: headerValue(headers, DLQSourceTopicHeader),
	}
	if p, err := strconv.Atoi(headerValue(headers, DLQSourcePartitionHeader)); err == nil {
		d.sourcePartition = p
	}
	if o, err := strconv.ParseInt(headerValue(headers, DLQSourceOffsetHeader), 10, 64); err == nil {
		d.sourceOffset = o
	}
	if d.class != DLQClassTransient {
		return d
	}
	if maxReplays > 0 && d.replayCount >= maxReplays {
		d.action = dlqPark
		return d
	}
	d.action = dlqReplay
	return d
}

// buildReplayMessage restores a DLQ message for its source topic. The key and
// value are untouched; replay count and retry budget are reset so the source
// consumer starts a fresh poison budget.
func buildReplayMessage(msg kafka.Message, sourceTopic string, replayCount int, at time.Time) kafka.Message {
	headers := cloneHeaders(msg.Headers)
	headers = upsertHeader(headers, RetryCountHeader, "0")
	headers = upsertHeader(headers, DLQReplayCountHeader, strconv.Itoa(replayCount))
	headers = upsertHeader(headers, DLQReplayTimeHeader, at.UTC().Format(time.RFC3339))
	headers = upsertHeader(headers, DLQSourceTopicHeader, sourceTopic)
	return kafka.Message{Key: msg.Key, Value: msg.Value, Headers: headers, Time: at}
}

// buildParkMessage adds parking metadata while preserving the original key,
// value and failure context.
func buildParkMessage(msg kafka.Message, replayCount int, at time.Time) kafka.Message {
	headers := cloneHeaders(msg.Headers)
	headers = upsertHeader(headers, DLQReplayCountHeader, strconv.Itoa(replayCount))
	headers = upsertHeader(headers, DLQParkTimeHeader, at.UTC().Format(time.RFC3339))
	headers = upsertHeader(headers, DLQParkReasonHeader, "max replays exceeded")
	return kafka.Message{Key: msg.Key, Value: msg.Value, Headers: headers, Time: at}
}

func headerValue(headers []kafka.Header, key string) string {
	// Later duplicate wins, matching the map conversion used by consumer
	// handlers.
	value := ""
	for _, h := range headers {
		if h.Key == key {
			value = string(h.Value)
		}
	}
	return value
}

func headerInt(headers []kafka.Header, key string) int {
	n, err := strconv.Atoi(headerValue(headers, key))
	if err != nil || n < 0 {
		return 0
	}
	return n
}
