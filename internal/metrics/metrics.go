package metrics

import (
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds Prometheus metrics for Gateway and MsgWorker.
// It is designed to be passed as an optional dependency (nil-safe) so that
// existing tests and callers are not broken.
type Metrics struct {
	registry *prometheus.Registry

	// Gateway connection metrics.
	ActiveConnections prometheus.Gauge
	ConnectionsTotal  prometheus.Counter

	// Gateway publish metrics.
	MessagesPublished prometheus.Counter
	PublishLatency    prometheus.Histogram

	// Gateway push metrics.
	MessagesPushed         prometheus.Counter
	PushLatency            prometheus.Histogram
	GatewayPushDropped     prometheus.Counter
	GatewayStreamDropped   prometheus.Counter
	GatewayControlDropped  prometheus.Counter
	GatewayReceiptDropped  prometheus.Counter
	GatewayShutdownTimeout prometheus.Counter
	// GatewayAdmissionRejected counts WebSocket admissions rejected by reason
	// (total_connections, auth_timeout, device_limit).
	GatewayAdmissionRejected *prometheus.CounterVec
	// GatewayReceiptRateLimited counts ACK/READ_RECEIPT/PULL packets dropped
	// by the per-connection control-packet token bucket.
	GatewayReceiptRateLimited prometheus.Counter

	// MsgWorker consumption metrics.
	MessagesConsumed       prometheus.Counter
	MessagesProcessed      prometheus.Counter
	MessagesDuplicate      prometheus.Counter
	DuplicateReceiptRepair prometheus.Counter
	IdempotencyConflict    prometheus.Counter
	ProcessingLatency      prometheus.Histogram

	// MsgWorker MongoDB metrics.
	MongoOpsTotal *prometheus.CounterVec

	// MsgWorker push metrics.
	PushAttemptsTotal  prometheus.Counter
	PushFailedTotal    prometheus.Counter
	PushRetryTotal     prometheus.Counter
	PushDroppedTotal   prometheus.Counter
	GrpcPushLatency    prometheus.Histogram
	PushBatchTotal     prometheus.Counter
	PushBatchSize      prometheus.Histogram
	PushBatchFallbacks prometheus.Counter
	PushLaneTotal      prometheus.Counter
	PushLaneUsers      prometheus.Histogram
	PushLaneLatency    prometheus.Histogram
	PushLaneFailures   prometheus.Counter

	// Kafka lag and conversation coalescing.
	KafkaLag              prometheus.Gauge
	KafkaPartitionLag     *prometheus.GaugeVec
	KafkaConsumerReady    prometheus.Gauge
	KafkaLagLastSuccess   prometheus.Gauge
	KafkaLagLookupErrors  prometheus.Counter
	KafkaFetchErrors      prometheus.Counter
	KafkaCommitFailures   prometheus.Counter
	KafkaDLQWriteFailures prometheus.Counter
	LastFetchAge          prometheus.Gauge
	LastProcessedAge      prometheus.Gauge
	LastCommitAge         prometheus.Gauge
	InflightMessages      prometheus.Gauge
	OldestInflightAge     prometheus.Gauge
	CommitPending         prometheus.Gauge
	KafkaTransientRetry   prometheus.Counter
	KafkaDLQTotal         *prometheus.CounterVec
	KafkaDLQReplays       prometheus.Counter
	KafkaDLQParked        prometheus.Counter
	ConversationPending   prometheus.Gauge
	ConversationDropped   prometheus.Counter
	ConversationFlushed   prometheus.Counter
	ConversationFlushLat  prometheus.Histogram

	// Agent outbox metrics.
	AgentOutboxPending       prometheus.Gauge
	AgentOutboxFailed        prometheus.Gauge
	AgentOutboxOldestAge     prometheus.Gauge
	AgentOutboxPublishFailed prometheus.Counter
	AgentOutboxDuplicate     prometheus.Counter
	AgentOutboxClaimLatency  prometheus.Histogram
	AgentOutboxPublishAge    prometheus.Histogram

	// Optional Meilisearch index outbox metrics.
	SearchIndexPending   prometheus.Gauge
	SearchIndexFailed    prometheus.Gauge
	SearchIndexOldestAge prometheus.Gauge
	SearchIndexOpsFailed prometheus.Counter

	// Agent approval decision latency (gateway-side).
	AgentApprovalWait prometheus.Histogram
}

// NewMetrics creates a new Metrics instance with a dedicated registry.
func NewMetrics() *Metrics {
	registry := prometheus.NewRegistry()

	m := &Metrics{
		registry: registry,
		ActiveConnections: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "active_connections",
			Help:      "Number of active WebSocket connections.",
		}),
		ConnectionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "connections_total",
			Help:      "Total number of WebSocket connections accepted.",
		}),
		MessagesPublished: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "messages_published_total",
			Help:      "Total number of messages published by clients.",
		}),
		PublishLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "publish_latency_seconds",
			Help:      "Latency of client publish to Kafka ACK.",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 16),
		}),
		MessagesPushed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "messages_pushed_total",
			Help:      "Total number of messages pushed to online users.",
		}),
		PushLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "push_latency_seconds",
			Help:      "Latency of pushing a message to online users.",
			Buckets:   prometheus.ExponentialBuckets(0.0001, 2, 16),
		}),
		GatewayPushDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "push_dropped_total",
			Help:      "Push frames dropped because a slow connection's send queue was full.",
		}),
		GatewayStreamDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "stream_dropped_total",
			Help:      "Transient stream frames (agent run batches/bot stream events) dropped because a slow connection's stream queue was full.",
		}),
		GatewayControlDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "control_dropped_total",
			Help:      "Control frames (ACK/auth/heartbeat/receipts) dropped because a slow connection's control queue was full.",
		}),
		GatewayReceiptDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "receipt_dropped_total",
			Help:      "Inbound ACK/read-receipt tasks dropped because the receipt worker pool was full.",
		}),
		GatewayShutdownTimeout: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "shutdown_timeout_total",
			Help:      "WebSocket drain grace periods that expired before every handler exited.",
		}),
		GatewayAdmissionRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "admission_rejected_total",
			Help:      "WebSocket connection admissions rejected by reason.",
		}, []string{"reason"}),
		GatewayReceiptRateLimited: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "gateway",
			Name:      "receipt_rate_limited_total",
			Help:      "Inbound ACK/read-receipt/pull packets dropped by the per-connection control rate limit.",
		}),
		MessagesConsumed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "messages_consumed_total",
			Help:      "Total number of messages consumed from Kafka.",
		}),
		MessagesProcessed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "messages_processed_total",
			Help:      "Total number of messages successfully processed.",
		}),
		MessagesDuplicate: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "messages_duplicate_total",
			Help:      "Total number of duplicate messages ignored.",
		}),
		DuplicateReceiptRepair: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "duplicate_receipt_repair_total",
			Help:      "Canonical send receipts re-emitted for duplicate client message IDs.",
		}),
		IdempotencyConflict: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "idempotency_conflict_total",
			Help:      "Client message IDs reused with a different payload.",
		}),
		ProcessingLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "processing_latency_seconds",
			Help:      "Latency of processing a Kafka message end-to-end.",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 16),
		}),
		MongoOpsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "mongo_ops_total",
			Help:      "Total number of MongoDB operations by collection and operation.",
		}, []string{"collection", "op"}),
		PushAttemptsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_attempts_total",
			Help:      "Total number of push attempts to online users.",
		}),
		PushFailedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_failed_total",
			Help:      "Total number of failed push attempts.",
		}),
		PushRetryTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_retry_total",
			Help:      "Total number of push retries scheduled.",
		}),
		PushDroppedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_dropped_total",
			Help:      "Push frames dropped because a slow connection or fan-out bucket was full.",
		}),
		KafkaLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_lag",
			Help:      "Committed consumer-group lag (log-end offset minus committed offset). Every replica reports the whole group; aggregate with max().",
		}),
		KafkaPartitionLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_partition_lag",
			Help:      "Committed consumer-group lag per partition, read from the broker.",
		}, []string{"partition"}),
		KafkaConsumerReady: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "consumer_ready",
			Help:      "1 when the msgworker Kafka consumer has joined or fetched, 0 before that.",
		}),
		KafkaLagLastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_lag_last_success_age_seconds",
			Help:      "Age of the last successful broker-side consumer-group lag lookup.",
		}),
		KafkaLagLookupErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_lag_lookup_errors_total",
			Help:      "Failed broker-side consumer-group lag lookups.",
		}),
		KafkaFetchErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_fetch_errors_total",
			Help:      "FetchMessage errors that were retried (excluding shutdown).",
		}),
		KafkaCommitFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_commit_failures_total",
			Help:      "CommitMessages attempts that failed and will be retried.",
		}),
		KafkaDLQWriteFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_dlq_write_failures_total",
			Help:      "DLQ write attempts that failed and will be retried.",
		}),
		LastFetchAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "last_fetch_age_seconds",
			Help:      "Age of the last successful Kafka fetch.",
		}),
		LastProcessedAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "last_processed_age_seconds",
			Help:      "Age of the last terminal message completion (success or safe DLQ).",
		}),
		LastCommitAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "last_commit_age_seconds",
			Help:      "Age of the last successful Kafka offset commit.",
		}),
		InflightMessages: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "inflight_messages",
			Help:      "Messages dispatched to the keyed worker pool but not yet terminal.",
		}),
		OldestInflightAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "oldest_inflight_age_seconds",
			Help:      "Age of the oldest dispatched message that has not reached a terminal state.",
		}),
		CommitPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "commit_pending",
			Help:      "Completed messages whose offsets are not yet committed.",
		}),
		KafkaTransientRetry: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_transient_retry_total",
			Help:      "Handler retries caused by transient dependency errors.",
		}),
		KafkaDLQTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_dlq_total",
			Help:      "Messages moved to a dead-letter topic by failure class.",
		}, []string{"class"}),
		KafkaDLQReplays: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_dlq_replay_total",
			Help:      "DLQ messages republished to their source topic.",
		}),
		KafkaDLQParked: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "kafka_dlq_parked_total",
			Help:      "DLQ messages parked after exceeding the replay limit.",
		}),
		ConversationPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "conversation_pending_topics",
			Help:      "Topics waiting in the conversation-summary coalescer.",
		}),
		ConversationDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "conversation_updates_dropped_total",
			Help:      "Conversation summary updates dropped because the coalescer was full.",
		}),
		ConversationFlushed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "conversation_updates_flushed_total",
			Help:      "Conversation summary rows flushed to PostgreSQL.",
		}),
		ConversationFlushLat: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "conversation_flush_seconds",
			Help:      "Latency of a coalesced conversation summary flush.",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 14),
		}),
		GrpcPushLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "grpc_push_latency_seconds",
			Help:      "Latency of gRPC push from msgworker to gateway.",
			Buckets:   prometheus.ExponentialBuckets(0.0001, 2, 16),
		}),
		PushBatchTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_batch_total",
			Help:      "Internal batch-push RPCs attempted by msgworker.",
		}),
		PushBatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_batch_size",
			Help:      "Number of messages carried by one internal batch-push RPC.",
			Buckets:   []float64{1, 2, 4, 8, 16, 32, 64},
		}),
		PushBatchFallbacks: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_batch_fallbacks_total",
			Help:      "Batch-push attempts that fell back to per-message delivery.",
		}),
		PushLaneTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_lane_total",
			Help:      "Ordered group delivery lanes executed.",
		}),
		PushLaneUsers: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_lane_users",
			Help:      "Recipients carried by one ordered group delivery lane.",
			Buckets:   []float64{1, 8, 32, 64, 128, 256, 512, 1024, 4096},
		}),
		PushLaneLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_lane_seconds",
			Help:      "Latency of one ordered group delivery lane RPC.",
			Buckets:   prometheus.ExponentialBuckets(0.0001, 2, 16),
		}),
		PushLaneFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka",
			Subsystem: "msgworker",
			Name:      "push_lane_failures_total",
			Help:      "Ordered group delivery lanes that failed.",
		}),
		AgentOutboxPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent_outbox", Name: "pending",
			Help: "Agent trigger outbox rows waiting to be published.",
		}),
		AgentOutboxFailed: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent_outbox", Name: "failed",
			Help: "Agent trigger outbox rows parked as failed.",
		}),
		AgentOutboxOldestAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent_outbox", Name: "oldest_pending_age_seconds",
			Help: "Age of the oldest unpublished agent trigger event.",
		}),
		AgentOutboxPublishFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent_outbox", Name: "publish_failures_total",
			Help: "Total failed agent outbox publish attempts.",
		}),
		AgentOutboxDuplicate: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent_outbox", Name: "duplicate_events_total",
			Help: "Agent trigger events rejected as duplicates by event_id.",
		}),
		AgentOutboxClaimLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent_outbox", Name: "claim_latency_seconds",
			Help: "Time spent claiming one due agent outbox row.", Buckets: prometheus.ExponentialBuckets(0.0001, 2, 14),
		}),
		AgentOutboxPublishAge: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent_outbox", Name: "publish_age_seconds",
			Help:    "Age from agent trigger outbox row creation to successful Kafka publish.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 16),
		}),
		SearchIndexPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "search_index", Name: "pending",
			Help: "Search index tasks waiting to be applied.",
		}),
		SearchIndexFailed: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "search_index", Name: "failed",
			Help: "Search index tasks parked as failed.",
		}),
		SearchIndexOldestAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "search_index", Name: "oldest_pending_age_seconds",
			Help: "Age of the oldest unpublished search index task.",
		}),
		SearchIndexOpsFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "search_index", Name: "apply_failures_total",
			Help: "Failed search index apply attempts.",
		}),
		AgentApprovalWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "approval_wait_seconds",
			Help: "Time from approval creation to decision.", Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}),
	}

	registry.MustRegister(
		m.ActiveConnections,
		m.ConnectionsTotal,
		m.MessagesPublished,
		m.PublishLatency,
		m.MessagesPushed,
		m.PushLatency,
		m.GatewayPushDropped,
		m.GatewayStreamDropped,
		m.GatewayControlDropped,
		m.GatewayReceiptDropped,
		m.GatewayShutdownTimeout,
		m.GatewayAdmissionRejected,
		m.GatewayReceiptRateLimited,
		m.MessagesConsumed,
		m.MessagesProcessed,
		m.MessagesDuplicate,
		m.DuplicateReceiptRepair,
		m.IdempotencyConflict,
		m.ProcessingLatency,
		m.MongoOpsTotal,
		m.PushAttemptsTotal,
		m.PushFailedTotal,
		m.PushRetryTotal,
		m.PushDroppedTotal,
		m.GrpcPushLatency,
		m.PushBatchTotal,
		m.PushBatchSize,
		m.PushBatchFallbacks,
		m.PushLaneTotal,
		m.PushLaneUsers,
		m.PushLaneLatency,
		m.PushLaneFailures,
		m.KafkaLag,
		m.KafkaPartitionLag,
		m.KafkaConsumerReady,
		m.KafkaLagLastSuccess,
		m.KafkaLagLookupErrors,
		m.KafkaFetchErrors,
		m.KafkaCommitFailures,
		m.KafkaDLQWriteFailures,
		m.LastFetchAge,
		m.LastProcessedAge,
		m.LastCommitAge,
		m.InflightMessages,
		m.OldestInflightAge,
		m.CommitPending,
		m.KafkaTransientRetry,
		m.KafkaDLQTotal,
		m.KafkaDLQReplays,
		m.KafkaDLQParked,
		m.ConversationPending,
		m.ConversationDropped,
		m.ConversationFlushed,
		m.ConversationFlushLat,
		m.AgentOutboxPending,
		m.AgentOutboxFailed,
		m.AgentOutboxOldestAge,
		m.AgentOutboxPublishFailed,
		m.AgentOutboxDuplicate,
		m.AgentOutboxClaimLatency,
		m.AgentOutboxPublishAge,
		m.SearchIndexPending,
		m.SearchIndexFailed,
		m.SearchIndexOldestAge,
		m.SearchIndexOpsFailed,
		m.AgentApprovalWait,
	)

	return m
}

// Handler returns an HTTP handler that exposes Prometheus metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// Registry exposes the process-local registry for optional collectors such as
// SQL pool stats. Keep business code using the named metrics fields instead.
func (m *Metrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.registry
}

// IncConnectionsTotal increments the total connections counter if metrics is non-nil.
func (m *Metrics) IncConnectionsTotal() {
	if m != nil && m.ConnectionsTotal != nil {
		m.ConnectionsTotal.Inc()
	}
}

// SetActiveConnections sets the active connections gauge if metrics is non-nil.
func (m *Metrics) SetActiveConnections(v float64) {
	if m != nil && m.ActiveConnections != nil {
		m.ActiveConnections.Set(v)
	}
}

// AddActiveConnections adds delta to the active connections gauge if metrics is non-nil.
func (m *Metrics) AddActiveConnections(v float64) {
	if m != nil && m.ActiveConnections != nil {
		m.ActiveConnections.Add(v)
	}
}

// ObservePublishLatency observes publish latency if metrics is non-nil.
func (m *Metrics) ObservePublishLatency(v float64) {
	if m != nil && m.PublishLatency != nil {
		m.PublishLatency.Observe(v)
	}
}

// IncMessagesPublished increments the published messages counter if metrics is non-nil.
func (m *Metrics) IncMessagesPublished() {
	if m != nil && m.MessagesPublished != nil {
		m.MessagesPublished.Inc()
	}
}

// ObservePushLatency observes push latency if metrics is non-nil.
func (m *Metrics) ObservePushLatency(v float64) {
	if m != nil && m.PushLatency != nil {
		m.PushLatency.Observe(v)
	}
}

// IncMessagesPushed increments the pushed messages counter if metrics is non-nil.
func (m *Metrics) IncMessagesPushed() {
	if m != nil && m.MessagesPushed != nil {
		m.MessagesPushed.Inc()
	}
}

// AddMessagesPushed adds delta to the pushed messages counter if metrics is non-nil.
func (m *Metrics) AddMessagesPushed(v float64) {
	if m != nil && m.MessagesPushed != nil {
		m.MessagesPushed.Add(v)
	}
}

// IncMessagesConsumed increments the consumed messages counter if metrics is non-nil.
func (m *Metrics) IncMessagesConsumed() {
	if m != nil && m.MessagesConsumed != nil {
		m.MessagesConsumed.Inc()
	}
}

// IncMessagesProcessed increments the processed messages counter if metrics is non-nil.
func (m *Metrics) IncMessagesProcessed() {
	if m != nil && m.MessagesProcessed != nil {
		m.MessagesProcessed.Inc()
	}
}

// IncMessagesDuplicate increments the duplicate messages counter if metrics is non-nil.
func (m *Metrics) IncMessagesDuplicate() {
	if m != nil && m.MessagesDuplicate != nil {
		m.MessagesDuplicate.Inc()
	}
}

// ObserveProcessingLatency observes message processing latency if metrics is non-nil.
func (m *Metrics) ObserveProcessingLatency(v float64) {
	if m != nil && m.ProcessingLatency != nil {
		m.ProcessingLatency.Observe(v)
	}
}

// IncMongoOps increments the MongoDB operations counter if metrics is non-nil.
func (m *Metrics) IncMongoOps(collection, op string) {
	if m != nil && m.MongoOpsTotal != nil {
		m.MongoOpsTotal.WithLabelValues(collection, op).Inc()
	}
}

// IncPushAttempts increments the push attempts counter if metrics is non-nil.
func (m *Metrics) IncPushAttempts() {
	if m != nil && m.PushAttemptsTotal != nil {
		m.PushAttemptsTotal.Inc()
	}
}

// IncPushBatch increments the internal batch-push attempt counter.
func (m *Metrics) IncPushBatch() {
	if m != nil && m.PushBatchTotal != nil {
		m.PushBatchTotal.Inc()
	}
}

// ObservePushBatchSize records the message count of one batch-push RPC.
func (m *Metrics) ObservePushBatchSize(v float64) {
	if m != nil && m.PushBatchSize != nil {
		m.PushBatchSize.Observe(v)
	}
}

// IncPushBatchFallback counts a batch that fell back to per-message delivery.
func (m *Metrics) IncPushBatchFallback() {
	if m != nil && m.PushBatchFallbacks != nil {
		m.PushBatchFallbacks.Inc()
	}
}

// ObserveGroupPushLane records one ordered group delivery lane.
func (m *Metrics) ObserveGroupPushLane(users int, seconds float64) {
	if m == nil {
		return
	}
	if m.PushLaneTotal != nil {
		m.PushLaneTotal.Inc()
	}
	if m.PushLaneUsers != nil {
		m.PushLaneUsers.Observe(float64(users))
	}
	if m.PushLaneLatency != nil {
		m.PushLaneLatency.Observe(seconds)
	}
}

// IncGroupPushLaneFailure counts a failed ordered group delivery lane.
func (m *Metrics) IncGroupPushLaneFailure() {
	if m != nil && m.PushLaneFailures != nil {
		m.PushLaneFailures.Inc()
	}
}

// IncPushFailed increments the push failed counter if metrics is non-nil.
func (m *Metrics) IncPushFailed() {
	if m != nil && m.PushFailedTotal != nil {
		m.PushFailedTotal.Inc()
	}
}

// IncPushRetry increments the push retry counter if metrics is non-nil.
func (m *Metrics) IncPushRetry() {
	if m != nil && m.PushRetryTotal != nil {
		m.PushRetryTotal.Inc()
	}
}

// IncGatewayPushDropped counts a notification dropped by a slow WebSocket
// connection at the gateway.
func (m *Metrics) IncGatewayPushDropped() {
	if m != nil && m.GatewayPushDropped != nil {
		m.GatewayPushDropped.Inc()
	}
}

// AddGatewayPushDropped counts the logical messages dropped with one notify
// frame. A CMD_NOTIFY_BATCH frame can carry several messages.
func (m *Metrics) AddGatewayPushDropped(v float64) {
	if m != nil && m.GatewayPushDropped != nil {
		m.GatewayPushDropped.Add(v)
	}
}

// IncGatewayStreamDropped counts a transient stream frame dropped because a
// slow connection's stream lane was full. Stream delivery is lossy by design.
func (m *Metrics) IncGatewayStreamDropped() {
	if m != nil && m.GatewayStreamDropped != nil {
		m.GatewayStreamDropped.Inc()
	}
}

// IncGatewayReceiptDropped counts an inbound receipt task dropped because the
// bounded receipt worker pool was full.
func (m *Metrics) IncGatewayReceiptDropped() {
	if m != nil && m.GatewayReceiptDropped != nil {
		m.GatewayReceiptDropped.Inc()
	}
}

// IncGatewayControlDropped counts a control frame dropped because a slow
// connection's control lane was full. Control frames stay non-blocking so a
// stalled socket cannot serialize the gateway's read paths.
func (m *Metrics) IncGatewayControlDropped() {
	if m != nil && m.GatewayControlDropped != nil {
		m.GatewayControlDropped.Inc()
	}
}

// IncPushDropped counts a push frame dropped by msgworker backpressure.
func (m *Metrics) IncPushDropped() {
	if m != nil && m.PushDroppedTotal != nil {
		m.PushDroppedTotal.Inc()
	}
}

// SetKafkaLag updates the consumer lag gauge.
func (m *Metrics) SetKafkaLag(lag int64) {
	if m != nil && m.KafkaLag != nil {
		m.KafkaLag.Set(float64(lag))
	}
}

// ConsumerProgress is the cheap per-process progress snapshot published by the
// msgworker Kafka consumer. Ages are seconds since the corresponding event.
type ConsumerProgress struct {
	Ready                    bool
	LastFetchAgeSeconds      float64
	LastProcessedAgeSeconds  float64
	LastCommitAgeSeconds     float64
	LagLastSuccessAgeSeconds float64
	InflightMessages         int64
	OldestInflightAgeSeconds float64
	CommitPending            int64
}

// SetKafkaConsumerProgress publishes fetch/commit/dispatcher progress gauges.
func (m *Metrics) SetKafkaConsumerProgress(p ConsumerProgress) {
	if m == nil {
		return
	}
	if m.KafkaConsumerReady != nil {
		if p.Ready {
			m.KafkaConsumerReady.Set(1)
		} else {
			m.KafkaConsumerReady.Set(0)
		}
	}
	if m.LastFetchAge != nil {
		m.LastFetchAge.Set(p.LastFetchAgeSeconds)
	}
	if m.LastProcessedAge != nil {
		m.LastProcessedAge.Set(p.LastProcessedAgeSeconds)
	}
	if m.LastCommitAge != nil {
		m.LastCommitAge.Set(p.LastCommitAgeSeconds)
	}
	if m.KafkaLagLastSuccess != nil {
		m.KafkaLagLastSuccess.Set(p.LagLastSuccessAgeSeconds)
	}
	if m.InflightMessages != nil {
		m.InflightMessages.Set(float64(p.InflightMessages))
	}
	if m.OldestInflightAge != nil {
		m.OldestInflightAge.Set(p.OldestInflightAgeSeconds)
	}
	if m.CommitPending != nil {
		m.CommitPending.Set(float64(p.CommitPending))
	}
}

// SetKafkaPartitionLag publishes the committed lag for one partition.
func (m *Metrics) SetKafkaPartitionLag(partition int, lag int64) {
	if m != nil && m.KafkaPartitionLag != nil {
		m.KafkaPartitionLag.WithLabelValues(strconv.Itoa(partition)).Set(float64(lag))
	}
}

// ResetKafkaPartitionLag drops stale partition labels before a fresh snapshot.
func (m *Metrics) ResetKafkaPartitionLag() {
	if m != nil && m.KafkaPartitionLag != nil {
		m.KafkaPartitionLag.Reset()
	}
}

// IncKafkaLagLookupError counts a failed broker-side lag lookup.
func (m *Metrics) IncKafkaLagLookupError() {
	if m != nil && m.KafkaLagLookupErrors != nil {
		m.KafkaLagLookupErrors.Inc()
	}
}

// IncKafkaFetchError counts a FetchMessage error that was retried.
func (m *Metrics) IncKafkaFetchError() {
	if m != nil && m.KafkaFetchErrors != nil {
		m.KafkaFetchErrors.Inc()
	}
}

// IncKafkaCommitFailure counts a failed offset commit attempt.
func (m *Metrics) IncKafkaCommitFailure() {
	if m != nil && m.KafkaCommitFailures != nil {
		m.KafkaCommitFailures.Inc()
	}
}

// IncKafkaDLQWriteFailure counts a failed DLQ write attempt.
func (m *Metrics) IncKafkaDLQWriteFailure() {
	if m != nil && m.KafkaDLQWriteFailures != nil {
		m.KafkaDLQWriteFailures.Inc()
	}
}

// SetConversationPending updates the conversation coalescer queue depth.
func (m *Metrics) SetConversationPending(n int) {
	if m != nil && m.ConversationPending != nil {
		m.ConversationPending.Set(float64(n))
	}
}

// IncConversationDropped counts a dropped summary update.
func (m *Metrics) IncConversationDropped() {
	if m != nil && m.ConversationDropped != nil {
		m.ConversationDropped.Inc()
	}
}

// ObserveConversationFlush records a coalesced flush.
func (m *Metrics) ObserveConversationFlush(rows int, seconds float64) {
	if m == nil {
		return
	}
	if m.ConversationFlushed != nil {
		m.ConversationFlushed.Add(float64(rows))
	}
	if m.ConversationFlushLat != nil {
		m.ConversationFlushLat.Observe(seconds)
	}
}

// ObserveGrpcPushLatency observes gRPC push latency if metrics is non-nil.
func (m *Metrics) ObserveGrpcPushLatency(v float64) {
	if m != nil && m.GrpcPushLatency != nil {
		m.GrpcPushLatency.Observe(v)
	}
}

// SetAgentOutboxStats updates the outbox depth/age gauges if metrics is non-nil.
func (m *Metrics) SetAgentOutboxStats(pending, failed int64, oldestAgeSeconds float64) {
	if m == nil {
		return
	}
	m.AgentOutboxPending.Set(float64(pending))
	m.AgentOutboxFailed.Set(float64(failed))
	m.AgentOutboxOldestAge.Set(oldestAgeSeconds)
}

// IncAgentOutboxPublishFailure increments the outbox publish failure counter.
func (m *Metrics) IncAgentOutboxPublishFailure() {
	if m != nil {
		m.AgentOutboxPublishFailed.Inc()
	}
}

// ObserveAgentApprovalWait records approval decision latency.
func (m *Metrics) ObserveAgentApprovalWait(seconds float64) {
	if m != nil {
		m.AgentApprovalWait.Observe(seconds)
	}
}

// SetSearchIndexStats updates the search-index outbox gauges.
func (m *Metrics) SetSearchIndexStats(pending, failed int64, oldestAgeSeconds float64) {
	if m == nil {
		return
	}
	m.SearchIndexPending.Set(float64(pending))
	m.SearchIndexFailed.Set(float64(failed))
	m.SearchIndexOldestAge.Set(oldestAgeSeconds)
}

// IncSearchIndexApplyFailure increments the search-index apply failure counter.
func (m *Metrics) IncSearchIndexApplyFailure() {
	if m != nil {
		m.SearchIndexOpsFailed.Inc()
	}
}

// IncAgentOutboxDuplicate increments the duplicate-event counter. A duplicate
// means the message+outbox transaction rolled back idempotently; it is not an
// error but a high rate usually indicates an upstream replay loop.
func (m *Metrics) IncAgentOutboxDuplicate() {
	if m != nil {
		m.AgentOutboxDuplicate.Inc()
	}
}

// ObserveAgentOutboxClaim records one outbox claim latency.
func (m *Metrics) ObserveAgentOutboxClaim(seconds float64) {
	if m != nil && m.AgentOutboxClaimLatency != nil {
		m.AgentOutboxClaimLatency.Observe(seconds)
	}
}

// ObserveAgentOutboxPublishAge records the created_at to Kafka-publish delay of
// one agent trigger outbox row.
func (m *Metrics) ObserveAgentOutboxPublishAge(seconds float64) {
	if m != nil && m.AgentOutboxPublishAge != nil {
		m.AgentOutboxPublishAge.Observe(seconds)
	}
}

// IncKafkaTransientRetry counts a handler retry caused by a dependency outage.
func (m *Metrics) IncKafkaTransientRetry() {
	if m != nil && m.KafkaTransientRetry != nil {
		m.KafkaTransientRetry.Inc()
	}
}

// IncKafkaDLQ counts a message moved to the DLQ by failure class.
func (m *Metrics) IncKafkaDLQ(class string) {
	if m != nil && m.KafkaDLQTotal != nil {
		m.KafkaDLQTotal.WithLabelValues(class).Inc()
	}
}

// IncKafkaDLQReplay counts one DLQ message republished.
func (m *Metrics) IncKafkaDLQReplay() {
	if m != nil && m.KafkaDLQReplays != nil {
		m.KafkaDLQReplays.Inc()
	}
}

// IncKafkaDLQParked counts one DLQ message parked after max replays.
func (m *Metrics) IncKafkaDLQParked() {
	if m != nil && m.KafkaDLQParked != nil {
		m.KafkaDLQParked.Inc()
	}
}

// IncDuplicateReceiptRepair counts a canonical receipt re-emitted for a
// duplicate client message ID.
func (m *Metrics) IncDuplicateReceiptRepair() {
	if m != nil && m.DuplicateReceiptRepair != nil {
		m.DuplicateReceiptRepair.Inc()
	}
}

// IncIdempotencyConflict counts a client message ID reused with different data.
func (m *Metrics) IncIdempotencyConflict() {
	if m != nil && m.IdempotencyConflict != nil {
		m.IdempotencyConflict.Inc()
	}
}

// IncGatewayShutdownTimeout counts a WebSocket drain that hit its deadline.
func (m *Metrics) IncGatewayShutdownTimeout() {
	if m != nil && m.GatewayShutdownTimeout != nil {
		m.GatewayShutdownTimeout.Inc()
	}
}

// IncGatewayAdmissionRejected counts a rejected WebSocket admission by reason.
func (m *Metrics) IncGatewayAdmissionRejected(reason string) {
	if m != nil && m.GatewayAdmissionRejected != nil {
		m.GatewayAdmissionRejected.WithLabelValues(reason).Inc()
	}
}

// IncGatewayReceiptRateLimited counts an inbound control packet dropped by the
// per-connection ACK/read-receipt/pull rate limit.
func (m *Metrics) IncGatewayReceiptRateLimited() {
	if m != nil && m.GatewayReceiptRateLimited != nil {
		m.GatewayReceiptRateLimited.Inc()
	}
}
