// Package metrics holds the Prometheus collectors for the agent worker.
// Names follow the nonoka_<subsystem>_<name> style used by the gateway.
package metrics

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	Registry *prometheus.Registry

	RunsTotal              *prometheus.CounterVec
	RunDuration            *prometheus.HistogramVec
	SweepsTotal            prometheus.Counter
	SweepDuration          prometheus.Histogram
	StaleRunsRequeuedTotal prometheus.Counter
	StaleRunsFailedTotal   prometheus.Counter
	QueueDepth             prometheus.Gauge
	ApprovalsTotal         *prometheus.CounterVec
	DispatchTotal          *prometheus.CounterVec
	DispatchEventAge       *prometheus.HistogramVec
	ToolCallsTotal         *prometheus.CounterVec
	ToolDuration           *prometheus.HistogramVec
	ModelTokensTotal       *prometheus.CounterVec
	EstimatedCostUSD       *prometheus.CounterVec
	ApprovalWait           prometheus.Histogram
	StreamEventsTotal      *prometheus.CounterVec
	QueueQueued            prometheus.Gauge
	QueueOldestAge         prometheus.Gauge
	QueueDepthByClass      *prometheus.GaugeVec
	QueueOldestByClass     *prometheus.GaugeVec
	QueueWait              *prometheus.HistogramVec
	ActiveRuns             *prometheus.GaugeVec
	WorkerUtilization      *prometheus.GaugeVec
	PoolWorkers            *prometheus.GaugeVec
	AgentRunning           *prometheus.GaugeVec
	ScheduleHeads          *prometheus.GaugeVec
	StarvationTotal        *prometheus.CounterVec
	RunFailuresTotal       *prometheus.CounterVec
	MCPServerUp            *prometheus.GaugeVec
	MCPInflight            *prometheus.GaugeVec
	MCPCallsTotal          *prometheus.CounterVec
	MCPCallDuration        *prometheus.HistogramVec
	MCPCircuitOpen         *prometheus.GaugeVec
	ClaimBatchSize         *prometheus.HistogramVec
	ClaimBatchDuration     *prometheus.HistogramVec
	ProviderRequestsTotal  *prometheus.CounterVec
	ProviderRetriesTotal   *prometheus.CounterVec
	ProviderLatency        *prometheus.HistogramVec
	ProviderInflight       *prometheus.GaugeVec
	ProviderAcquireWait    *prometheus.HistogramVec
	ProviderCircuitOpen    *prometheus.GaugeVec
	RateLimitRejectedTotal *prometheus.CounterVec

	UsageBufferPending     prometheus.Gauge
	UsageBufferFlushBatch  prometheus.Histogram
	UsageBufferFlushDur    prometheus.Histogram
	UsageBufferFlushErrors prometheus.Counter
	UsageBufferOverflow    prometheus.Counter

	RuntimeCacheHits      *prometheus.CounterVec
	RuntimeCacheMisses    *prometheus.CounterVec
	RuntimeCacheEntries   prometheus.Gauge
	RuntimeCacheEvictions prometheus.Counter
	RuntimeCacheInvalid   *prometheus.CounterVec

	MaintenanceLeader      *prometheus.GaugeVec
	MaintenanceDuration    *prometheus.HistogramVec
	MaintenanceLastSuccess *prometheus.GaugeVec
	MaintenanceErrors      *prometheus.CounterVec
	RetentionDeletedTotal  *prometheus.CounterVec
}

func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		RunsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "runs_total",
			Help: "Total number of queued agent runs executed.",
		}, []string{"class", "result"}),
		RunDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "run_duration_seconds",
			Help: "Duration of executing a queued agent run.", Buckets: prometheus.ExponentialBuckets(0.1, 2, 12),
		}, []string{"class"}),
		SweepsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "sweeps_total",
			Help: "Total number of sweeper passes.",
		}),
		SweepDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "sweep_duration_seconds",
			Help: "Duration of a sweep pass.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 12),
		}),
		StaleRunsRequeuedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "stale_runs_requeued_total",
			Help: "Total number of stale runs requeued by the sweeper.",
		}),
		StaleRunsFailedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "stale_runs_failed_total",
			Help: "Total number of stale runs marked failed by the sweeper.",
		}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "queue_depth",
			Help: "Number of queued runs returned by the last replay poll.",
		}),
		ApprovalsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "approvals_total",
			Help: "Approval lifecycle transitions observed by the worker.",
		}, []string{"status"}),
		DispatchTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "dispatch_total",
			Help: "Dispatched agent-trigger events.",
		}, []string{"result"}),
		DispatchEventAge: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "dispatch_event_age_seconds",
			Help:    "Age from the IM message timestamp to agent run creation, including IM dispatch and outbox relay delay.",
			Buckets: prometheus.ExponentialBuckets(0.01, 2, 16),
		}, []string{"class"}),
		ToolCallsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "tool_calls_total",
			Help: "Agent tool calls by tool and terminal status.",
		}, []string{"tool", "status"}),
		ToolDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "tool_duration_seconds",
			Help: "Agent tool execution duration.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
		}, []string{"tool", "status"}),
		ModelTokensTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "tokens_total",
			Help: "Model tokens consumed by agent and model.",
		}, []string{"agent_id", "model", "direction"}),
		EstimatedCostUSD: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "estimated_cost_usd_total",
			Help: "Estimated model cost by agent and model.",
		}, []string{"agent_id", "model"}),
		ApprovalWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "approval_wait_seconds",
			Help: "Time from approval creation to decision or expiry.", Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}),
		StreamEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "stream_events_total",
			Help: "Transient agent run stream events.",
		}, []string{"type"}),
		QueueQueued: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "queue_queued",
			Help: "Queued agent runs waiting for a worker.",
		}),
		QueueOldestAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "queue_oldest_age_seconds",
			Help: "Age of the oldest queued agent run.",
		}),
		QueueDepthByClass: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "queue_depth_by_class",
			Help: "Queued agent runs waiting for a worker by run class.",
		}, []string{"class"}),
		QueueOldestByClass: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "queue_oldest_age_seconds_by_class",
			Help: "Age of the oldest queued agent run by run class.",
		}, []string{"class"}),
		QueueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "queue_wait_seconds",
			Help: "Queue wait from enqueue to claim by run class.", Buckets: prometheus.ExponentialBuckets(0.01, 2, 14),
		}, []string{"class"}),
		ActiveRuns: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "active_runs",
			Help: "Runs currently executing in this process by class.",
		}, []string{"class"}),
		WorkerUtilization: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "worker_utilization",
			Help: "Fraction of execution workers currently running a run by class.",
		}, []string{"class"}),
		PoolWorkers: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "workers",
			Help: "Configured execution workers by class.",
		}, []string{"class"}),
		AgentRunning: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "agent_running",
			Help: "Runs currently executing in this process by agent.",
		}, []string{"agent_id"}),
		ScheduleHeads: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "schedule_heads",
			Help: "Non-empty per-agent virtual queues by run class.",
		}, []string{"class"}),
		StarvationTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "starvation_total",
			Help: "Runs whose enqueue-to-claim wait exceeded the starvation threshold.",
		}, []string{"class"}),
		RunFailuresTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "run_failures_total",
			Help: "Terminal agent failures by class and code.",
		}, []string{"class", "code"}),
		MCPServerUp: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "mcp_server_up",
			Help: "MCP server health (1 healthy, 0 unhealthy/needs_auth).",
		}, []string{"server"}),
		MCPInflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "mcp_inflight_calls",
			Help: "In-flight MCP tool calls by server.",
		}, []string{"server"}),
		MCPCallsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "mcp_calls_total",
			Help: "MCP tool calls by server and terminal status.",
		}, []string{"server", "status"}),
		MCPCallDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "mcp_call_duration_seconds",
			Help: "MCP tool call duration by server.", Buckets: prometheus.ExponentialBuckets(0.01, 2, 12),
		}, []string{"server"}),
		MCPCircuitOpen: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "mcp_circuit_open",
			Help: "Per-server MCP circuit breaker state (1 open, 0 closed).",
		}, []string{"server"}),
		ClaimBatchSize: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "claim_batch_size",
			Help: "Number of runs claimed in one transaction by class.", Buckets: []float64{1, 2, 4, 8, 16, 32, 64},
		}, []string{"class"}),
		ClaimBatchDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent_worker", Name: "claim_batch_duration_seconds",
			Help: "Duration of one batch claim transaction by class.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 12),
		}, []string{"class"}),
		ProviderRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "provider_requests_total",
			Help: "Direct OpenAI-compatible provider requests by status.",
		}, []string{"provider", "model", "status"}),
		ProviderRetriesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "provider_retries_total",
			Help: "Provider request retries by reason.",
		}, []string{"provider", "reason"}),
		ProviderLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "provider_latency_seconds",
			Help: "Provider round-trip latency by provider and model.", Buckets: prometheus.ExponentialBuckets(0.01, 2, 14),
		}, []string{"provider", "model"}),
		ProviderInflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "provider_inflight",
			Help: "In-flight direct provider requests by provider and model.",
		}, []string{"provider", "model"}),
		ProviderAcquireWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "provider_acquire_wait_seconds",
			Help: "Time spent waiting for a provider concurrency slot.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
		}, []string{"provider", "model"}),
		ProviderCircuitOpen: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "provider_circuit_open",
			Help: "Provider circuit state (1 open/half-open, 0 closed).",
		}, []string{"provider", "model"}),
		RateLimitRejectedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "rate_limit_rejected_total",
			Help: "Runs rejected by the optional per-agent Redis rate limiter.",
		}, []string{"reason"}),
		UsageBufferPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "usage_buffer_pending",
			Help: "Daily usage aggregate keys buffered in this process.",
		}),
		UsageBufferFlushBatch: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "usage_buffer_flush_batch_size",
			Help: "Usage aggregate keys written by one flush.", Buckets: []float64{1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024},
		}),
		UsageBufferFlushDur: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "usage_buffer_flush_duration_seconds",
			Help: "Duration of one usage aggregate flush.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 12),
		}),
		UsageBufferFlushErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "usage_buffer_flush_errors_total",
			Help: "Failed usage aggregate flushes.",
		}),
		UsageBufferOverflow: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "usage_buffer_overflow_total",
			Help: "Usage writes rejected because the pending buffer could not be drained.",
		}),
		RuntimeCacheHits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "runtime_cache_hits_total",
			Help: "Agent runtime cache hits by kind.",
		}, []string{"kind"}),
		RuntimeCacheMisses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "runtime_cache_misses_total",
			Help: "Agent runtime cache misses by kind.",
		}, []string{"kind"}),
		RuntimeCacheEntries: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "runtime_cache_entries",
			Help: "Entries held by the agent runtime cache.",
		}),
		RuntimeCacheEvictions: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "runtime_cache_evictions_total",
			Help: "Agent runtime cache entries evicted by size.",
		}),
		RuntimeCacheInvalid: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "runtime_cache_invalidations_total",
			Help: "Agent runtime cache invalidation messages by scope.",
		}, []string{"scope"}),
		MaintenanceLeader: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "maintenance_leader",
			Help: "Whether this process ran a maintenance task in the last interval.",
		}, []string{"task"}),
		MaintenanceDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "maintenance_duration_seconds",
			Help: "Duration of one maintenance task pass.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
		}, []string{"task"}),
		MaintenanceLastSuccess: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "maintenance_last_success_timestamp",
			Help: "Unix timestamp of the last successful maintenance pass.",
		}, []string{"task"}),
		MaintenanceErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "maintenance_errors_total",
			Help: "Failed maintenance task passes.",
		}, []string{"task"}),
		RetentionDeletedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "nonoka", Subsystem: "agent", Name: "retention_deleted_total",
			Help: "Rows deleted by agent retention by table.",
		}, []string{"table"}),
	}
	m.Registry.MustRegister(m.RunsTotal, m.RunDuration, m.SweepsTotal, m.SweepDuration,
		m.StaleRunsRequeuedTotal, m.StaleRunsFailedTotal, m.QueueDepth, m.ApprovalsTotal, m.DispatchTotal, m.DispatchEventAge,
		m.ToolCallsTotal, m.ToolDuration, m.ModelTokensTotal, m.EstimatedCostUSD, m.ApprovalWait,
		m.StreamEventsTotal, m.QueueQueued, m.QueueOldestAge, m.QueueDepthByClass, m.QueueOldestByClass,
		m.QueueWait, m.ActiveRuns, m.WorkerUtilization, m.PoolWorkers, m.AgentRunning,
		m.ScheduleHeads, m.StarvationTotal, m.RunFailuresTotal,
		m.MCPServerUp, m.MCPInflight, m.MCPCallsTotal, m.MCPCallDuration, m.MCPCircuitOpen,
		m.ClaimBatchSize, m.ClaimBatchDuration, m.ProviderRequestsTotal,
		m.ProviderRetriesTotal, m.ProviderLatency, m.ProviderInflight, m.ProviderAcquireWait,
		m.ProviderCircuitOpen, m.RateLimitRejectedTotal,
		m.UsageBufferPending, m.UsageBufferFlushBatch, m.UsageBufferFlushDur,
		m.UsageBufferFlushErrors, m.UsageBufferOverflow,
		m.RuntimeCacheHits, m.RuntimeCacheMisses, m.RuntimeCacheEntries,
		m.RuntimeCacheEvictions, m.RuntimeCacheInvalid,
		m.MaintenanceLeader, m.MaintenanceDuration, m.MaintenanceLastSuccess,
		m.MaintenanceErrors, m.RetentionDeletedTotal)
	return m
}

// ObserveTool records one tool call. Labels are bounded tool names/statuses.
func (m *Metrics) ObserveTool(tool, status string, duration float64) {
	if m == nil {
		return
	}
	m.ToolCallsTotal.WithLabelValues(tool, status).Inc()
	m.ToolDuration.WithLabelValues(tool, status).Observe(duration)
}

// ObserveUsage records model tokens and estimated cost.
func (m *Metrics) ObserveUsage(agentID int64, model string, input, output int, cost float64) {
	if m == nil {
		return
	}
	agent := strconv.FormatInt(agentID, 10)
	m.ModelTokensTotal.WithLabelValues(agent, model, "input").Add(float64(input))
	m.ModelTokensTotal.WithLabelValues(agent, model, "output").Add(float64(output))
	m.EstimatedCostUSD.WithLabelValues(agent, model).Add(cost)
}

// ObserveApprovalWait records approval decision latency.
func (m *Metrics) ObserveApprovalWait(seconds float64) {
	if m == nil {
		return
	}
	m.ApprovalWait.Observe(seconds)
}

// ObserveStreamEvent records a transient run event type.
func (m *Metrics) ObserveStreamEvent(eventType string) {
	if m == nil {
		return
	}
	m.StreamEventsTotal.WithLabelValues(eventType).Inc()
}

// ObserveDispatchEventAge records the IM-message-to-run-creation delay by
// run class.
func (m *Metrics) ObserveDispatchEventAge(class string, seconds float64) {
	if m == nil || m.DispatchEventAge == nil {
		return
	}
	m.DispatchEventAge.WithLabelValues(normalizeClass(class)).Observe(seconds)
}

// SetQueueStats updates queue depth and oldest age gauges.
func (m *Metrics) SetQueueStats(queued int64, oldestSeconds float64) {
	if m == nil {
		return
	}
	m.QueueQueued.Set(float64(queued))
	m.QueueOldestAge.Set(oldestSeconds)
}

// SetQueueStatsForClass updates the per-class queue gauges.
func (m *Metrics) SetQueueStatsForClass(class string, queued int64, oldestSeconds float64) {
	if m == nil {
		return
	}
	class = normalizeClass(class)
	m.QueueDepthByClass.WithLabelValues(class).Set(float64(queued))
	m.QueueOldestByClass.WithLabelValues(class).Set(oldestSeconds)
}

// ObserveQueueWait records wait time from enqueue to claim by class.
func (m *Metrics) ObserveQueueWait(class string, seconds float64) {
	if m == nil {
		return
	}
	m.QueueWait.WithLabelValues(normalizeClass(class)).Observe(seconds)
}

// ObserveStarvation records one run that waited beyond the configured
// starvation threshold.
func (m *Metrics) ObserveStarvation(class string) {
	if m == nil {
		return
	}
	m.StarvationTotal.WithLabelValues(normalizeClass(class)).Inc()
}

// ObserveClaimBatch records one batch claim's size and duration by class.
func (m *Metrics) ObserveClaimBatch(class string, size int, seconds float64) {
	if m == nil {
		return
	}
	class = normalizeClass(class)
	m.ClaimBatchSize.WithLabelValues(class).Observe(float64(size))
	m.ClaimBatchDuration.WithLabelValues(class).Observe(seconds)
}

// ObserveRun records one finished execution.
func (m *Metrics) ObserveRun(class, result string, seconds float64) {
	if m == nil {
		return
	}
	class = normalizeClass(class)
	m.RunsTotal.WithLabelValues(class, result).Inc()
	m.RunDuration.WithLabelValues(class).Observe(seconds)
}

// SetPoolWorkers records the configured size of one execution pool.
func (m *Metrics) SetPoolWorkers(class string, workers int) {
	if m == nil {
		return
	}
	class = normalizeClass(class)
	m.PoolWorkers.WithLabelValues(class).Set(float64(workers))
}

// SetPoolActive records the active count and utilization of one pool.
func (m *Metrics) SetPoolActive(class string, active, workers int) {
	if m == nil {
		return
	}
	class = normalizeClass(class)
	m.ActiveRuns.WithLabelValues(class).Set(float64(active))
	if workers <= 0 {
		workers = 1
	}
	m.WorkerUtilization.WithLabelValues(class).Set(float64(active) / float64(workers))
}

// SetAgentRunning records the local in-flight run count for one agent.
func (m *Metrics) SetAgentRunning(agentID int64, n int) {
	if m == nil {
		return
	}
	key := strconv.FormatInt(agentID, 10)
	if n <= 0 {
		m.AgentRunning.DeleteLabelValues(key)
		return
	}
	m.AgentRunning.WithLabelValues(key).Set(float64(n))
}

// SetScheduleHeads records the number of non-empty virtual queues.
func (m *Metrics) SetScheduleHeads(class string, heads int64) {
	if m == nil {
		return
	}
	m.ScheduleHeads.WithLabelValues(normalizeClass(class)).Set(float64(heads))
}

func normalizeClass(class string) string {
	if class == "batch" {
		return "batch"
	}
	return "interactive"
}

// SetMCPHealth records one MCP server's health gauge.
func (m *Metrics) SetMCPHealth(server, status string) {
	if m == nil {
		return
	}
	value := 0.0
	if status == "healthy" {
		value = 1
	}
	m.MCPServerUp.WithLabelValues(server).Set(value)
}

// IncMCPInflight records one started MCP tool call.
func (m *Metrics) IncMCPInflight(server string) {
	if m == nil {
		return
	}
	m.MCPInflight.WithLabelValues(server).Inc()
}

// DecMCPInflight records one finished MCP tool call.
func (m *Metrics) DecMCPInflight(server string) {
	if m == nil {
		return
	}
	m.MCPInflight.WithLabelValues(server).Dec()
}

// ObserveMCPCall records one MCP tool call result. Labels stay bounded to the
// server name and a small status set (ok, error, timeout, canceled, busy,
// circuit_open).
func (m *Metrics) ObserveMCPCall(server, status string, seconds float64) {
	if m == nil {
		return
	}
	m.MCPCallsTotal.WithLabelValues(server, status).Inc()
	m.MCPCallDuration.WithLabelValues(server).Observe(seconds)
}

// SetMCPCircuitOpen records whether the per-server circuit is open.
func (m *Metrics) SetMCPCircuitOpen(server string, open bool) {
	if m == nil {
		return
	}
	value := 0.0
	if open {
		value = 1
	}
	m.MCPCircuitOpen.WithLabelValues(server).Set(value)
}

// ObserveRunFailure records a terminal failure class/code.
func (m *Metrics) ObserveRunFailure(class, code string) {
	if m == nil {
		return
	}
	m.RunFailuresTotal.WithLabelValues(class, code).Inc()
}

// ObserveProviderRequest records one provider response status.
func (m *Metrics) ObserveProviderRequest(provider, model string, status int) {
	if m == nil {
		return
	}
	m.ProviderRequestsTotal.WithLabelValues(provider, model, strconv.Itoa(status)).Inc()
}

// ObserveProviderRetry records one transport-level retry.
func (m *Metrics) ObserveProviderRetry(provider, reason string) {
	if m == nil {
		return
	}
	m.ProviderRetriesTotal.WithLabelValues(provider, reason).Inc()
}

// ObserveProviderLatency records one provider round trip.
func (m *Metrics) ObserveProviderLatency(provider, model string, seconds float64) {
	if m == nil {
		return
	}
	m.ProviderLatency.WithLabelValues(provider, model).Observe(seconds)
}

// IncProviderInflight records one provider request entering the capacity guard.
func (m *Metrics) IncProviderInflight(provider, model string) {
	if m == nil {
		return
	}
	m.ProviderInflight.WithLabelValues(provider, model).Inc()
}

// DecProviderInflight records one provider request leaving the capacity guard.
func (m *Metrics) DecProviderInflight(provider, model string) {
	if m == nil {
		return
	}
	m.ProviderInflight.WithLabelValues(provider, model).Dec()
}

// ObserveProviderAcquireWait records time spent waiting for a concurrency slot.
func (m *Metrics) ObserveProviderAcquireWait(provider, model string, seconds float64) {
	if m == nil {
		return
	}
	m.ProviderAcquireWait.WithLabelValues(provider, model).Observe(seconds)
}

// SetProviderCircuitOpen records the circuit breaker state for one endpoint.
func (m *Metrics) SetProviderCircuitOpen(provider, model string, open bool) {
	if m == nil {
		return
	}
	value := 0.0
	if open {
		value = 1
	}
	m.ProviderCircuitOpen.WithLabelValues(provider, model).Set(value)
}

// ObserveRateLimitDenied records one local rate-limit rejection.
func (m *Metrics) ObserveRateLimitDenied(reason string) {
	if m == nil {
		return
	}
	m.RateLimitRejectedTotal.WithLabelValues(reason).Inc()
}

// SetUsageBufferPending records the number of buffered aggregate keys.
func (m *Metrics) SetUsageBufferPending(size int) {
	if m == nil {
		return
	}
	m.UsageBufferPending.Set(float64(size))
}

// ObserveUsageFlush records one usage aggregate flush.
func (m *Metrics) ObserveUsageFlush(size int, seconds float64, failed bool) {
	if m == nil {
		return
	}
	m.UsageBufferFlushBatch.Observe(float64(size))
	m.UsageBufferFlushDur.Observe(seconds)
	if failed {
		m.UsageBufferFlushErrors.Inc()
	}
}

// ObserveUsageFlushError records a detached flush failure.
func (m *Metrics) ObserveUsageFlushError() {
	if m == nil {
		return
	}
	m.UsageBufferFlushErrors.Inc()
}

// ObserveUsageBufferOverflow records a rejected usage write.
func (m *Metrics) ObserveUsageBufferOverflow() {
	if m == nil {
		return
	}
	m.UsageBufferOverflow.Inc()
}

// ObserveRuntimeCache records a cache hit/miss and current size.
func (m *Metrics) ObserveRuntimeCache(kind string, hit bool, entries int) {
	if m == nil {
		return
	}
	if hit {
		m.RuntimeCacheHits.WithLabelValues(kind).Inc()
	} else {
		m.RuntimeCacheMisses.WithLabelValues(kind).Inc()
	}
	m.RuntimeCacheEntries.Set(float64(entries))
}

// ObserveRuntimeCacheEviction records one size-driven eviction.
func (m *Metrics) ObserveRuntimeCacheEviction() {
	if m == nil {
		return
	}
	m.RuntimeCacheEvictions.Inc()
}

// ObserveRuntimeCacheInvalidation records an invalidation scope.
func (m *Metrics) ObserveRuntimeCacheInvalidation(scope string) {
	if m == nil {
		return
	}
	m.RuntimeCacheInvalid.WithLabelValues(scope).Inc()
}

// SetMaintenanceLeader records whether this process ran a task pass.
func (m *Metrics) SetMaintenanceLeader(task string, leader bool) {
	if m == nil {
		return
	}
	value := 0.0
	if leader {
		value = 1
	}
	m.MaintenanceLeader.WithLabelValues(task).Set(value)
}

// ObserveMaintenance records one maintenance pass.
func (m *Metrics) ObserveMaintenance(task string, seconds float64, err error) {
	if m == nil {
		return
	}
	m.MaintenanceDuration.WithLabelValues(task).Observe(seconds)
	if err != nil {
		m.MaintenanceErrors.WithLabelValues(task).Inc()
		return
	}
	m.MaintenanceLastSuccess.WithLabelValues(task).SetToCurrentTime()
}

// ObserveRetentionDeleted records deleted rows by table.
func (m *Metrics) ObserveRetentionDeleted(table string, rows int64) {
	if m == nil || rows <= 0 {
		return
	}
	m.RetentionDeletedTotal.WithLabelValues(table).Add(float64(rows))
}
