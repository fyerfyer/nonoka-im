package domain

import "time"

// Retention defaults are guidance for the maintenance job; the effective
// values come from runtime configuration. Runs are kept long enough to debug a
// conversation, while usage events outlive runs because they are the source of
// truth for daily/monthly cost accounting.
const (
	DefaultRunRetentionDays   = 180
	DefaultUsageRetentionDays = 365
	DefaultRetentionBatchSize = 500
	MaxRetentionBatchSize     = 5000
)

// RunRetentionOptions bounds one terminal-run retention pass. Cutoff is
// required: a zero value is rejected so a misconfigured job cannot delete
// every historical run. DryRun counts the batch without deleting or archiving.
// IncludeTurns is opt-in because turns feed live session context.
type RunRetentionOptions struct {
	Cutoff       time.Time `json:"cutoff"`
	BatchSize    int       `json:"batch_size"`
	DryRun       bool      `json:"dry_run"`
	IncludeTurns bool      `json:"include_turns"`
}

// RunRetentionCounts is the per-table outcome of one retention pass. In
// dry-run mode the values are candidate counts; otherwise they are the rows
// removed in the same transaction as the runs.
type RunRetentionCounts struct {
	Runs            int64 `json:"runs"`
	RunSteps        int64 `json:"run_steps"`
	RunCitations    int64 `json:"run_citations"`
	ToolInvocations int64 `json:"tool_invocations"`
	Approvals       int64 `json:"approvals"`
	Checkpoints     int64 `json:"checkpoints"`
	Turns           int64 `json:"turns"`
}

// RunRetentionResult describes one bounded run-retention batch.
type RunRetentionResult struct {
	DryRun    bool               `json:"dry_run"`
	Cutoff    time.Time          `json:"cutoff"`
	BatchSize int                `json:"batch_size"`
	Counts    RunRetentionCounts `json:"counts"`
}

// UsageEventRetentionResult describes one bounded usage-event purge batch.
type UsageEventRetentionResult struct {
	DryRun    bool      `json:"dry_run"`
	Cutoff    time.Time `json:"cutoff"`
	BatchSize int       `json:"batch_size"`
	Events    int64     `json:"events"`
}

// UsageReconciliation is the outcome of recomputing one closed day's token and
// cost totals from agent_usage_events. Runs counts are intentionally left
// untouched.
type UsageReconciliation struct {
	Day          time.Time `json:"day"`
	Events       int64     `json:"events"`
	Rows         int64     `json:"rows"`
	InputTokens  int64     `json:"input_tokens"`
	OutputTokens int64     `json:"output_tokens"`
	CostUSD      float64   `json:"cost_usd"`
}

// RetentionTableStats reports storage size, approximate row count and the age
// of the oldest retained row for one table.
type RetentionTableStats struct {
	Table         string     `json:"table"`
	TotalBytes    int64      `json:"total_bytes"`
	EstimatedRows int64      `json:"estimated_rows"`
	OldestAt      *time.Time `json:"oldest_at,omitempty"`
}

// RetentionStats is a point-in-time capacity report for the retention job.
type RetentionStats struct {
	Tables []RetentionTableStats `json:"tables"`
}

// RetentionArchiveBatch is the cold-storage payload handed to the archiver
// inside the delete transaction. All slices are ordered by run ID and row ID so
// repeated runs produce a stable NDJSON stream.
type RetentionArchiveBatch struct {
	Runs            []AgentRun            `json:"runs"`
	Steps           []AgentRunStep        `json:"steps"`
	Citations       []AgentRunCitation    `json:"citations"`
	ToolInvocations []ToolInvocation      `json:"tool_invocations"`
	Approvals       []AgentApproval       `json:"approvals"`
	Checkpoints     []RetentionCheckpoint `json:"checkpoints"`
	Turns           []AgentTurn           `json:"turns,omitempty"`
}

// RetentionCheckpoint is checkpoint metadata captured for the archive. The
// opaque state bytea is intentionally omitted: it is transient execution state
// and can be large.
type RetentionCheckpoint struct {
	ID           uint64    `json:"id"`
	RunID        uint64    `json:"run_id"`
	CheckpointID string    `json:"checkpoint_id"`
	StateBytes   int       `json:"state_bytes"`
	CreatedAt    time.Time `json:"created_at"`
	ExpiresAt    time.Time `json:"expires_at"`
}
