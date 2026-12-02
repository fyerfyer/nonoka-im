package domain

import "time"

// Quota scopes. topic is intentionally not implemented yet; the persistence
// model keeps scope as a string so it can be added without a schema rewrite.
const (
	QuotaScopeUser  = "user"
	QuotaScopeAgent = "agent"
)

// Quota is the editable per-scope limit row. Nil means "use the configured
// default for this scope"; zero in an effective Limits value means unlimited.
type Quota struct {
	ID                uint64
	Scope             string
	ScopeKey          string
	MaxConcurrentRuns *int
	DailyRuns         *int
	DailyTokens       *int64
	DailyCostUSD      *float64
	MonthlyTokens     *int64
	MonthlyCostUSD    *float64
	MaxToolTurns      *int
	UpdatedBy         int64
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// QuotaLimits are the effective limits applied to one run. A zero value means
// that metric is unlimited for this scope.
type QuotaLimits struct {
	MaxConcurrentRuns int     `json:"maxConcurrentRuns"`
	DailyRuns         int     `json:"dailyRuns"`
	DailyTokens       int64   `json:"dailyTokens"`
	DailyCostUSD      float64 `json:"dailyCostUsd"`
	MonthlyTokens     int64   `json:"monthlyTokens"`
	MonthlyCostUSD    float64 `json:"monthlyCostUsd"`
	MaxToolTurns      int     `json:"maxToolTurns"`
}

// Usage is one aggregated daily row.
type Usage struct {
	Day          time.Time
	Scope        string
	ScopeKey     string
	Runs         int64
	InputTokens  int64
	OutputTokens int64
	CostUSD      float64
}

// UsageDelta is one buffered contribution to a daily aggregate. The data
// layer folds multiple deltas for the same (day, scope, key) into one upsert.
type UsageDelta struct {
	Day          time.Time
	Scope        string
	ScopeKey     string
	InputTokens  int64
	OutputTokens int64
	CostUSD      float64
}

// UsageEvent is one model call's accounted usage. Step is unique within a run
// attempt, making settlement idempotent across retries.
type UsageEvent struct {
	RunID        uint64
	AttemptID    string
	Step         int
	AgentID      int64
	ActorUserID  int64
	Topic        string
	ModelID      uint64
	ModelKey     string
	Provider     string
	InputTokens  int
	OutputTokens int
	CostUSD      float64
}

// RunClaim carries the effective limits for one candidate in a batch claim.
// The application resolves quotas (normally through its short TTL cache) and
// the data layer performs one transaction for the whole batch.
type RunClaim struct {
	RunID       uint64
	ActorUserID int64
	AgentID     int64
	SessionID   uint64
	TopicSeq    uint64
	RunClass    string
	UserLimits  QuotaLimits
	AgentLimits QuotaLimits
}

// ClaimDenial is one run that could not be claimed because a daily token/cost
// budget was already exhausted. Concurrency/session-order misses are not
// denials; those runs simply stay queued.
type ClaimDenial struct {
	Run AgentRun
	Err *BudgetError
}

// ClaimBatchResult is the outcome of one batch claim. Claimed runs have already
// been moved to running with a lease and attempt fence.
type ClaimBatchResult struct {
	Claimed []AgentRun
	Denied  []ClaimDenial
}

// EnqueueCandidate is one trigger target with its effective limits. The
// application resolves limits once per (user, agent) and the data layer
// performs one transaction for the whole event's targets.
type EnqueueCandidate struct {
	Run         *AgentRun
	UserLimits  QuotaLimits
	AgentLimits QuotaLimits
}

// AdmissionResult is the outcome of one candidate in a batch enqueue.
// QuotaErr is set when the run was refused before insert; the caller decides
// whether to defer it (queue full) or record a terminal rejection.
type AdmissionResult struct {
	Run      *AgentRun
	Created  bool
	QuotaErr *QuotaError
}

// QuotaError is a terminal quota denial. It is safe to expose its message to
// the end user; RetryAt tells the client when the quota resets.
type QuotaError struct {
	Scope      string
	Metric     string
	Limit      float64
	Used       float64
	RetryAfter time.Duration
	RetryAt    time.Time
	Message    string
}

func (e *QuotaError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "quota exceeded"
}

// BudgetError is a cost/token budget denial for a daily or monthly window, or
// a provider account balance failure (HTTP 402).
type BudgetError struct {
	Scope      string
	Metric     string
	Limit      float64
	Used       float64
	RetryAfter time.Duration
	RetryAt    time.Time
	Message    string
}

func (e *BudgetError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "budget exceeded"
}

// RateLimitError is a provider/gateway rate limit (HTTP 429).
type RateLimitError struct {
	RetryAfter time.Duration
	Message    string
}

func (e *RateLimitError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "rate limited"
}
