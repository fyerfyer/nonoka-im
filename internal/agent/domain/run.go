package domain

import "time"

// Run status values. Only a worker may move queued -> running; all terminal
// writes are fenced by AttemptID.
const (
	RunQueued          = "queued"
	RunRunning         = "running"
	RunWaitingApproval = "waiting_approval"
	RunCompleted       = "completed"
	RunFailed          = "failed"
	RunCancelled       = "cancelled"
)

// Run classes isolate interactive IM replies from background work. They share
// the same persistence and execution code but have independent worker pools.
const (
	RunClassInteractive = "interactive"
	RunClassBatch       = "batch"
)

// NormalizeRunClass maps legacy/empty values to the interactive class. Only
// known classes are accepted by storage; an unknown value is treated as
// interactive so a bad caller cannot create an unschedulable run.
func NormalizeRunClass(class string) string {
	if class == RunClassBatch {
		return RunClassBatch
	}
	return RunClassInteractive
}

// Durable run-step types. Delta events are intentionally absent: they are
// transient and only kept in the Redis run-event buffer.
const (
	RunStepStarted          = "started"
	RunStepToolStarted      = "tool_started"
	RunStepToolFinished     = "tool_finished"
	RunStepApproval         = "approval_required"
	RunStepApprovalResolved = "approval_resolved"
	RunStepCompleted        = "completed"
	RunStepFailed           = "failed"
	RunStepCancelled        = "cancelled"
)

// Failure classes/codes that are shared by the persistence adapter and the
// executor without importing the runtime package.
const (
	FailureClassSideEffect = "side_effect_committed"
	FailureCodeManualRetry = "manual_retry_required"
)

// AgentRun is one triggered execution. EventID+AgentID is the idempotency
// boundary for Kafka redelivery.
type AgentRun struct {
	ID               uint64
	EventID          string
	AgentID          int64
	AgentVersion     int64
	SessionID        uint64
	ActorUserID      int64
	Topic            string
	MsgID            int64
	TopicSeq         uint64
	RunClass         string
	Status           string
	ErrorCode        string
	ErrorClass       string
	LastError        string
	Attempts         int
	AttemptID        string
	LeaseUntil       *time.Time
	NextAttemptAt    *time.Time
	ReplyMsgID       int64
	ReplyClientMsgID string
	CheckpointID     string
	// SideEffectAt records that a write tool was about to run (or already
	// produced an external effect) during this run. It is written before the
	// tool call, so a timeout or crash leaves the run non-retryable until an
	// operator explicitly acknowledges the possible duplicate effect.
	SideEffectAt     *time.Time
	InputTokens      int
	OutputTokens     int
	TotalTokens      int
	ModelKey         string
	EstimatedCostUSD float64
	TraceID          string
	RetryAfterAt     *time.Time
	CreatedAt        time.Time
	StartedAt        *time.Time
	FinishedAt       *time.Time
}

// QueueHead is one active virtual queue used by the fair scheduler. The
// scheduler rotates heads by LastClaimedAt and returns up to per-agent
// candidates from each selected agent.
type QueueHead struct {
	AgentID       int64
	RunClass      string
	QueuedCount   int
	LastClaimedAt *time.Time
}

// FairCandidates is the fair scheduler's candidate set. Heads contains every
// head selected for this round, including heads that produced no runnable
// candidate (for example because all runs are session-blocked). The worker
// touches those heads so the next round reaches other agents.
type FairCandidates struct {
	Runs  []AgentRun
	Heads []QueueHead
}

// AgentRunStep is one durable point in a run timeline. Summary is redacted and
// never contains raw tool arguments.
type AgentRunStep struct {
	ID         uint64
	RunID      uint64
	Seq        uint64
	Type       string
	Tool       string
	ToolCallID string
	Summary    string
	Status     string
	CreatedAt  time.Time
}

// PendingReply is a completed run whose IM reply was accepted with a stable
// client message ID but has not had its durable msg_id reconciled yet.
type PendingReply struct {
	RunID       uint64
	BotUserID   int64
	Topic       string
	ClientMsgID string
}

// AgentRunCitation is one message source consulted by a run. It stores only a
// message reference and a short excerpt; the message itself stays in IM
// storage and remains subject to the conversation ACL.
type AgentRunCitation struct {
	ID        uint64
	RunID     uint64
	TurnID    uint64
	Ordinal   int
	Topic     string
	MsgID     int64
	TopicSeq  uint64
	SenderID  int64
	Snippet   string
	CreatedAt time.Time
}

type AgentTurn struct {
	ID           uint64
	AgentID      int64
	ActorUserID  int64
	Topic        string
	SessionID    uint64
	RunID        uint64
	TriggerMsgID int64
	ReplyMsgID   int64
	Input        string
	Output       string
	CreatedAt    time.Time
}

type AgentSession struct {
	ID          uint64
	AgentID     int64
	ActorUserID int64
	Topic       string
	UpdatedAt   time.Time
	CreatedAt   time.Time
}

type AgentContextSnapshot struct {
	ID            uint64
	SessionID     uint64
	LastTurnID    uint64
	AgentVersion  int64
	Summary       string
	SummaryTokens int
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// PreparedRun is the claimed run plus the conversation state loaded for it.
type PreparedRun struct {
	Session  *AgentSession
	Run      *AgentRun
	Snapshot *AgentContextSnapshot
	Turns    []AgentTurn
}

// Failure is the terminal or retryable outcome of one execution attempt.
type Failure struct {
	Class      string
	Code       string
	Message    string
	Retryable  bool
	RetryAfter time.Duration
}
