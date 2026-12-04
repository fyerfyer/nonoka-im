package executor

import (
	"context"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/app"
	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/realtime"
)

type executorStoreStub struct {
	current     *domain.AgentRun
	agentStatus string
	heartbeats  int
	failures    []domain.Failure
}

func (s *executorStoreStub) ClaimRun(context.Context, uint64, time.Duration) (*domain.AgentRun, bool, error) {
	return s.current, s.current != nil, nil
}
func (s *executorStoreStub) Heartbeat(context.Context, uint64, string, time.Duration) (bool, error) {
	s.heartbeats++
	return true, nil
}
func (s *executorStoreStub) GetAgent(context.Context, int64) (*domain.Agent, error) {
	status := s.agentStatus
	if status == "" {
		status = "active"
	}
	return &domain.Agent{ID: 1, BotUserID: 2, Status: status, CurrentVersion: 1}, nil
}
func (s *executorStoreStub) GetVersion(context.Context, int64, int64) (*domain.AgentVersion, error) {
	return &domain.AgentVersion{Version: 1}, nil
}
func (s *executorStoreStub) GetRun(_ context.Context, id uint64) (*domain.AgentRun, error) {
	if s.current == nil {
		return &domain.AgentRun{ID: id}, nil
	}
	copied := *s.current
	return &copied, nil
}
func (s *executorStoreStub) LoadRunState(context.Context, *domain.AgentRun) (*domain.AgentSession, *domain.AgentContextSnapshot, []domain.AgentTurn, error) {
	return &domain.AgentSession{}, nil, nil, nil
}
func (s *executorStoreStub) ApprovalForRun(context.Context, uint64) (*domain.AgentApproval, error) {
	return nil, nil
}
func (s *executorStoreStub) ConsumeApproval(context.Context, uint64, uint64, string) (string, bool, error) {
	return "", false, nil
}
func (s *executorStoreStub) UpdateRunFenced(context.Context, uint64, string, map[string]interface{}) error {
	return nil
}
func (s *executorStoreStub) ReleaseRun(context.Context, uint64, string) (bool, error) {
	return true, nil
}
func (s *executorStoreStub) DeleteCheckpoint(context.Context, string) error { return nil }
func (s *executorStoreStub) FailRun(_ context.Context, run *domain.AgentRun, failure domain.Failure, _ int, update map[string]interface{}) (string, error) {
	s.failures = append(s.failures, failure)
	if s.current != nil {
		s.current.Status = domain.RunFailed
		s.current.ErrorCode = failure.Code
		s.current.ErrorClass = failure.Class
		s.current.LastError = failure.Message
		s.current.AttemptID = ""
		_ = update
	}
	return domain.RunFailed, nil
}

type executorReader struct {
	store         *executorStoreStub
	heartbeatSeen int
	calls         int
	returnMessage bool
}

func (r *executorReader) MessageForUser(context.Context, int64, string, int64) (app.Message, error) {
	r.calls++
	r.heartbeatSeen = r.store.heartbeats
	if r.returnMessage {
		return app.Message{ID: 9, SenderID: 3, Type: 1, Content: []byte("hello")}, nil
	}
	return app.Message{}, app.ErrMessageNotFound
}
func (r *executorReader) RecentMessages(context.Context, int64, string, int) ([]app.Message, error) {
	return nil, nil
}
func (r *executorReader) SearchMessages(context.Context, int64, string, string, app.SearchFilter, int, int) ([]app.SearchHit, bool, error) {
	return nil, false, nil
}

type executorSink struct {
	events []realtime.RunEvent
}

func (s *executorSink) Publish(_ context.Context, event realtime.RunEvent, _ []int64) error {
	s.events = append(s.events, event)
	return nil
}

type executorAuthorizer struct{}

func (executorAuthorizer) CanAccessTopic(context.Context, int64, string) error { return nil }
func (executorAuthorizer) CanUseAgent(context.Context, int64, int64) error     { return nil }

func runningRun(id uint64, attempt string) *domain.AgentRun {
	return &domain.AgentRun{
		ID: id, EventID: "evt", AgentID: 1, AgentVersion: 1, ActorUserID: 3,
		Topic: "p2p_1_3", MsgID: 9, RunClass: domain.RunClassInteractive,
		Status: domain.RunRunning, AttemptID: attempt, CreatedAt: time.Now(),
	}
}

func TestExecuteClaimedDropsStaleAttemptBeforeAnyWork(t *testing.T) {
	store := &executorStoreStub{current: runningRun(1, "new-attempt")}
	reader := &executorReader{store: store}
	sink := &executorSink{}
	e := &Executor{
		Store: store, Reader: reader, Stream: sink,
		Lease: time.Minute, Heartbeat: time.Hour, RunTimeout: time.Second, MaxAttempts: 1,
	}
	e.ExecuteClaimed(context.Background(), runningRun(1, "old-attempt"))
	if reader.calls != 0 {
		t.Fatalf("stale run read the trigger message %d times", reader.calls)
	}
	if store.heartbeats != 0 {
		t.Fatalf("stale run heartbeated %d times", store.heartbeats)
	}
	if len(store.failures) != 0 || len(sink.events) != 0 {
		t.Fatalf("stale run wrote failure=%d events=%d", len(store.failures), len(sink.events))
	}
}

func TestExecuteClaimedDropsStaleCancelledRun(t *testing.T) {
	cancelled := runningRun(2, "")
	cancelled.Status = domain.RunCancelled
	store := &executorStoreStub{current: cancelled}
	reader := &executorReader{store: store}
	e := &Executor{Store: store, Reader: reader, Lease: time.Minute, Heartbeat: time.Hour, RunTimeout: time.Second}
	e.ExecuteClaimed(context.Background(), runningRun(2, "attempt"))
	if reader.calls != 0 || store.heartbeats != 0 {
		t.Fatalf("cancelled run started work: reader=%d heartbeats=%d", reader.calls, store.heartbeats)
	}
}

// TestExecuteClaimedHeartbeatsBeforeExecutionAndEmitsOneFailure covers both
// the immediate synchronous heartbeat and the single terminal event for a
// preflight failure (the trigger message no longer exists).
func TestExecuteClaimedHeartbeatsBeforeExecutionAndEmitsOneFailure(t *testing.T) {
	store := &executorStoreStub{current: runningRun(3, "attempt-1")}
	reader := &executorReader{store: store}
	sink := &executorSink{}
	e := &Executor{
		Store: store, Reader: reader, Stream: sink,
		Lease: time.Minute, Heartbeat: time.Hour, RunTimeout: time.Second, MaxAttempts: 1,
	}
	e.ExecuteClaimed(context.Background(), runningRun(3, "attempt-1"))
	if reader.calls != 1 {
		t.Fatalf("trigger message reads = %d, want 1", reader.calls)
	}
	if reader.heartbeatSeen < 1 {
		t.Fatal("execution started before the immediate heartbeat")
	}
	if len(store.failures) != 1 || store.failures[0].Code != "message_unavailable" {
		t.Fatalf("failures = %+v, want one message_unavailable", store.failures)
	}
	if len(sink.events) != 1 {
		t.Fatalf("terminal events = %d, want 1: %+v", len(sink.events), sink.events)
	}
	if sink.events[0].Type != realtime.RunFailed || sink.events[0].ErrorCode != "message_unavailable" {
		t.Fatalf("terminal event = %+v", sink.events[0])
	}
}

// TestExecuteClaimedDisabledAgentCancelsOnce covers an execution-path cancel
// (not a failure): the terminal finalizer writes the state and publishes one
// RunCancelled event.
func TestExecuteClaimedDisabledAgentCancelsOnce(t *testing.T) {
	store := &executorStoreStub{current: runningRun(4, "attempt-1"), agentStatus: "disabled"}
	reader := &executorReader{store: store, returnMessage: true}
	sink := &executorSink{}
	e := &Executor{
		Store: store, Reader: reader, Authorizer: executorAuthorizer{}, Stream: sink,
		Lease: time.Minute, Heartbeat: time.Hour, RunTimeout: time.Second, MaxAttempts: 1,
	}
	e.ExecuteClaimed(context.Background(), runningRun(4, "attempt-1"))
	if len(store.failures) != 0 {
		t.Fatalf("disabled agent must cancel, not fail: %+v", store.failures)
	}
	if len(sink.events) != 1 || sink.events[0].Type != realtime.RunCancelled || sink.events[0].ErrorCode != "agent_disabled" {
		t.Fatalf("terminal events = %+v, want one RunCancelled/agent_disabled", sink.events)
	}
}

// TestHandleClaimDenialPublishesPersistedTerminalState covers the batch-claim
// budget denial: the data layer already wrote failed/budget_exceeded, so the
// executor must publish exactly that state.
func TestHandleClaimDenialPublishesPersistedTerminalState(t *testing.T) {
	denied := runningRun(5, "")
	denied.Status = domain.RunFailed
	denied.ErrorCode = "budget_exceeded"
	denied.ErrorClass = "budget"
	store := &executorStoreStub{current: denied}
	sink := &executorSink{}
	e := &Executor{Store: store, Stream: sink}
	e.HandleClaimDenial(context.Background(), domain.ClaimDenial{
		Run: *denied,
		Err: &domain.BudgetError{Metric: "tokens", Limit: 10, Used: 10, Message: "budget exhausted"},
	})
	if len(sink.events) != 1 || sink.events[0].Type != realtime.RunFailed || sink.events[0].ErrorCode != "budget_exceeded" {
		t.Fatalf("terminal events = %+v, want one RunFailed/budget_exceeded", sink.events)
	}
}

var _ Store = (*executorStoreStub)(nil)
