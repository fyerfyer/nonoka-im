package admin

import (
	"context"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/realtime"
)

// RunService owns run history, live event replay and operator actions.
type RunService struct {
	Store      Store
	Authz      Authorizer
	EventStore realtime.RunEventStore
	Publisher  realtime.RunEventSink
}

func NewRunService(store Store, az Authorizer, events realtime.RunEventStore, publisher realtime.RunEventSink) *RunService {
	return &RunService{Store: store, Authz: az, EventStore: events, Publisher: publisher}
}

func (s *RunService) List(ctx context.Context, userID, agentID int64, limit, offset int) ([]domain.AgentRun, int64, error) {
	if s.Authz.CanManageAgent(ctx, userID, agentID) != nil {
		return nil, 0, ErrForbidden
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	return s.Store.ListRunsPage(ctx, agentID, limit, offset)
}

// canAccessRunContent is the run-content privacy boundary. Run prompts,
// tool outputs, citations and live events can contain private conversation
// data, so only the user who triggered the run, the agent owner, or a
// platform administrator may read them or act on the run. Editors/viewers may
// manage the agent configuration and list run metadata but not inspect other
// users' runs.
func (s *RunService) canAccessRunContent(ctx context.Context, userID int64, run *domain.AgentRun) bool {
	if run == nil || userID <= 0 {
		return false
	}
	if userID == run.ActorUserID {
		return true
	}
	if s.Authz == nil {
		return false
	}
	if s.Authz.CanManagePlatform(ctx, userID) == nil {
		return true
	}
	return s.Authz.CanOwnAgent(ctx, userID, run.AgentID) == nil
}

func (s *RunService) Get(ctx context.Context, userID int64, runID uint64) (*domain.AgentRun, []domain.AgentRunStep, []domain.ToolInvocation, []domain.AgentRunCitation, error) {
	run, err := s.Store.GetRun(ctx, runID)
	if err != nil {
		return nil, nil, nil, nil, ErrNotFound
	}
	if !s.canAccessRunContent(ctx, userID, run) {
		return nil, nil, nil, nil, ErrForbidden
	}
	steps, err := s.Store.ListRunSteps(ctx, runID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	tools, err := s.Store.ListToolInvocations(ctx, runID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	citations, err := s.Store.ListRunCitations(ctx, runID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return run, steps, tools, citations, nil
}

// GetByReply resolves the agent answer message to its run and sources.
func (s *RunService) GetByReply(ctx context.Context, userID, msgID int64, clientMsgID string) (*domain.AgentRun, []domain.AgentRunCitation, error) {
	var (
		run *domain.AgentRun
		err error
	)
	if msgID > 0 {
		run, err = s.Store.GetRunByReplyMsgID(ctx, msgID)
	}
	if (run == nil || err != nil) && clientMsgID != "" {
		run, err = s.Store.GetRunByReplyClientMsgID(ctx, clientMsgID)
	}
	if err != nil || run == nil {
		return nil, nil, ErrNotFound
	}
	// Citations are source messages in the conversation that produced the
	// reply. A member who can read that topic may resolve them even if they are
	// not the run actor; tool outputs, steps and live events remain restricted
	// to the actor/owner/admin via canAccessRunContent.
	if !s.canAccessRunContent(ctx, userID, run) {
		if s.Authz == nil || s.Authz.CanAccessTopic(ctx, userID, run.Topic) != nil {
			return nil, nil, ErrForbidden
		}
	}
	citations, err := s.Store.ListRunCitations(ctx, run.ID)
	if err != nil {
		return nil, nil, err
	}
	return run, citations, nil
}

// Events returns the bounded replay buffer for a run. Completed runs still
// rely on the persisted final IM message; the buffer is a reconnect aid.
func (s *RunService) Events(ctx context.Context, userID int64, runID, afterSeq uint64) ([]realtime.RunEvent, error) {
	run, err := s.Store.GetRun(ctx, runID)
	if err != nil {
		return nil, ErrNotFound
	}
	if !s.canAccessRunContent(ctx, userID, run) {
		return nil, ErrForbidden
	}
	if s.EventStore == nil {
		return []realtime.RunEvent{}, nil
	}
	return s.EventStore.Since(ctx, runID, afterSeq)
}

func (s *RunService) Act(ctx context.Context, userID int64, runID uint64, action string, acknowledgeSideEffect bool) error {
	run, err := s.Store.GetRun(ctx, runID)
	if err != nil {
		return ErrNotFound
	}
	if !s.canAccessRunContent(ctx, userID, run) {
		return ErrForbidden
	}
	if err := s.Store.SetRunAction(ctx, runID, action, acknowledgeSideEffect); err != nil {
		return err
	}
	if action != "cancel" && action != "skip" {
		return nil
	}
	// Both actions leave the run in a terminal cancelled state. The executor
	// and sweeper use their own broadcaster in agent-worker, so claim the one
	// terminal event in PostgreSQL before publishing. If another process
	// already published it, this is a no-op.
	if s.Publisher == nil {
		return nil
	}
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	claimed, claimErr := s.Store.ClaimTerminalEvent(claimCtx, runID)
	cancel()
	if claimErr != nil || !claimed {
		// The periodic terminal-event reconciler retries unclaimed terminal
		// rows, so a transient claim failure must not publish opportunistically:
		// another process could claim later and write a duplicate sequence.
		return nil
	}
	code := "cancelled"
	if action == "skip" {
		code = "skipped"
	}
	if err := s.Publisher.Publish(context.WithoutCancel(ctx), realtime.RunEvent{
		RunID: run.ID, Type: realtime.RunCancelled, Topic: run.Topic, AgentID: run.AgentID,
		ActorUserID: run.ActorUserID, Status: domain.RunCancelled, ErrorCode: code,
		TimestampMs: time.Now().UnixMilli(),
	}, []int64{run.ActorUserID}); err != nil {
		// The repair scan retries after the claim lease expires.
		return nil
	}
	markCtx, markCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	_ = s.Store.MarkTerminalEventPublished(markCtx, runID)
	markCancel()
	return nil
}
