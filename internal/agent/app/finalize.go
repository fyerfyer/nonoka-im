package app

import (
	"context"
	"errors"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/realtime"

	"github.com/go-kratos/kratos/v2/log"
)

// FinalizerStore is the persistence surface the terminal finalizer needs. It is
// implemented by the PostgreSQL agent store and by the harness test doubles.
type FinalizerStore interface {
	GetRun(ctx context.Context, id uint64) (*domain.AgentRun, error)
	// FailRun records the failure and returns the resulting durable status:
	// RunFailed for a terminal failure, or RunQueued when the failure was
	// scheduled for retry.
	FailRun(ctx context.Context, run *domain.AgentRun, failure domain.Failure, maxAttempts int, update map[string]interface{}) (string, error)
	UpdateRunFenced(ctx context.Context, id uint64, attemptID string, values map[string]interface{}) error
}

// RunFinalizer owns terminal run transitions and their exactly-one terminal
// RunEvent. Executors and the harness must not write a terminal status or emit
// a terminal event directly: routing both through here keeps failure, cancel,
// completion, reply and claim-denial paths consistent. The one other emitter,
// the gateway's admin cancel/skip path, shares the same durable
// ClaimTerminalEvent gate.
type RunFinalizer struct {
	Store       FinalizerStore
	Stream      realtime.RunEventSink
	MaxAttempts int
	Log         *log.Helper
}

// Fail records a failure transition and emits one RunFailed event. On
// ErrRunState the caller owns recovery/reconciliation; the finalizer does not
// write an event because another actor may already have done so.
func (f *RunFinalizer) Fail(parent context.Context, run *domain.AgentRun, failure domain.Failure, update map[string]interface{}) error {
	if f == nil || f.Store == nil || run == nil || run.AttemptID == "" {
		return domain.ErrRunState
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 10*time.Second)
	defer cancel()
	status, err := f.Store.FailRun(ctx, run, failure, f.MaxAttempts, update)
	if err != nil {
		return err
	}
	// A retryable failure leaves the run queued. RunFailed is terminal for the
	// stream, so emitting it here would close the stream and make the retry's
	// started/completed events get dropped as post-terminal noise.
	if status == domain.RunFailed {
		f.emit(ctx, run, failureEvent(failure))
	}
	return nil
}

// Cancel moves a running run to cancelled and emits one RunCancelled event.
func (f *RunFinalizer) Cancel(parent context.Context, run *domain.AgentRun, code string) error {
	if f == nil || f.Store == nil || run == nil || run.AttemptID == "" {
		return domain.ErrRunState
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 10*time.Second)
	defer cancel()
	err := f.Store.UpdateRunFenced(ctx, run.ID, run.AttemptID, map[string]interface{}{
		"status": domain.RunCancelled, "error_code": code, "finished_at": time.Now(),
		"attempt_id": "", "lease_until": nil,
	})
	if err != nil {
		return err
	}
	f.emit(ctx, run, realtime.RunEvent{
		Type: realtime.RunCancelled, ErrorCode: code, Status: domain.RunCancelled,
	})
	return nil
}

// Emit publishes one already-decided event (used for successful completion).
func (f *RunFinalizer) Emit(ctx context.Context, run *domain.AgentRun, event realtime.RunEvent) {
	if f == nil || f.Stream == nil || run == nil {
		return
	}
	f.emit(ctx, run, event)
}

// ReconcileTerminal reads the durable run state and emits the event for an
// actual terminal status. It is used after an ambiguous fenced commit
// (CompleteRun returned ErrRunState) and after a lost lease/cancellation where
// the executor did not own the transition. It is a no-op while the run is
// queued/running, so it never races the active owner into a second event.
func (f *RunFinalizer) ReconcileTerminal(parent context.Context, runID uint64) (string, error) {
	if f == nil || f.Store == nil {
		return "", nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 10*time.Second)
	defer cancel()
	row, err := f.Store.GetRun(ctx, runID)
	if err != nil {
		return "", err
	}
	switch row.Status {
	case domain.RunCompleted:
		event := realtime.RunEvent{
			Type: realtime.RunCompleted, Status: domain.RunCompleted,
			ReplyMsgID: row.ReplyMsgID, ClientMessageID: row.ReplyClientMsgID,
			InputTokens: row.InputTokens, OutputTokens: row.OutputTokens,
		}
		if lister, ok := f.Store.(interface {
			ListRunCitations(context.Context, uint64) ([]domain.AgentRunCitation, error)
		}); ok {
			if citations, err := lister.ListRunCitations(ctx, row.ID); err == nil {
				event.Citations = toRunCitations(citations)
			}
		}
		f.emit(ctx, row, event)
	case domain.RunFailed:
		f.emit(ctx, row, rowFailureEvent(row))
	case domain.RunCancelled:
		f.emit(ctx, row, realtime.RunEvent{
			Type: realtime.RunCancelled, ErrorCode: row.ErrorCode, Status: domain.RunCancelled,
		})
	}
	return row.Status, nil
}

func (f *RunFinalizer) emit(ctx context.Context, run *domain.AgentRun, event realtime.RunEvent) {
	if f == nil || f.Stream == nil || run == nil {
		return
	}
	// Gateway admin actions and the agent-worker use different broadcasters.
	// Claim the terminal event in PostgreSQL so only one of them writes a
	// duplicate terminal event/seq into the shared replay buffer.
	if claimer, ok := f.Store.(interface {
		ClaimTerminalEvent(context.Context, uint64) (bool, error)
	}); ok {
		claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		claimed, err := claimer.ClaimTerminalEvent(claimCtx, run.ID)
		cancel()
		if err != nil {
			if f.Log != nil {
				f.Log.Warnf("claim terminal run event: run_id=%d err=%v", run.ID, err)
			}
			return
		}
		if !claimed {
			return
		}
	}
	event.RunID = run.ID
	if event.Topic == "" {
		event.Topic = run.Topic
	}
	if event.AgentID == 0 {
		event.AgentID = run.AgentID
	}
	if event.ActorUserID == 0 {
		event.ActorUserID = run.ActorUserID
	}
	if event.TriggerMsgID == 0 {
		event.TriggerMsgID = run.MsgID
	}
	if event.TimestampMs == 0 {
		event.TimestampMs = time.Now().UnixMilli()
	}
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := f.Stream.Publish(sendCtx, event, []int64{run.ActorUserID}); err != nil {
		if f.Log != nil {
			f.Log.Warnf("publish terminal run event: run_id=%d type=%s err=%v", run.ID, event.Type, err)
		}
		// Leave terminal_event_published_at NULL so the maintenance reconciler
		// retries after the claim lease expires.
		return
	}
	if marker, ok := f.Store.(interface {
		MarkTerminalEventPublished(context.Context, uint64) error
	}); ok {
		markCtx, markCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		err := marker.MarkTerminalEventPublished(markCtx, run.ID)
		markCancel()
		if err != nil && f.Log != nil {
			f.Log.Warnf("mark terminal run event published: run_id=%d err=%v", run.ID, err)
		}
	}
}

func failureEvent(failure domain.Failure) realtime.RunEvent {
	event := realtime.RunEvent{
		Type: realtime.RunFailed, Status: domain.RunFailed,
		ErrorCode: failure.Code, ErrorClass: failure.Class,
		ErrorMessage: PublicFailureMessage(failure.Code, failure.Message),
		Retryable:    failure.Retryable,
	}
	if failure.RetryAfter > 0 {
		event.RetryAfterAt = time.Now().Add(failure.RetryAfter).UTC().Format(time.RFC3339)
	}
	return event
}

func rowFailureEvent(row *domain.AgentRun) realtime.RunEvent {
	event := realtime.RunEvent{
		Type: realtime.RunFailed, Status: row.Status,
		ErrorCode: row.ErrorCode, ErrorClass: row.ErrorClass,
		ErrorMessage: PublicFailureMessage(row.ErrorCode, row.LastError),
		Retryable:    retryableFailureClass(row.ErrorClass),
	}
	if row.RetryAfterAt != nil {
		event.RetryAfterAt = row.RetryAfterAt.UTC().Format(time.RFC3339)
	}
	return event
}

func retryableFailureClass(class string) bool {
	switch class {
	case "transient_infra", "model_error", "tool_error", "timeout", "rate_limit":
		return true
	default:
		return false
	}
}

// TerminalError marks a failure whose durable outcome for this attempt has
// already been settled (failed or queued for retry). The executor's
// last-resort boundary and post-execution reconciler must not record it again.
type TerminalError struct{ Err error }

func (e TerminalError) Error() string {
	if e.Err == nil {
		return ""
	}
	return e.Err.Error()
}

func (e TerminalError) Unwrap() error { return e.Err }

// IsTerminal reports whether err already has a terminal run write and event.
func IsTerminal(err error) bool {
	var terminal TerminalError
	return errors.As(err, &terminal)
}

// terminalError wraps err only when the terminal write succeeded.
func terminalError(err error) error {
	if err == nil {
		return nil
	}
	return TerminalError{Err: err}
}
