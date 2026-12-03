package sdk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// RunStream is a resumable stream of one agent run. It starts with an HTTP
// replay (events?afterSeq=0), then follows WebSocket events and periodically
// catches up over HTTP when the realtime connection is unavailable.
//
// A non-retryable HTTP 4xx (except 408/429) terminates the stream and is
// reported by Err. Retryable failures (5xx, network errors, 408/429) keep the
// stream polling and are cleared by the next successful catch-up. Cancelling
// the caller context or calling Close ends the stream with Err=ctx.Err().
type RunStream struct {
	events chan RunEvent
	cancel context.CancelFunc

	mu       sync.Mutex
	err      error
	terminal bool
}

func (s *RunStream) Events() <-chan RunEvent { return s.events }

func (s *RunStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *RunStream) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	return nil
}

// setTerminal records the final stream error. The first terminal state wins:
// a caller Close racing a terminal event must not replace the real outcome.
func (s *RunStream) setTerminal(err error) {
	s.mu.Lock()
	if !s.terminal {
		s.terminal = true
		s.err = err
	}
	s.mu.Unlock()
}

// setTransient records a retryable failure. A later successful catch-up clears
// it, so a temporary 5xx/network error never permanently poisons Err.
func (s *RunStream) setTransient(err error) {
	s.mu.Lock()
	if !s.terminal {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *RunStream) clearTransient() {
	s.mu.Lock()
	if !s.terminal {
		s.err = nil
	}
	s.mu.Unlock()
}

// runStreamTerminalError reports whether err must stop the stream. HTTP 4xx
// client errors are terminal except 408 (timeout) and 429 (rate limit), which
// are retryable. 5xx, network and API_UNREACHABLE errors remain retryable.
func runStreamTerminalError(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		if apiErr.StatusCode >= 400 && apiErr.StatusCode < 500 {
			return apiErr.StatusCode != http.StatusRequestTimeout &&
				apiErr.StatusCode != http.StatusTooManyRequests
		}
		return false
	}
	// Context cancellation is handled by the caller. Any other unclassified
	// error (for example a malformed replay body) cannot be repaired by
	// polling, so terminate instead of spinning forever.
	return true
}

// Stream subscribes to a run. The caller must Close the stream when done.
func (r *RunsResource) Stream(ctx context.Context, runID uint64) *RunStream {
	streamCtx, cancel := context.WithCancel(ctx)
	s := &RunStream{events: make(chan RunEvent, 128), cancel: cancel}
	var closeOnce sync.Once
	finish := func() {
		closeOnce.Do(func() {
			close(s.events)
			// Release the derived context once the stream is terminal.
			if s.cancel != nil {
				s.cancel()
			}
		})
	}
	go func() {
		defer finish()
		var lastSeq uint64
		var lastEventAt time.Time
		emit := func(event RunEvent) bool {
			// Heartbeats are liveness-only and carry seq 0: they never enter
			// the replay buffer, so they must not be deduplicated against the
			// replay cursor. Sequenced events stay monotonic.
			if event.Seq != 0 {
				if event.Seq <= lastSeq {
					return false
				}
				lastSeq = event.Seq
			}
			lastEventAt = time.Now()
			if event.Type == RunEventFailed {
				message := event.ErrorMessage
				if message == "" {
					message = fmt.Sprintf("agent run failed: %s", event.ErrorCode)
				}
				s.setTerminal(&APIError{
					Code: event.ErrorCode, Message: message, Retryable: event.Retryable,
				})
			} else if event.Type.Terminal() {
				s.setTerminal(nil)
			}
			select {
			case s.events <- event:
			case <-streamCtx.Done():
				s.setTerminal(streamCtx.Err())
				return true
			}
			return event.Type.Terminal()
		}
		terminalFromRun := func() bool {
			run, err := r.Get(streamCtx, runID)
			if err != nil {
				if ctxErr := streamCtx.Err(); ctxErr != nil {
					s.setTerminal(ctxErr)
					return true
				}
				if runStreamTerminalError(err) {
					s.setTerminal(err)
					return true
				}
				s.setTransient(err)
				return false
			}
			s.clearTransient()
			var eventType RunEventType
			switch run.Status {
			case "completed":
				eventType = RunEventCompleted
			case "failed":
				eventType = RunEventFailed
			case "cancelled":
				eventType = RunEventCancelled
			default:
				return false
			}
			event := RunEvent{
				RunID: runID, Seq: lastSeq + 1, Type: eventType, Topic: run.Topic,
				AgentID: run.AgentID, ActorUserID: run.ActorUserID, TriggerMsgID: run.MsgID,
				Status: run.Status, ReplyMsgID: run.ReplyMsgID, ClientMessageID: run.ReplyClientMsgID,
				ErrorCode: run.ErrorCode, ErrorClass: run.ErrorClass, ErrorMessage: run.LastError,
				InputTokens: run.InputTokens, OutputTokens: run.OutputTokens,
				Citations:   run.Citations,
				TimestampMs: time.Now().UnixMilli(),
			}
			if run.RetryAfterAt != nil && !run.RetryAfterAt.IsZero() {
				event.RetryAfterAt = run.RetryAfterAt.UTC().Format(time.RFC3339)
			}
			return emit(event)
		}
		catchUp := func() bool {
			events, _, err := r.Events(streamCtx, runID, lastSeq)
			if err != nil {
				if ctxErr := streamCtx.Err(); ctxErr != nil {
					s.setTerminal(ctxErr)
					return true
				}
				if runStreamTerminalError(err) {
					s.setTerminal(err)
					return true
				}
				s.setTransient(err)
				return false
			}
			s.clearTransient()
			for _, event := range events {
				if emit(event) {
					return true
				}
			}
			// The replay buffer is bounded (15 minutes). If it expired while
			// the client was offline, recover the terminal state from the run.
			if len(events) == 0 && time.Since(lastEventAt) > 5*time.Second {
				return terminalFromRun()
			}
			return false
		}
		if catchUp() {
			return
		}
		var realtime <-chan RealtimeEvent
		cancelRealtime := func() {}
		if r.client != nil && r.client.Realtime != nil {
			realtime, cancelRealtime = r.client.Realtime.Subscribe()
		}
		defer cancelRealtime()
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-streamCtx.Done():
				s.setTerminal(streamCtx.Err())
				return
			case event, ok := <-realtime:
				if !ok {
					realtime = nil
					continue
				}
				if event.Type == RealtimeAgentRunEvent && event.RunEvent != nil && event.RunEvent.RunID == runID {
					if emit(*event.RunEvent) {
						return
					}
				}
			case <-ticker.C:
				// While realtime is healthy and events are arriving, the HTTP
				// replay is an unnecessary extra request. Poll only when the
				// socket is down or the stream has gone quiet.
				if realtime != nil && r.client != nil && r.client.Realtime != nil &&
					r.client.Realtime.IsConnected() && time.Since(lastEventAt) < 5*time.Second {
					continue
				}
				if catchUp() {
					return
				}
			}
		}
	}()
	return s
}
