// Package fakeruntime provides a deterministic Agent runtime for replica and
// queue load tests. It must only be enabled explicitly (AGENT_FAKE_RUNTIME=1)
// and is never selected by the normal worker configuration.
package fakeruntime

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

// Runtime returns a short deterministic answer after an optional delay.
type Runtime struct {
	Delay time.Duration
}

func New(delay time.Duration) *Runtime {
	if delay < 0 {
		delay = 0
	}
	return &Runtime{Delay: delay}
}

func (r *Runtime) Run(ctx context.Context, in port.Input) (port.Result, error) {
	return r.finish(ctx, in)
}

func (r *Runtime) Resume(ctx context.Context, in port.ResumeInput) (port.Result, error) {
	return r.finish(ctx, in.Input)
}

func (r *Runtime) finish(ctx context.Context, in port.Input) (port.Result, error) {
	if r.Delay > 0 {
		timer := time.NewTimer(r.Delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return port.Result{}, ctx.Err()
		case <-timer.C:
		}
	}
	answer := fmt.Sprintf("fake agent answer for run %d", in.RunID)
	if in.OnEvent != nil {
		for _, part := range split(answer) {
			in.OnEvent(port.StreamEvent{Type: port.EventDelta, Delta: part})
		}
	}
	usage := port.Usage{InputTokens: 32, OutputTokens: 8, TotalTokens: 40}
	if in.Guard != nil {
		if err := in.Guard.BeforeModel(ctx, 1); err != nil {
			return port.Result{}, err
		}
		if err := in.Guard.AfterModel(ctx, usage); err != nil {
			return port.Result{}, err
		}
	}
	return port.Result{Text: answer, Status: port.StatusCompleted, Usage: usage}, nil
}

func split(text string) []string {
	words := strings.Fields(text)
	if len(words) == 0 {
		return []string{text}
	}
	out := make([]string, 0, len(words))
	for i, word := range words {
		if i > 0 {
			word = " " + word
		}
		out = append(out, word)
	}
	return out
}
