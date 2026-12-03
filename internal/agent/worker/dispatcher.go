package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/app"
	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentmetrics "github.com/fyerfyer/nonoka-im/internal/agent/metrics"
	"github.com/fyerfyer/nonoka-im/internal/authz"
	"github.com/fyerfyer/nonoka-im/internal/messaging"
	"github.com/fyerfyer/nonoka-im/internal/topic"

	"github.com/go-kratos/kratos/v2/log"
)

// Dispatcher resolves a trigger event to active agents and records queued
// runs. It performs only short reads so the Kafka consumer can commit offsets
// before any model work starts.
type Dispatcher struct {
	Store      DispatcherStore
	Authorizer DispatcherAuthorizer
	Reader     app.MessageReader
	Quota      *app.QuotaService
	Notifier   *app.QuotaNotifier
	Metrics    *agentmetrics.Metrics
	Log        *log.Helper
}

func (d *Dispatcher) Dispatch(ctx context.Context, ev messaging.MessageEvent) error {
	if ev.SenderID <= 0 || ev.Topic == "" {
		return fmt.Errorf("invalid agent event: sender and topic required")
	}
	if err := d.Authorizer.CanAccessTopic(ctx, ev.SenderID, ev.Topic); err != nil {
		if isDenied(err) {
			return nil
		}
		return fmt.Errorf("event actor topic authorization failed: %w", err)
	}
	// Verify the trigger message is visible to the actor before creating work.
	if _, err := d.Reader.MessageForUser(ctx, ev.SenderID, ev.Topic, ev.MsgID); err != nil {
		return fmt.Errorf("load trigger message: %w", err)
	}
	var botIDs []int64
	switch topic.ParseType(ev.Topic) {
	case topic.TypeP2P:
		x, y, err := topic.ExtractUserIDsFromP2PTopic(ev.Topic)
		if err != nil {
			return err
		}
		if x == ev.SenderID {
			botIDs = []int64{y}
		} else if y == ev.SenderID {
			botIDs = []int64{x}
		}
	case topic.TypeGroup:
		botIDs = ev.MentionedAgentIDs
	}
	agents, err := d.Store.ActiveAgentsByBot(ctx, botIDs)
	if err != nil {
		return err
	}
	agentByID := make(map[int64]domain.Agent, len(agents))
	candidates := make([]*domain.AgentRun, 0, len(agents))
	for _, agent := range agents {
		if ev.SenderID == agent.BotUserID {
			continue
		}
		agentByID[agent.ID] = agent
		candidates = append(candidates, &domain.AgentRun{
			EventID: ev.EventID, AgentID: agent.ID, AgentVersion: agent.CurrentVersion,
			ActorUserID: ev.SenderID, Topic: ev.Topic, MsgID: ev.MsgID, TopicSeq: ev.TopicSeq,
			RunClass: domain.RunClassInteractive,
			Status:   domain.RunQueued, CreatedAt: time.Now(),
		})
	}
	if len(candidates) == 0 {
		return nil
	}
	if d.Quota == nil {
		for _, candidate := range candidates {
			if _, err := d.Store.EnqueueRun(ctx, candidate); err != nil {
				return fmt.Errorf("enqueue run for agent %d: %w", candidate.AgentID, err)
			}
			d.observeRunCreated(candidate, ev)
		}
		return nil
	}
	results, err := d.Quota.AdmitBatch(ctx, candidates)
	if err != nil {
		return fmt.Errorf("batch quota admit: %w", err)
	}
	for _, result := range results {
		run := result.Run
		if run == nil {
			continue
		}
		agent, ok := agentByID[run.AgentID]
		if !ok {
			continue
		}
		if result.QuotaErr != nil {
			if result.QuotaErr.Metric == "queued_runs" {
				if derr := d.Quota.Defer(ctx, run, result.QuotaErr.RetryAt); derr != nil {
					return fmt.Errorf("defer run for agent %d: %w", run.AgentID, derr)
				}
				d.notify(ctx, agent, run, ev, result.QuotaErr.Message)
				continue
			}
			if rerr := d.Quota.Reject(ctx, run, "quota_exceeded", "quota", result.QuotaErr, &result.QuotaErr.RetryAt); rerr != nil {
				return fmt.Errorf("record quota rejection for agent %d: %w", run.AgentID, rerr)
			}
			d.notify(ctx, agent, run, ev, result.QuotaErr.Message)
			continue
		}
		if !result.Created {
			continue
		}
		d.observeRunCreated(run, ev)
	}
	return nil
}

// observeRunCreated records the event-to-run-creation delay. The helper skips
// missing or future event timestamps so clock skew cannot produce a negative
// latency sample.
func (d *Dispatcher) observeRunCreated(run *domain.AgentRun, ev messaging.MessageEvent) {
	if d.Metrics == nil || run == nil {
		return
	}
	age, ok := triggerEventAge(ev, time.Now())
	if !ok {
		return
	}
	d.Metrics.ObserveDispatchEventAge(run.RunClass, age.Seconds())
}

func (d *Dispatcher) notify(ctx context.Context, agent domain.Agent, run *domain.AgentRun, ev messaging.MessageEvent, message string) {
	if d.Notifier == nil {
		return
	}
	d.Notifier.Notify(ctx, agent.ID, agent.BotUserID, ev.SenderID, ev.Topic, ev.EventID, "quota_exceeded", message)
}

func isDenied(err error) bool {
	return errors.Is(err, authz.ErrDenied)
}
