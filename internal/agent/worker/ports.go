package worker

import (
	"context"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

// RunQueue is the replay loop's narrow persistence surface.
type RunQueue interface {
	QueuedRuns(ctx context.Context, limit int) ([]domain.AgentRun, error)
	QueuedRunsClassic(ctx context.Context, class string, limit int) ([]domain.AgentRun, error)
	QueuedRunsFair(ctx context.Context, class string, headLimit, perAgent, limit int) (domain.FairCandidates, error)
	TouchQueueHeads(ctx context.Context, class string, agentIDs []int64) error
	QueueStats(ctx context.Context) (queued int64, oldestAge time.Duration, err error)
	QueueStatsForClass(ctx context.Context, class string) (queued int64, oldestAge time.Duration, err error)
	QueueHeadCount(ctx context.Context, class string) (int64, error)
}

// DispatcherStore resolves trigger targets and records queued runs.
// DispatcherAuthorizer is the narrow topic authorization surface used while
// dispatching trigger events.
type DispatcherAuthorizer interface {
	CanAccessTopic(ctx context.Context, userID int64, topic string) error
}

type DispatcherStore interface {
	ActiveAgentsByBot(ctx context.Context, ids []int64) ([]domain.Agent, error)
	EnqueueRun(ctx context.Context, candidate *domain.AgentRun) (bool, error)
}
