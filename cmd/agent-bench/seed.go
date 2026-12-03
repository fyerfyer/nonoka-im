package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"

	"gorm.io/gorm"
)

const (
	agentIDOffset     int64 = 0
	botUserIDOffset   int64 = 2_000_000_000
	actorUserIDOffset int64 = 4_000_000_000
)

// benchIdentity is the namespace for one process run. Every row the bench
// writes carries one of these prefixes, which makes cleanup exact and safe.
type benchIdentity struct {
	id          string
	namePrefix  string
	runPrefix   string
	topicPrefix string
	baseID      int64
}

func newBenchIdentity() benchIdentity {
	now := time.Now().UTC()
	id := strconv.FormatInt(now.UnixNano(), 36) + "-" + strconv.FormatInt(int64(os.Getpid()), 36)
	return benchIdentity{
		id:          id,
		namePrefix:  "agent-bench-" + id + "-",
		runPrefix:   "agent-bench:" + id + ":run:",
		topicPrefix: "agent-bench:" + id + ":topic:",
		// Keep synthetic ids far away from serial user/agent ids while staying
		// inside int64. Runs seeded by one process stay in one contiguous range.
		baseID: 1_000_000_000_000 + now.UnixNano()%1_000_000_000_000,
	}
}

func (b benchIdentity) agentID(i int, hot bool) int64 {
	if hot {
		return b.baseID + agentIDOffset
	}
	return b.baseID + agentIDOffset + int64(i)
}

func (b benchIdentity) botUserID(i int, hot bool) int64 {
	if hot {
		return b.baseID + botUserIDOffset
	}
	return b.baseID + botUserIDOffset + int64(i)
}

func (b benchIdentity) actorID(i int) int64 {
	return b.baseID + actorUserIDOffset + int64(i)
}

func (b benchIdentity) topic(scope string, i int) string {
	return b.topicPrefix + scope + ":" + strconv.Itoa(i)
}

func (b benchIdentity) eventID(scope string, i int) string {
	return b.runPrefix + scope + ":" + strconv.Itoa(i)
}

// Row types below are private to the benchmark. They intentionally mirror only
// the columns needed for queue seeding; database defaults fill the rest.
type benchUser struct {
	ID       int64  `gorm:"column:id;primaryKey"`
	Username string `gorm:"column:username;size:50;not null"`
	Password string `gorm:"column:password;size:255;not null"`
	IsBot    bool   `gorm:"column:is_bot;not null"`
}

func (benchUser) TableName() string { return "users" }

type benchAgent struct {
	ID          int64     `gorm:"column:id;primaryKey"`
	BotUserID   int64     `gorm:"column:bot_user_id;not null"`
	OwnerUserID int64     `gorm:"column:owner_user_id;not null"`
	Name        string    `gorm:"column:name;size:100;not null"`
	Status      string    `gorm:"column:status;size:24;not null"`
	CreatedAt   time.Time `gorm:"column:created_at"`
	UpdatedAt   time.Time `gorm:"column:updated_at"`
}

func (benchAgent) TableName() string { return "agents" }

type benchSession struct {
	ID          uint64    `gorm:"column:id;primaryKey;autoIncrement"`
	AgentID     int64     `gorm:"column:agent_id;not null"`
	ActorUserID int64     `gorm:"column:actor_user_id;not null"`
	Topic       string    `gorm:"column:topic;size:128;not null"`
	UpdatedAt   time.Time `gorm:"column:updated_at"`
	CreatedAt   time.Time `gorm:"column:created_at"`
}

func (benchSession) TableName() string { return "agent_sessions" }

type benchRun struct {
	ID           uint64 `gorm:"column:id;primaryKey;autoIncrement"`
	EventID      string `gorm:"column:event_id;size:128;not null"`
	AgentID      int64  `gorm:"column:agent_id;not null"`
	AgentVersion int64  `gorm:"column:agent_version;not null;default:0"`
	SessionID    uint64 `gorm:"column:session_id"`
	ActorUserID  int64  `gorm:"column:actor_user_id;not null"`
	Topic        string `gorm:"column:topic;size:128;not null"`
	MsgID        int64  `gorm:"column:msg_id;not null"`
	TopicSeq     uint64 `gorm:"column:topic_seq;not null;default:0"`
	Status       string `gorm:"column:status;size:24;not null"`
	// The usage columns are nullable in the initial schema without a default.
	// Production inserts explicit zeroes through AgentRunRow; do the same so a
	// seeded run can be accumulated into by RecordUsageEvent.
	InputTokens  int64     `gorm:"column:input_tokens"`
	OutputTokens int64     `gorm:"column:output_tokens"`
	TotalTokens  int64     `gorm:"column:total_tokens"`
	CreatedAt    time.Time `gorm:"column:created_at"`
}

func (benchRun) TableName() string { return "agent_runs" }

// seedIdentities creates the users/agents an enqueue benchmark would have in
// production. They are written before the measured window.
func seedIdentities(ctx context.Context, db *gorm.DB, bench benchIdentity, runs int, hot bool) error {
	agentCount := runs
	if hot {
		agentCount = 1
	}
	now := time.Now()
	users := make([]benchUser, 0, agentCount+runs)
	for i := 0; i < agentCount; i++ {
		users = append(users, benchUser{
			ID:       bench.botUserID(i, hot),
			Username: bench.namePrefix + "b-" + strconv.Itoa(i),
			Password: "bench",
			IsBot:    true,
		})
	}
	for i := 0; i < runs; i++ {
		users = append(users, benchUser{
			ID:       bench.actorID(i),
			Username: bench.namePrefix + "u-" + strconv.Itoa(i),
			Password: "bench",
			IsBot:    false,
		})
	}
	if err := db.WithContext(ctx).CreateInBatches(users, identityBatchSize).Error; err != nil {
		return fmt.Errorf("insert users: %w", err)
	}

	agents := make([]benchAgent, 0, agentCount)
	for i := 0; i < agentCount; i++ {
		actorIndex := i
		if hot {
			actorIndex = 0
		}
		agents = append(agents, benchAgent{
			ID:          bench.agentID(i, hot),
			BotUserID:   bench.botUserID(i, hot),
			OwnerUserID: bench.actorID(actorIndex),
			Name:        bench.namePrefix + "a-" + strconv.Itoa(i),
			Status:      "draft",
			CreatedAt:   now,
			UpdatedAt:   now,
		})
	}
	if err := db.WithContext(ctx).CreateInBatches(agents, identityBatchSize).Error; err != nil {
		return fmt.Errorf("insert agents: %w", err)
	}
	return nil
}

// seedQueuedRuns bulk-inserts one session and one queued run per index. It is
// deliberately outside the measured phase and avoids Store.EnqueueRun so a
// 100k-deep poll test does not spend twenty minutes in session upserts. It
// returns the run ids in ascending order for the claim phase.
func seedQueuedRuns(ctx context.Context, db *gorm.DB, bench benchIdentity, runs int, hot bool) ([]uint64, error) {
	if runs >= 20_000 {
		fmt.Fprintf(os.Stderr, "agent-bench: seeding %d sessions and runs (one run per session)\n", runs)
	}
	now := time.Now()
	sessions := make([]benchSession, runs)
	for i := range sessions {
		sessions[i] = benchSession{
			AgentID:     bench.agentID(i, hot),
			ActorUserID: bench.actorID(i),
			Topic:       bench.topic("r", i),
			CreatedAt:   now,
			UpdatedAt:   now,
		}
	}
	if err := db.WithContext(ctx).CreateInBatches(sessions, seedBatchSize).Error; err != nil {
		return nil, fmt.Errorf("insert sessions: %w", err)
	}

	// GORM returns the generated ids for batch inserts. Fall back to a query
	// only if a driver does not populate them; the normal path avoids a full
	// scan of a shared integration-test table.
	sessionByTopic := make(map[string]uint64, len(sessions))
	missingSessionIDs := false
	for i := range sessions {
		if sessions[i].ID == 0 {
			missingSessionIDs = true
			break
		}
		sessionByTopic[sessions[i].Topic] = sessions[i].ID
	}
	if missingSessionIDs {
		var sessionRows []benchSession
		if err := db.WithContext(ctx).
			Select("id", "topic").
			Where("topic LIKE ?", bench.topicPrefix+"%").
			Find(&sessionRows).Error; err != nil {
			return nil, fmt.Errorf("load seeded sessions: %w", err)
		}
		sessionByTopic = make(map[string]uint64, len(sessionRows))
		for _, row := range sessionRows {
			sessionByTopic[row.Topic] = row.ID
		}
	}

	baseTime := now.Add(-time.Duration(runs) * time.Millisecond)
	queued := make([]benchRun, runs)
	for i := range queued {
		topic := bench.topic("r", i)
		sessionID, ok := sessionByTopic[topic]
		if !ok {
			return nil, fmt.Errorf("seeded session for topic %q was not found", topic)
		}
		queued[i] = benchRun{
			EventID:      bench.eventID("r", i),
			AgentID:      bench.agentID(i, hot),
			AgentVersion: 1,
			SessionID:    sessionID,
			ActorUserID:  bench.actorID(i),
			Topic:        topic,
			MsgID:        bench.baseID + int64(i),
			TopicSeq:     1,
			Status:       domain.RunQueued,
			CreatedAt:    baseTime.Add(time.Duration(i) * time.Millisecond),
		}
	}
	if err := db.WithContext(ctx).CreateInBatches(queued, seedBatchSize).Error; err != nil {
		return nil, fmt.Errorf("insert runs: %w", err)
	}
	if err := db.WithContext(ctx).Exec("ANALYZE agent_runs").Error; err != nil {
		return nil, fmt.Errorf("analyze seeded runs: %w", err)
	}

	ids := make([]uint64, runs)
	missingRunIDs := false
	for i := range queued {
		ids[i] = queued[i].ID
		if ids[i] == 0 {
			missingRunIDs = true
			break
		}
	}
	if missingRunIDs {
		ids = ids[:0]
		if err := db.WithContext(ctx).Model(&benchRun{}).
			Where("event_id LIKE ?", bench.runPrefix+"%").
			Order("id ASC").
			Pluck("id", &ids).Error; err != nil {
			return nil, fmt.Errorf("load seeded run ids: %w", err)
		}
	}
	if len(ids) != runs {
		return nil, fmt.Errorf("seeded %d runs, want %d", len(ids), runs)
	}
	return ids, nil
}

func verifyRuns(ctx context.Context, db *gorm.DB, ids []uint64) (running, queued, duplicates int64, err error) {
	const verifyBatch = 1000
	for start := 0; start < len(ids); start += verifyBatch {
		end := start + verifyBatch
		if end > len(ids) {
			end = len(ids)
		}
		var row struct {
			Running    int64 `gorm:"column:running"`
			Queued     int64 `gorm:"column:queued"`
			Duplicates int64 `gorm:"column:duplicates"`
		}
		err = db.WithContext(ctx).Model(&benchRun{}).
			Select(`
				count(*) FILTER (WHERE status = ?) AS running,
				count(*) FILTER (WHERE status = ?) AS queued,
				count(*) FILTER (WHERE attempts > 1) AS duplicates`,
				domain.RunRunning, domain.RunQueued,
			).
			Where("id IN ?", ids[start:end]).
			Scan(&row).Error
		if err != nil {
			return 0, 0, 0, err
		}
		running += row.Running
		queued += row.Queued
		duplicates += row.Duplicates
	}
	return running, queued, duplicates, nil
}

// cleanupBench deletes only rows created under this process's prefixes. It
// never drops tables and never deletes rows by id range alone.
func cleanupBench(ctx context.Context, db *gorm.DB, bench benchIdentity) (map[string]int64, error) {
	specs := []struct {
		name  string
		query string
		args  []any
	}{
		// Usage rows have no text marker of their own. Resolve them through the
		// seeded runs and identities before those rows are deleted.
		{
			"agent_usage_events",
			"DELETE FROM agent_usage_events WHERE run_id IN (SELECT id FROM agent_runs WHERE event_id LIKE ?)",
			[]any{bench.runPrefix + "%"},
		},
		{
			"agent_usage_daily",
			`DELETE FROM agent_usage_daily
			 WHERE (scope = 'user' AND scope_key IN (SELECT id::text FROM users WHERE username LIKE ?))
			    OR (scope = 'agent' AND scope_key IN (SELECT id::text FROM agents WHERE name LIKE ?))`,
			[]any{bench.namePrefix + "%", bench.namePrefix + "%"},
		},
		{"agent_queue_heads", "DELETE FROM agent_queue_heads WHERE agent_id IN (SELECT DISTINCT agent_id FROM agent_runs WHERE event_id LIKE ?)", []any{bench.runPrefix + "%"}},
		{"agent_runs", "DELETE FROM agent_runs WHERE event_id LIKE ?", []any{bench.runPrefix + "%"}},
		{"agent_sessions", "DELETE FROM agent_sessions WHERE topic LIKE ?", []any{bench.topicPrefix + "%"}},
		{"agents", "DELETE FROM agents WHERE name LIKE ?", []any{bench.namePrefix + "%"}},
		{"users", "DELETE FROM users WHERE username LIKE ?", []any{bench.namePrefix + "%"}},
	}
	counts := make(map[string]int64, len(specs))
	var errs []error
	for _, spec := range specs {
		res := db.WithContext(ctx).Exec(spec.query, spec.args...)
		if res.Error != nil {
			errs = append(errs, fmt.Errorf("delete %s: %w", spec.name, res.Error))
			continue
		}
		counts[spec.name] = res.RowsAffected
	}
	return counts, errors.Join(errs...)
}
