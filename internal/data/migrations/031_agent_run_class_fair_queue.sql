-- +goose Up
-- Phase 3: isolate interactive and batch execution, and make queued-run
-- selection fair across agents. A hot agent must not occupy the candidate
-- window while other agents wait.

ALTER TABLE agent_runs
    ADD COLUMN IF NOT EXISTS run_class varchar(16) NOT NULL DEFAULT 'interactive';

-- The fair scheduler claims per class and per agent. The old global FIFO index
-- is kept for the explicit FIFO fallback, but the hot paths use these partial
-- indexes.
CREATE INDEX IF NOT EXISTS idx_agent_runs_queued_class_due
    ON agent_runs (run_class, created_at, id)
    WHERE status = 'queued';

CREATE INDEX IF NOT EXISTS idx_agent_runs_queued_agent_due
    ON agent_runs (agent_id, run_class, created_at, id)
    WHERE status = 'queued';

-- The old global FIFO index is no longer used by the worker. The fair path
-- uses idx_agent_runs_queued_class_due; the explicit FIFO fallback filters by
-- class and can use the same index.
DROP INDEX IF EXISTS idx_agent_runs_queued_due;

-- One virtual queue per (agent, class). queued_count lets the scheduler skip
-- empty heads without scanning agent_runs; last_claimed_at rotates agents in
-- round-robin order. The repair loop reconciles the count with the source of
-- truth (agent_runs.status = 'queued').
CREATE TABLE IF NOT EXISTS agent_queue_heads (
    agent_id        bigint      NOT NULL,
    run_class       varchar(16) NOT NULL,
    queued_count    integer     NOT NULL DEFAULT 0 CHECK (queued_count >= 0),
    last_claimed_at timestamptz,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent_id, run_class)
);

CREATE INDEX IF NOT EXISTS idx_agent_queue_heads_lru
    ON agent_queue_heads (run_class, last_claimed_at ASC NULLS FIRST, agent_id);

INSERT INTO agent_queue_heads (agent_id, run_class, queued_count, updated_at)
SELECT agent_id, run_class, count(*), now()
FROM agent_runs
WHERE status = 'queued'
GROUP BY agent_id, run_class
ON CONFLICT (agent_id, run_class) DO UPDATE
SET queued_count = EXCLUDED.queued_count,
    updated_at = now();

ANALYZE agent_runs;
ANALYZE agent_queue_heads;

-- +goose Down
CREATE INDEX IF NOT EXISTS idx_agent_runs_queued_due
    ON agent_runs (created_at, id)
    WHERE status = 'queued';
DROP TABLE IF EXISTS agent_queue_heads;
DROP INDEX IF EXISTS idx_agent_runs_queued_agent_due;
DROP INDEX IF EXISTS idx_agent_runs_queued_class_due;
ALTER TABLE agent_runs DROP COLUMN IF EXISTS run_class;
