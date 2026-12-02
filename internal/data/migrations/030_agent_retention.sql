-- +goose Up
-- Agent retention indexes. Terminal-run cleanup sorts by the age of
-- COALESCE(finished_at, created_at), so the partial expression index keeps the
-- scan bounded without indexing queued/running rows.
CREATE INDEX IF NOT EXISTS idx_agent_runs_terminal_retention
    ON agent_runs (COALESCE(finished_at, created_at), id)
    WHERE status IN ('completed', 'failed', 'cancelled');

-- Usage events are purged independently of runs so daily accounting survives
-- run cleanup. (created_at, id) matches both the cutoff scan and the batched
-- delete ordering used by the retention job.
CREATE INDEX IF NOT EXISTS idx_agent_usage_events_created_at
    ON agent_usage_events (created_at, id);

-- Turns are retained by default because they feed live session context, but
-- this index keeps oldest-age reporting cheap and supports an explicit
-- turn-only purge if an operator opts in.
CREATE INDEX IF NOT EXISTS idx_agent_turns_created_at
    ON agent_turns (created_at);

-- +goose Down
DROP INDEX IF EXISTS idx_agent_turns_created_at;
DROP INDEX IF EXISTS idx_agent_usage_events_created_at;
DROP INDEX IF EXISTS idx_agent_runs_terminal_retention;
