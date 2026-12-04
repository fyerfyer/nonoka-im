-- +goose Up
-- Exactly one process may publish the terminal run event. The gateway (admin
-- cancel/skip) and agent-worker (completion/failure/sweeper) are separate
-- broadcasters, so an in-memory "stream closed" flag is not enough to prevent
-- duplicate terminal events in Redis replay.
ALTER TABLE agent_runs ADD COLUMN IF NOT EXISTS terminal_event_at timestamptz;

-- +goose Down
ALTER TABLE agent_runs DROP COLUMN IF EXISTS terminal_event_at;
