-- +goose Up
-- The terminal-event reconciler scans recent terminal runs whose event was
-- never claimed (crash between the status write and publish, or a Redis
-- outage). A partial index keeps that repair query cheap.
CREATE INDEX IF NOT EXISTS idx_agent_runs_terminal_event_pending
    ON agent_runs (finished_at)
    WHERE terminal_event_at IS NULL
      AND status IN ('completed', 'failed', 'cancelled');

-- +goose Down
DROP INDEX IF EXISTS idx_agent_runs_terminal_event_pending;
