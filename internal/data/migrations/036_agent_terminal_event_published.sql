-- +goose Up
-- terminal_event_at is the publish lease/claim; terminal_event_published_at is
-- the durable success marker. The repair scan looks only at the latter, so a
-- crash or publish failure after claiming can be retried.
ALTER TABLE agent_runs ADD COLUMN IF NOT EXISTS terminal_event_published_at timestamptz;

-- Runs that were already terminal before this feature (or that were claimed by
-- an earlier build) must not be re-published after upgrade. Mark every existing
-- terminal run as published; only terminal events produced after this migration
-- enter the repair scan.
UPDATE agent_runs
SET terminal_event_at = COALESCE(finished_at, now()),
    terminal_event_published_at = COALESCE(finished_at, now())
WHERE status IN ('completed', 'failed', 'cancelled')
  AND terminal_event_published_at IS NULL;

-- Replace the 035 index (which keyed on the claim) with one that keys on the
-- missing success marker.
DROP INDEX IF EXISTS idx_agent_runs_terminal_event_pending;
CREATE INDEX IF NOT EXISTS idx_agent_runs_terminal_event_pending
    ON agent_runs (finished_at)
    WHERE terminal_event_published_at IS NULL
      AND status IN ('completed', 'failed', 'cancelled');

-- +goose Down
DROP INDEX IF EXISTS idx_agent_runs_terminal_event_pending;
ALTER TABLE agent_runs DROP COLUMN IF EXISTS terminal_event_published_at;
