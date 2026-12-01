-- +goose Up
-- Queue scans must not grow with the total number of historical agent runs.
-- The previous replay query ordered every queued row by topic_seq and used a
-- hash anti-join over the whole table. This partial index gives the planner a
-- small, ordered candidate stream for the due-queued scan; session ordering is
-- still enforced by the (session_id, topic_seq, id, status) index.
CREATE INDEX IF NOT EXISTS idx_agent_runs_queued_due
    ON agent_runs (created_at, id)
    WHERE status = 'queued';

-- The worker reports queue depth and oldest age separately from claiming. A
-- partial index keeps those metric queries from scanning terminal history.
CREATE INDEX IF NOT EXISTS idx_agent_runs_queued_created
    ON agent_runs (created_at)
    WHERE status = 'queued';

-- New partial indexes start with no planner statistics. Analyze once so a
-- freshly migrated database does not fall back to a sequential scan until
-- autovacuum catches up.
ANALYZE agent_runs;

-- +goose Down
DROP INDEX IF EXISTS idx_agent_runs_queued_created;
DROP INDEX IF EXISTS idx_agent_runs_queued_due;
