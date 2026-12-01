-- +goose Up
-- The reply reconciler scans completed runs that still lack the durable IM
-- msg_id. A partial index keeps that scan bounded to unresolved replies
-- instead of walking the full run history.
CREATE INDEX IF NOT EXISTS idx_agent_runs_pending_reply
    ON agent_runs (id)
    WHERE status = 'completed' AND reply_msg_id = 0 AND reply_client_msg_id <> '';

-- +goose Down
DROP INDEX IF EXISTS idx_agent_runs_pending_reply;
