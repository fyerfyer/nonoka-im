-- +goose Up
-- A side-effecting call is identified by its semantic arguments, not just the
-- model-provided tool_call_id. If the model retries the same write with a new
-- call ID inside one run, the ledger must still return the cached result. The
-- old (run_id, tool_call_id) unique index stays as a secondary collision guard.

-- Existing deployments may already contain duplicate semantic rows (the old
-- code allowed them). Keep the strongest recorded outcome per identity, then
-- fall back to the oldest row, so the unique index below can be created.
DELETE FROM agent_tool_invocations
WHERE id IN (
    SELECT id
    FROM (
        SELECT id,
               row_number() OVER (
                   PARTITION BY run_id, tool, args_hash
                   ORDER BY CASE status
                                WHEN 'completed' THEN 0
                                WHEN 'failed' THEN 1
                                ELSE 2
                            END,
                            id
               ) AS rn
        FROM agent_tool_invocations
    ) duplicates
    WHERE rn > 1
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_agent_tool_invocation_args
    ON agent_tool_invocations (run_id, tool, args_hash);

-- +goose Down
DROP INDEX IF EXISTS idx_agent_tool_invocation_args;
