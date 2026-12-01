-- +goose Up
-- Ensure the queue partial indexes have planner statistics immediately after
-- the migration that creates them. Without this, a freshly migrated database
-- can fall back to a sequential scan until autovacuum analyzes the table.
ANALYZE agent_runs;

-- +goose Down
SELECT 1;
