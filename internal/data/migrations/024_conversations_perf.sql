-- +goose NO TRANSACTION
-- +goose Up
-- Conversation list reads order by updated_at for one user. Replace the
-- single-column user index with a covering (user_id, updated_at) index so the
-- list query does not sort every conversation of the user.
--
-- CONCURRENTLY avoids an ACCESS EXCLUSIVE lock on the conversations table while
-- the index is built. Goose must not wrap this migration in a transaction.
DROP INDEX CONCURRENTLY IF EXISTS idx_conversations_user_updated;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_conversations_user_updated_at ON conversations (user_id, updated_at DESC);
-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS idx_conversations_user_updated_at;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_conversations_user_updated ON conversations (user_id);