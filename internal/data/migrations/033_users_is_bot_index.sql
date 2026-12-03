-- +goose Up
-- Bot lookups are on the IM hot path for P2P/mention classification. A partial
-- index keeps the common human-user scan out of the bot lookup.
CREATE INDEX IF NOT EXISTS idx_users_is_bot
    ON users (id)
    WHERE is_bot;

-- +goose Down
DROP INDEX IF EXISTS idx_users_is_bot;
