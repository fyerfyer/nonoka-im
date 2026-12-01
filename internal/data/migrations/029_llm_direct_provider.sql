-- +goose Up
-- Direct OpenAI-compatible providers replace Bifrost as the LLM control plane.
-- This migration intentionally removes the gateway-managed virtual-key tables:
-- the encrypted key material cannot be reconstructed, and Nonoka now resolves
-- provider credentials from environment-backed key references.

DROP TABLE IF EXISTS gateway_key_cleanup;
DROP TABLE IF EXISTS platform_gateway_keys;
DROP TABLE IF EXISTS agent_gateway_keys;

-- The old unique index is on the full "<provider>/<model>" key. It must be
-- dropped before model_key is rewritten to the provider-local model id.
DROP INDEX IF EXISTS idx_model_catalog_key;

ALTER TABLE model_catalog
    ADD COLUMN IF NOT EXISTS base_url varchar(500) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS key_ref varchar(128) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS max_tokens_field varchar(32) NOT NULL DEFAULT 'max_tokens',
    ADD COLUMN IF NOT EXISTS reasoning_effort varchar(16) NOT NULL DEFAULT '';

-- gateway_model_key was the provider-local model id; model_key used to be
-- "<provider>/<id>". Keep only the upstream id.
UPDATE model_catalog
SET model_key = gateway_model_key
WHERE gateway_model_key <> '';

-- Collapse rows that now map to the same (provider, model_key). Keep the
-- lowest id and remap every agent/version reference before deleting the
-- duplicate.
CREATE TEMP TABLE model_catalog_dupes ON COMMIT DROP AS
SELECT m.id AS old_id, k.keep_id AS new_id
FROM model_catalog m
JOIN (
    SELECT provider, model_key, min(id) AS keep_id
    FROM model_catalog
    GROUP BY provider, model_key
) k ON k.provider = m.provider AND k.model_key = m.model_key
WHERE m.id <> k.keep_id;

UPDATE agents a
SET draft_model_id = d.new_id
FROM model_catalog_dupes d
WHERE a.draft_model_id = d.old_id;

UPDATE agent_versions v
SET model_id = d.new_id
FROM model_catalog_dupes d
WHERE v.model_id = d.old_id;

DELETE FROM model_catalog m
USING model_catalog_dupes d
WHERE m.id = d.old_id;

-- A row without a direct endpoint cannot run. Keep it for the operator to
-- repair instead of deleting historical references.
UPDATE model_catalog
SET enabled = false, curated = false
WHERE base_url = '';

CREATE UNIQUE INDEX IF NOT EXISTS idx_model_catalog_provider_key
    ON model_catalog (provider, model_key);

ALTER TABLE model_catalog
    DROP COLUMN IF EXISTS gateway_model_key,
    DROP COLUMN IF EXISTS last_synced_at;

-- Monthly quotas use the existing daily usage ledger. The range index makes
-- SUM over the current month a bounded scan of at most ~31 rows per scope key.
ALTER TABLE agent_quotas
    ADD COLUMN IF NOT EXISTS monthly_tokens bigint,
    ADD COLUMN IF NOT EXISTS monthly_cost_usd numeric(18, 8);

CREATE INDEX IF NOT EXISTS idx_agent_usage_daily_scope_key_day
    ON agent_usage_daily (scope, scope_key, day);

-- +goose Down
-- Irreversible on purpose: the dropped virtual-key tables contained encrypted
-- credentials that cannot be recovered, and provider routing is now stored in
-- model_catalog.base_url/key_ref. Restore from a backup if a rollback is
-- required.
