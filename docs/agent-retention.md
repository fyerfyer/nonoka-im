# Agent retention and archival

Retention keeps the agent tables bounded without affecting live IM messages or
chat history. Runs, execution state and usage accounting have separate windows,
because cost reporting must outlive the run rows it describes.

## Defaults

| Data | Default | Notes |
| --- | --- | --- |
| Terminal runs (`completed` / `failed` / `cancelled`) | 180 days | Cutoff uses `COALESCE(finished_at, created_at)` so runs that never got a `finished_at` are still eligible. |
| `agent_turns` | same as runs, opt-in | `IncludeTurns=false` by default. Turns feed live session context; deleting them can remove history from a long-lived session. |
| `agent_usage_events` | 365 days | Purged independently by `created_at`; monthly quota windows and cost audits need the longer window. |
| Batch size | 500 | Clamped to `[1, 5000]`. A pass handles one bounded batch; the job loops until a batch returns zero. |

The constants live in `internal/agent/domain/retention.go`
(`DefaultRunRetentionDays`, `DefaultUsageRetentionDays`,
`DefaultRetentionBatchSize`, `MaxRetentionBatchSize`). The maintenance job owns
the effective configuration and offsets the cutoff from `now`.

## Safe operating order

For every closed day:

1. Reconcile `agent_usage_daily` from `agent_usage_events`
   (`ReconcileUsageDaily`). This recomputes `input_tokens`, `output_tokens` and
   `cost_usd` only; `runs` is admission bookkeeping and is never modified.
2. Only then purge usage events older than the retention cutoff.

Reconciling a day after its events were deleted is destructive: the recompute
will reset that day's token/cost totals to zero. Never reconcile a day whose
events are already outside the usage retention window.

Run retention is independent of usage events. Deleting a run leaves its
`agent_usage_events` rows intact; `run_id` is not a foreign key and may become
dangling by design.

## Delete semantics

`internal/data/agent.Store.DeleteExpiredTerminalRuns`:

- selects terminal runs older than the cutoff with
  `ORDER BY COALESCE(finished_at, created_at), id LIMIT ? FOR UPDATE SKIP LOCKED`;
- deletes `agent_run_citations`, `agent_run_steps`, `agent_tool_invocations`,
  `agent_approvals`, `agent_checkpoints`, and optionally `agent_turns` in the
  same transaction as the run row;
- rechecks terminal status and cutoff in the final `DELETE`;
- never deletes queued, running or `waiting_approval` runs;
- is idempotent and safe to run from more than one worker (each worker locks a
  disjoint batch).

`DeleteUsageEventsBefore` uses the same bounded/SKIP LOCKED pattern on
`agent_usage_events.created_at`.

Deleting runs or turns does not delete `agent_sessions`,
`agent_context_snapshots` or IM messages. Session compaction/cleanup is a
separate concern; only run-scoped execution state is removed here.

## Dry run and stats

Set `DryRun: true` to count the candidate run rows and their child rows without
deleting or archiving anything. `DeleteUsageEventsBefore` has a `dryRun`
argument with the same behavior. `RetentionStats` returns
`pg_total_relation_size`, the `pg_class.reltuples` estimate and the oldest
retained timestamp for every table touched by retention; the `agent_runs` age
covers terminal rows only.

## Archive

Archive is optional. When the archive hook is `nil`, deletion is permanent.
`app.FileArchiver` writes one `*.ndjson.gz` file per batch into a configured
directory. Each line is:

```json
{"kind":"run|step|citation|tool_invocation|approval|checkpoint|turn","run_id":123,"data":{...}}
```

The archive is written inside the delete transaction and before any `DELETE`.
If the archiver returns an error the transaction rolls back and no rows are
lost. Checkpoint rows are archived as metadata only (`state_bytes`,
`checkpoint_id`, timestamps); the opaque Eino `state` bytea is not copied.
Files are fsynced and atomically renamed. A commit failure after a successful
archive can leave a duplicate file on retry, so archive readers must deduplicate
by `run_id`.

Migration `030_agent_retention.sql` builds plain indexes inside the goose
transaction, matching the existing migration style. On a very large live table,
apply it during a low-write window or build the indexes concurrently out of
band first; `CREATE INDEX IF NOT EXISTS` then becomes a no-op.

Suggested deployment: a dedicated volume with `0700` permissions and an
off-host copy/retention policy, because run rows and turns contain prompts and
conversation excerpts.

## Partition evaluation

Do not partition yet. Re-evaluate when any of these hold for a sustained period:

- `agent_runs` exceeds roughly 50M rows or 100 GB, or the retention job
  consistently deletes more than 1M rows/day;
- terminal-run delete batches take >5s and autovacuum cannot keep up with dead
  tuples, or the retention index no longer fits in memory;
- `agent_usage_events` exceeds roughly 100M rows or monthly quota lookups start
  scanning more than one month of rows.

When that happens, prefer monthly range partitioning:

- `agent_usage_events`: partition directly by `created_at`.
- `agent_runs`: the current cutoff expression cannot be a partition key. Add a
  stored generated column and partition on it:

```sql
ALTER TABLE agent_runs
    ADD COLUMN retention_at timestamptz
    GENERATED ALWAYS AS (COALESCE(finished_at, created_at)) STORED;

-- New parent table (offline migration); keep the old table as a child while
-- backfilling, then attach/detach partitions.
CREATE TABLE agent_runs_partitioned (LIKE agent_runs INCLUDING ALL)
    PARTITION BY RANGE (retention_at);

CREATE TABLE agent_runs_2026_01 PARTITION OF agent_runs_partitioned
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
```

Child tables (`agent_run_steps`, `agent_tool_invocations`, `agent_approvals`,
`agent_checkpoints`, `agent_turns`) have no foreign keys, so partition retention
must either keep deleting by `run_id` or partition them by run-ID ranges. Avoid
adding FKs during the migration: they would make detaching old partitions
expensive.
