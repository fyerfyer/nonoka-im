# Historical documents

These files record past refactors, reviews and benchmarks. They are kept for
context only and **may not match the current code, schema or deployment**.

Current design and operations documentation lives in the parent directory:

- [`docs/architecture.md`](../architecture.md) — enforced package boundaries and application types.
- [`docs/api-contract.md`](../api-contract.md) — error, pagination and idempotency contracts.
- [`docs/bot-protocol.md`](../bot-protocol.md) — External Bot Protocol v1.
- [`docs/operations.md`](../operations.md) — deployment, health, benchmarks and
  known limits.
- [`docs/benchmarks.md`](../benchmarks.md) — benchmark methodology and report
  index.
- [`docs/hot-group-fanout.md`](../hot-group-fanout.md) — group fan-out batching
  and ordered lanes.
- [`docs/search-backend.md`](../search-backend.md) — search backends.
- [`docs/pgbouncer-sizing.md`](../pgbouncer-sizing.md) — PostgreSQL connection
  budget.
- [`docs/perf-gates-2026-12.md`](../perf-gates-2026-12.md) — current perf gate
  runbook.
- [`docs/agent-loadtest.md`](../agent-loadtest.md) — Agent end-to-end load test.
- [`docs/agent-scheduling.md`](../agent-scheduling.md) — Agent queue fairness.
- [`docs/agent-retention.md`](../agent-retention.md) — Agent data retention.

Contents:

| File | What it is |
| --- | --- |
| `AGENT_REFACTOR.md` | Agent platform refactor plan, including the removal of the old Bifrost gateway and the direct-provider migration. |
| `agent-concurrency-2026-12.md` | Agent queue/claim concurrency lab notes and probe baseline. |
| `im-hardening-2026-12.md` | IM correctness/durability hardening review and the scale gate that followed it. |
| `performance-report-2026-06.md` | June 2026 single-node load-test baseline, moved here from `test/loadtest/` because it is superseded by the 2026-11 report. |

Phase-specific plans (`REFACTOR.md`, `docs/TODO.md`) were removed once their
work landed; use `AGENTS.md` and the current docs above for the architecture.
