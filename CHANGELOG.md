# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project aims
to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Open-source contribution, security and release documentation.
- SDK `Close` is deterministic and bounded; conversation/topic-gap caches are
  bounded LRUs.
- Gateway `/healthz` and `/readyz`; optional `OBSERVABILITY_METRICS_TOKEN`.
- Agent outbox-publish age and dispatch-event age metrics, plus Kafka
  `traceparent` propagation from the gateway to msgworker spans.
- `scripts/sdk-import-smoke.sh` / `make test-sdk-import` for external module
  import verification.

### Changed

- Converged the root README and AGENTS guide on the current module path
  (`github.com/fyerfyer/nonoka-im`) and the modular-monolith + job-worker
  architecture.
- CI now checks Go formatting, runs the frontend linter and verifies the SDK
  import path.
- Agent replica matrix now drains Kafka lag and `agent_runs` between
  combinations and reports before/after metric deltas.

### Removed

- Dead Bifrost auth helper and stale `delivery_status` sharding references.
- Deprecated `msgworker.group_batch_timeout`; renamed consumer worker settings
  to `consumer_workers` and `consumer_inflight_per_worker`.
- Obsolete phase/refactor documents moved to `docs/history/`.

## [0.1.0] - TBD

Initial open-source release placeholder. Final contents, date and migration
notes will be recorded here when the first public tag is cut.

## [1.0.0] - TBD

Reserved for the first stable public API release. No compatibility promise is
made before this tag.
