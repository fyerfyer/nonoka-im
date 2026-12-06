# Raw load-test reports (local only)

This directory is the local scratch space for raw benchmark evidence: JSON/CSV reports, `summary.md`, `/metrics` snapshots, cgroup snapshots and CPU profiles. It is **not** a repository artifact collection.

- Raw runs are local evidence and are not committed. `.gitignore` ignores everything here except this README.
- Curated results, with environment, gates and interpretation, live in [`docs/benchmarks/reports/`](../../../docs/benchmarks/reports/).
- A curated report may name the local run directory it came from, but a name or path in a report does not mean the raw files are present in the repository.
- Keep token files (`tokens-*.csv`) local, mode `0600`, and delete them when they are no longer needed. Never commit credentials or profiles.
- Cleaning tracked files must not use `git clean -fdX` or `git rm -r` here: both can remove untracked local runs you still want to inspect.

New harnesses should continue writing to `test/loadtest/reports/<topic>-<timestamp>/`; the ignore rule keeps those runs out of `git status` by default.
