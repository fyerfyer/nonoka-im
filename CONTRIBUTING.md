# Contributing to Nonoka IM

Thanks for taking the time to contribute. This repository is a Go IM system
with a Next.js web client and a Go SDK. Please keep changes small, tested and
consistent with the architecture rules in [`AGENTS.md`](AGENTS.md).

By contributing you agree that your contributions are licensed under the
project's [MIT License](LICENSE), and you agree to follow the
[Code of Conduct](CODE_OF_CONDUCT.md).

## Prerequisites

- Go 1.25
- Docker with Compose (integration tests use real PostgreSQL, Redis, MongoDB,
  Kafka and OpenFGA)
- Node.js 20/22 and pnpm 10 for `web/app`
- Protocol Buffers tooling and `wire` only if you change proto or DI code; run
  `make init` once to install the pinned tools.

Secrets belong in a local `.env`, which is ignored by git. Never commit API
keys, tokens or generated credentials.

## Workflow

1. Fork the repository and create a topic branch:
   `feat/<topic>`, `fix/<topic>`, `refactor/<topic>`, `test/<topic>` or
   `chore/<topic>`. Do not use phase labels in branch names.
2. Make the change and add tests. Functional changes must be exercised against
   the real infrastructure in `docker-compose.test.yml`, not only mocks.
3. Run the relevant checks before opening a pull request.

```bash
gofmt -w $(git ls-files '*.go')
go vet ./...
make test-arch
make check-wire           # verifies cmd/nonoka-im/wire_gen.go is current
make test                 # starts test dependencies and runs the suite

cd web/app
pnpm install --frozen-lockfile
pnpm lint
pnpm exec tsc --noEmit
pnpm build
```

If you only need one integration group, use `make test-auth`,
`make test-gateway`, `make test-gateway-concurrent`, `make test-kafka` or
`make test-release-gate` after `make test-deps-up`. Agent live tests read
`DEEPSEEK_API_KEY` from the repository-root `.env`; do not put the key in code
or commit `.env`.

## Generated code and schema changes

- Change `api/**/*.proto`, then run `make api`.
- Change `internal/**/*.proto` config schemas, then run `make config`.
- Change Wire providers, then run `make generate` (or `make all`);
  `make check-wire` must leave `cmd/nonoka-im/wire_gen.go` unchanged.
- If the web client consumes a changed API, run `pnpm proto:gen` in `web/app`
  and review the `lib/proto/` diff. CI does not verify this drift.
- Database migrations live in `internal/data/migrations`; keep them forward
  only and do not edit an already released migration.
- Optional vulnerability scan: `make vulncheck` (network-dependent, not part of
  the default CI gate).

## Architecture boundaries

The short version (full rules in [`AGENTS.md`](AGENTS.md)):

- `internal/service` is transport adaptation only; it must not import
  `internal/data/*` or `internal/im/storage`.
- Business rules belong in `internal/biz`, `internal/im/app`,
  `internal/agent/app` or `internal/bot/app`.
- `internal/data` implements repositories; do not import `service` or `api`.
- Add new Agent tools in `internal/agent/tools/catalog` and
  `internal/agent/tools/builtin`; do not add a second agent loop.
- Kafka jobs are composed from `internal/<domain>/{app,consumer,worker}`;
  `cmd/*` only wires configuration, dependencies and lifecycle.

## Pull requests

A good pull request includes:

- a clear description of the problem and the chosen approach;
- the tests that cover the change and the commands you ran;
- screenshots or a short recording for UI changes;
- documentation updates when behavior, configuration, deployment or public
  APIs change;
- no unrelated formatting or generated-file churn.

Use conventional commit messages (`feat:`, `fix:`, `docs:`, `test:`,
`refactor:`, `chore:`) where practical. CI runs `gofmt`, `go vet`, the Wire
drift check, the Docker build, the Go test suite with real test dependencies,
TypeScript checking, `pnpm lint` and the production web build. Maintainers
follow [`docs/release.md`](docs/release.md) for tagged releases.

## Documentation

Current design and operations docs live in `docs/`; historical refactor and
review notes live in `docs/history/` and may not match the code. When docs and
code disagree, fix the docs in the same pull request as the code change.

## Reporting security issues

Do not open a public issue for a vulnerability. Follow
[`SECURITY.md`](SECURITY.md).
