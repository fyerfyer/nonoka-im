# Release checklist

This is a manual checklist for a tagged release. CI verifies formatting, Wire
drift, the Docker build and the test suite, but publishing an image or a Git
tag is intentionally a maintainer action: the repository does not ship a
fragile auto-publish workflow.

## 1. Freeze and changelog

- [ ] `CHANGELOG.md` has an `Unreleased` section covering every user-visible
      change, security fix, configuration change and migration.
- [ ] Move `Unreleased` entries under `## [x.y.z] - YYYY-MM-DD` and leave a
      fresh empty `Unreleased` section.
- [ ] Confirm the supported-version wording in `SECURITY.md` still matches the
      release line.

## 2. Generated code and configuration

```bash
gofmt -l $(git ls-files '*.go')        # must print nothing
make check-wire                        # cmd/nonoka-im/wire_gen.go must be clean
make compose-config                    # every wrapper and standalone topology
```

- [ ] If `api/**/*.proto` changed, run `make api` and commit generated files.
- [ ] If `internal/**/*.proto` changed, run `make config`.
- [ ] If the web client consumes a changed API, run `pnpm proto:gen` in
      `web/app` and review `git diff -- lib/proto/`. The frontend CI does not
      verify this drift automatically.
- [ ] Do not hand-edit generated `openapi.yaml`; record manual routes in
      `docs/api-contract.md`.

## 3. Tests and build

```bash
go vet ./...
make test-arch
make test                              # real infrastructure integration suite
make test-release-gate                 # claim/sweeper/outbox/shutdown/search
make test-sdk-import
docker build -t nonoka-im:<version> .
```

- [ ] Frontend: `pnpm install --frozen-lockfile`, `pnpm lint`,
      `pnpm exec tsc --noEmit`, `pnpm build` in `web/app`.
- [ ] Verify the production secret guard with `NONOKA_ENV=production` and
      intentionally weak values; startup must fail before serving traffic.
- [ ] Smoke-test the image with a single config file mounted at
      `/data/conf/config.yaml` and reachable PostgreSQL/Redis/MongoDB/Kafka/
      OpenFGA endpoints.

## 4. Security review

```bash
# Optional, network-dependent; not part of the default CI gate.
make vulncheck
```

- [ ] `make vulncheck` reports no reachable vulnerabilities, or every finding
      is documented with a mitigation/upgrade plan.
- [ ] No `.env`, provider keys, tokens, private keys or customer data are in
      the tree or image layers.
- [ ] Production deployments set strong `AGENT_WORKER_JWT_SECRET`,
      `AGENT_SECRET_KEY`, `BOT_SECRET_KEY`, `INTERNAL_PUSH_TOKEN`,
      `OPENFGA_API_TOKEN` and media/JWT secrets; they also pin OpenFGA store
      and model IDs instead of auto-bootstrap.

## 5. Tag and publish

- [ ] `git tag -s vX.Y.Z -m "vX.Y.Z"` and push the tag.
- [ ] Build and push the image from the tagged commit, for example:

      ```bash
      docker build -t ghcr.io/<owner>/nonoka-im:vX.Y.Z .
      docker push ghcr.io/<owner>/nonoka-im:vX.Y.Z
      ```

- [ ] Create the release notes from the changelog section and link the image
      digest.
- [ ] Post-release: open the next `Unreleased` section, update the docs report
      index for any new benchmark, and verify the demo/scale commands still
      work from the tagged tree.
