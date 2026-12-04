## What changed

<!-- Describe the problem and the approach. Link related issues. -->

## How it was verified

<!-- Test commands, integration scenarios, screenshots for UI changes. -->

- [ ] `gofmt` clean and `go vet ./...` passes
- [ ] Relevant integration tests pass against `docker-compose.test.yml`
- [ ] Frontend: `pnpm lint`, `pnpm exec tsc --noEmit`, `pnpm build` (if touched)
- [ ] API/proto or config changes regenerated with `make api` / `make config` / `make generate`
- [ ] Docs updated for behavior, configuration or deployment changes (`make docs-check` passes)

## Notes

<!-- Compatibility, migrations, rollout or follow-up work. Do not include secrets. -->
