# Kubernetes HA e2e tests (opt-in)

These tests run against the multi-node kind lab created by `scripts/k8s-up.sh`. They are skipped in the normal `go test ./...` run.

```bash
make k8s-up
NONOKA_K8S_E2E=1 go test -v ./test/k8se2e -count=1 -timeout 20m

# Run every heavy drill through the Go test wrapper (long):
NONOKA_K8S_E2E=1 NONOKA_K8S_E2E_DRILLS=all \
  go test -v ./test/k8se2e -count=1 -timeout 90m
```

Environment:

| Variable                    | Default                                     | Meaning                              |
| --------------------------- | ------------------------------------------- | ------------------------------------ |
| `NONOKA_K8S_E2E`            | unset                                       | must be `1` to run                   |
| `NONOKA_K8S_CONTEXT`        | `kind-nonoka-ha`                            | kube context                         |
| `NONOKA_K8S_NAMESPACE`      | `nonoka`                                    | release namespace                    |
| `NONOKA_K8S_BASE_URL`       | `http://127.0.0.1:18000`                    | Traefik NodePort URL                 |
| `NONOKA_K8S_EXPECTED_NODES` | `4`                                         | expected Ready node count            |
| `NONOKA_K8S_COMPONENTS`     | `gateway,msgworker,agent-worker,bot-worker` | deployments that must be available   |
| `NONOKA_K8S_E2E_DRILLS`     | unset                                       | comma list (`pdb,topology`) or `all` |

IM-only lab smoke:

```bash
NONOKA_K8S_E2E=1 \
NONOKA_K8S_COMPONENTS=gateway,msgworker \
NONOKA_K8S_E2E_DRILLS=pdb \
  go test -v ./test/k8se2e -count=1 -timeout 20m
```

The topology drill expects the full four-component lab; use `NONOKA_K8S_E2E_DRILLS=pdb` for an IM-only profile.

The wrapper intentionally delegates to the shell drills so the same evidence and JSON summaries are produced for manual runs and the opt-in Go gate.
