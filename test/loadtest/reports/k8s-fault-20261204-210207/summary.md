# Kubernetes gateway fault drill

- Status: **pass**
- Generated: 2026-12-04T13:05:13Z
- Namespace/release: `nonoka` / `nonoka`
- Deleted pod: `nonoka-nonoka-im-gateway-56854fdf7-4gngg`
- Replacement pod: `nonoka-nonoka-im-gateway-56854fdf7-d2wzc`
- Replacement ready: 13s
- Load: users=40 rate=1/s sent=4609 ACKed=4609 (100.00%) reconnects=20
- Mongo docs since load start: 9626 (ACKed=4609)
- Metrics checked: yes

## Gates

| Gate | Result |
| --- | --- |
| Replacement ready | PASS |
| SDK reconnects > 0 | PASS |
| ACK ratio >= 99% | PASS |
| Mongo docs >= ACKed sends | PASS |

Raw loadtest: [`gateway.json`](gateway.json)

Metrics snapshots: `/home/fyerfyer/fyerfyer/Projects/nonoka-im/test/loadtest/reports/k8s-fault-20261204-210207/metrics/`.
