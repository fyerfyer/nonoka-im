# Kubernetes msgworker fault drill

- Status: **pass**
- Generated: 2026-12-04T13:09:06Z
- Namespace/release: `nonoka` / `nonoka`
- Deleted pod: `nonoka-nonoka-im-msgworker-5cbb6d7446-96m77`
- Replacement pod: `nonoka-nonoka-im-msgworker-5cbb6d7446-h6prl`
- Replacement ready: 6s
- Load: users=40 rate=1/s sent=4763 ACKed=4763 (100.00%) reconnects=0
- Mongo docs since load start: 9928 (ACKed=4763)
- Kafka group: state=Stable lag=0
- DLQ end-offset delta: 0 (before=0 after=0)
- Metrics checked: yes

## Gates

| Gate | Result |
| --- | --- |
| Replacement ready | PASS |
| ACK ratio >= 99% | PASS |
| Mongo docs >= ACKed sends | PASS |
| Kafka Stable + lag 0 | PASS |
| DLQ unchanged | PASS |

Raw loadtest: [`msgworker.json`](msgworker.json)

Metrics snapshots: `/home/fyerfyer/fyerfyer/Projects/nonoka-im/test/loadtest/reports/k8s-fault-20261204-210525/metrics/`.
