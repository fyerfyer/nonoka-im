#!/usr/bin/env bash
#
# alert-rules-test.sh — parse deploy/observability/alerts.yml and assert the
# msgworker stall, gateway drop, agent queue and db-pool rules keep their
# critical expressions. Requires python3 + PyYAML only.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
RULES="$ROOT/deploy/observability/alerts.yml"

if ! command -v python3 >/dev/null 2>&1; then
  echo "error: python3 is required" >&2
  exit 1
fi

python3 - "$RULES" <<'PY'
import sys

try:
    import yaml
except ImportError:
    print("error: PyYAML is required (pip install pyyaml)", file=sys.stderr)
    sys.exit(1)

path = sys.argv[1]
with open(path, encoding="utf-8") as handle:
    document = yaml.safe_load(handle)

if not isinstance(document, dict) or not isinstance(document.get("groups"), list):
    print(f"FAIL: {path} has no groups list", file=sys.stderr)
    sys.exit(1)

rules = {}
groups = {}
for group in document["groups"]:
    name = group.get("name")
    groups[name] = group
    for rule in group.get("rules") or []:
        alert = rule.get("alert")
        if not alert:
            continue
        if alert in rules:
            print(f"FAIL: duplicate alert {alert}", file=sys.stderr)
            sys.exit(1)
        rules[alert] = rule

required_groups = {"nonoka-outbox", "nonoka-msgworker", "nonoka-gateway", "nonoka-agent", "nonoka-db-pool"}
missing_groups = required_groups - set(groups)
if missing_groups:
    print(f"FAIL: missing groups {sorted(missing_groups)}", file=sys.stderr)
    sys.exit(1)

required = {
    "NonokaMsgworkerConsumerStalled": {
        "expr": "(max(nonoka_msgworker_kafka_lag) > 0) and (sum(increase(nonoka_msgworker_messages_processed_total[5m])) == 0) and (sum(nonoka_msgworker_consumer_ready) > 0)",
        "for": "10m",
        "metrics": [
            "nonoka_msgworker_kafka_lag",
            "nonoka_msgworker_messages_processed_total",
            "nonoka_msgworker_consumer_ready",
        ],
    },
    "NonokaMsgworkerCommitStalled": {
        "expr": "(max(nonoka_msgworker_commit_pending) > 0) and (max(nonoka_msgworker_last_commit_age_seconds) > 300)",
        "for": "5m",
        "metrics": [
            "nonoka_msgworker_commit_pending",
            "nonoka_msgworker_last_commit_age_seconds",
        ],
    },
    "NonokaMsgworkerHandlerStalled": {
        "expr": "max(nonoka_msgworker_oldest_inflight_age_seconds) > 300",
        "for": "5m",
        "metrics": ["nonoka_msgworker_oldest_inflight_age_seconds"],
    },
    "NonokaMsgworkerLagMetricsStale": {
        "expr": "max(nonoka_msgworker_kafka_lag_last_success_age_seconds) > 60",
        "for": "5m",
        "metrics": ["nonoka_msgworker_kafka_lag_last_success_age_seconds"],
    },
    "NonokaMsgworkerDLQGrowth": {
        "expr": "sum(increase(nonoka_msgworker_kafka_dlq_total[5m])) > 0",
        "for": "5m",
        "metrics": ["nonoka_msgworker_kafka_dlq_total"],
    },
    "NonokaMsgworkerDLQWriteStalled": {
        "expr": "sum(increase(nonoka_msgworker_kafka_dlq_write_failures_total[5m])) > 0",
        "for": "5m",
        "metrics": ["nonoka_msgworker_kafka_dlq_write_failures_total"],
    },
    "NonokaMsgworkerTransientRetryStorm": {
        "expr": "sum(increase(nonoka_msgworker_kafka_transient_retry_total[5m])) > 100",
        "for": "10m",
        "metrics": ["nonoka_msgworker_kafka_transient_retry_total"],
    },
    "NonokaGatewayDropsGrowing": {
        "metrics": [
            "nonoka_gateway_push_dropped_total",
            "nonoka_gateway_stream_dropped_total",
            "nonoka_gateway_control_dropped_total",
            "nonoka_gateway_receipt_dropped_total",
        ],
    },
    "NonokaGatewayShutdownTimeout": {
        "metrics": ["nonoka_gateway_shutdown_timeout_total"],
    },
    "NonokaAgentQueueOldest": {
        "metrics": ["nonoka_agent_queue_oldest_age_seconds_by_class"],
    },
    "NonokaAgentStaleRequeue": {
        "metrics": ["nonoka_agent_worker_stale_runs_requeued_total"],
    },
    "NonokaDBPoolSaturated": {
        "metrics": [
            "nonoka_db_pool_in_use_connections",
            "nonoka_db_pool_max_open_connections",
        ],
    },
    "NonokaDBPoolWaitGrowth": {
        "metrics": ["nonoka_db_pool_wait_count_total"],
    },
}

failures = []
for alert, expectation in required.items():
    rule = rules.get(alert)
    if rule is None:
        failures.append(f"missing alert {alert}")
        continue
    expr = str(rule.get("expr", "")).strip()
    if not expr:
        failures.append(f"{alert}: empty expr")
        continue
    if "expr" in expectation and expr != expectation["expr"]:
        failures.append(f"{alert}: expr={expr!r}, want {expectation['expr']!r}")
    if "for" in expectation and str(rule.get("for", "")) != expectation["for"]:
        failures.append(f"{alert}: for={rule.get('for')!r}, want {expectation['for']!r}")
    for metric in expectation.get("metrics", []):
        if metric not in expr:
            failures.append(f"{alert}: expr does not reference {metric}")
    labels = rule.get("labels") or {}
    if not labels.get("severity"):
        failures.append(f"{alert}: missing severity label")
    if not (rule.get("annotations") or {}).get("summary"):
        failures.append(f"{alert}: missing summary annotation")

# Every msgworker stall rule must remain in the msgworker group so the
# dedicated runbook and silencing policy keep matching.
msgworker_alerts = {rule.get("alert") for rule in groups["nonoka-msgworker"].get("rules") or []}
for alert in required:
    if alert.startswith("NonokaMsgworker") and alert not in msgworker_alerts:
        failures.append(f"{alert}: not in nonoka-msgworker group")

if failures:
    for failure in failures:
        print(f"FAIL: {failure}", file=sys.stderr)
    sys.exit(1)

print(f"alert rules OK: {len(rules)} rules in {len(groups)} groups")
PY
