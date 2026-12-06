#!/usr/bin/env python3
"""Summarise cAdvisor CPU/memory snapshots for the K8s benchmark.

``scripts/k8s-bench.sh`` captures one kubelet ``/metrics/cadvisor`` dump per
node and phase into ``<scenario>/cgroup/<node>-<phase>.prom``.  This helper
reads the ``before``/``after`` pair, filters the lab namespace and writes
``resources.json`` plus ``resources.md`` next to the scenario summary.

The output is evidence, not a pass/fail signal for CPU contention.  A container
that is throttled hard is still a healthy run; the resource gate only checks
that the evidence was captured at all.  Missing cAdvisor data (RBAC,
unsupported endpoint, no Python) produces ``status: "skip"`` with a reason so
the caller can mark the gate skipped instead of faking a pass.

Only the Python standard library is used.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import sys
from typing import Any, Iterable

METRIC_CPU_USAGE = "container_cpu_usage_seconds_total"
METRIC_CPU_QUOTA = "container_spec_cpu_quota"
METRIC_CPU_PERIOD = "container_spec_cpu_period"
METRIC_CFS_PERIODS = "container_cpu_cfs_periods_total"
METRIC_CFS_THROTTLED = "container_cpu_cfs_throttled_periods_total"
METRIC_MEMORY_WORKING_SET = "container_memory_working_set_bytes"

WANTED_METRICS = {
    METRIC_CPU_USAGE,
    METRIC_CPU_QUOTA,
    METRIC_CPU_PERIOD,
    METRIC_CFS_PERIODS,
    METRIC_CFS_THROTTLED,
    METRIC_MEMORY_WORKING_SET,
}

COMPONENTS = ("agent-worker", "bot-worker", "gateway", "msgworker")

SAMPLE_RE = re.compile(
    r"^(?P<name>[A-Za-z_:][A-Za-z0-9_:]*)"
    r"(?:\{(?P<labels>.*)\})?"
    r"[ \t]+(?P<value>\S+)"
    r"(?:[ \t]+\S+)?[ \t]*$"
)
LABEL_RE = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="((?:\\.|[^"\\])*)"')
UNESCAPE_RE = re.compile(r"\\(.)")


def unescape_label(value: str) -> str:
    return UNESCAPE_RE.sub(lambda m: m.group(1), value)


def parse_labels(raw: str | None) -> dict[str, str]:
    if not raw:
        return {}
    return {
        key: unescape_label(value)
        for key, value in LABEL_RE.findall(raw)
    }


def parse_prometheus(path: str, namespace: str) -> dict[tuple[str, str, str], dict[str, float]]:
    """Parse one cAdvisor dump for the lab namespace.

    Returns a mapping keyed by (pod, container, cgroup-id) with the wanted
    metric families as values.  Pod-level series (``container=""`` / ``POD``)
    and infrastructure series are skipped.
    """
    series: dict[tuple[str, str, str], dict[str, float]] = {}
    try:
        handle = open(path, "r", encoding="utf-8", errors="replace")
    except OSError:
        return series
    with handle:
        for line in handle:
            line = line.rstrip("\n")
            if not line or line.startswith("#"):
                continue
            match = SAMPLE_RE.match(line)
            if not match:
                continue
            name = match.group("name")
            if name not in WANTED_METRICS:
                continue
            labels = parse_labels(match.group("labels"))
            if labels.get("namespace", "") != namespace:
                continue
            pod = labels.get("pod", "")
            container = labels.get("container", "")
            if not pod or not container or container == "POD":
                continue
            try:
                value = float(match.group("value"))
            except ValueError:
                continue
            key = (pod, container, labels.get("id", ""))
            series.setdefault(key, {})[name] = value
    return series


def safe_delta(after: float | None, before: float | None) -> tuple[float | None, bool]:
    """Return (after-before, reset) for one cumulative counter."""
    if after is None or before is None:
        return None, False
    if after < before:
        return None, True
    return after - before, False


def component_for_pod(pod: str) -> str:
    for component in COMPONENTS:
        if f"-{component}-" in pod or pod.endswith(f"-{component}"):
            return component
        if pod.startswith(f"{component}-"):
            return component
    return "other"


def select_limit(per_phase: dict[str, dict[str, float]]) -> float | None:
    quota = per_phase.get("after", {}).get(METRIC_CPU_QUOTA)
    period = per_phase.get("after", {}).get(METRIC_CPU_PERIOD)
    if quota is None or period is None or period <= 0:
        quota = per_phase.get("before", {}).get(METRIC_CPU_QUOTA)
        period = per_phase.get("before", {}).get(METRIC_CPU_PERIOD)
    if quota is None or period is None or period <= 0:
        return None
    return quota / period


def merge_container(
    pod: str,
    container: str,
    ids: Iterable[str],
    before: dict[tuple[str, str, str], dict[str, float]],
    after: dict[tuple[str, str, str], dict[str, float]],
    window_seconds: float | None,
) -> dict[str, Any]:
    usage_delta = 0.0
    usage_seen = False
    throttled_delta = 0.0
    periods_delta = 0.0
    memory_after: float | None = None
    memory_before: float | None = None
    reset = False
    limit: float | None = None

    for cid in ids:
        key = (pod, container, cid)
        b = before.get(key, {})
        a = after.get(key, {})
        per_phase = {"before": b, "after": a}

        if limit is None:
            limit = select_limit(per_phase)

        delta, was_reset = safe_delta(
            a.get(METRIC_CPU_USAGE), b.get(METRIC_CPU_USAGE)
        )
        if delta is not None:
            usage_delta += delta
            usage_seen = True
        reset = reset or was_reset

        delta, was_reset = safe_delta(
            a.get(METRIC_CFS_THROTTLED), b.get(METRIC_CFS_THROTTLED)
        )
        if delta is not None:
            throttled_delta += delta
        reset = reset or was_reset

        delta, was_reset = safe_delta(
            a.get(METRIC_CFS_PERIODS), b.get(METRIC_CFS_PERIODS)
        )
        if delta is not None:
            periods_delta += delta
        reset = reset or was_reset

        after_mem = a.get(METRIC_MEMORY_WORKING_SET)
        before_mem = b.get(METRIC_MEMORY_WORKING_SET)
        if after_mem is not None:
            memory_after = after_mem if memory_after is None else max(memory_after, after_mem)
        if before_mem is not None:
            memory_before = before_mem if memory_before is None else max(memory_before, before_mem)

    actual: float | None = None
    if window_seconds and window_seconds > 0 and usage_seen:
        actual = usage_delta / window_seconds

    util_pct: float | None = None
    if actual is not None and limit and limit > 0:
        util_pct = actual / limit * 100.0

    throttle_ratio: float | None = None
    if periods_delta > 0:
        throttle_ratio = throttled_delta / periods_delta

    return {
        "pod": pod,
        "container": container,
        "component": component_for_pod(pod),
        "cpu_limit_cores": round(limit, 6) if limit is not None else None,
        "cpu_actual_cores": round(actual, 6) if actual is not None else None,
        "cpu_actual_pct_of_limit": round(util_pct, 3) if util_pct is not None else None,
        "cpu_cfs_throttled_periods_delta": int(throttled_delta) if periods_delta > 0 else None,
        "cpu_cfs_periods_delta": int(periods_delta) if periods_delta > 0 else None,
        "cpu_throttled_ratio": round(throttle_ratio, 6) if throttle_ratio is not None else None,
        "memory_working_set_bytes_before": int(memory_before) if memory_before is not None else None,
        "memory_working_set_bytes_after": int(memory_after) if memory_after is not None else None,
        "usage_reset_suspected": reset,
    }


def group_series(
    series: dict[tuple[str, str, str], dict[str, float]],
) -> dict[tuple[str, str], list[str]]:
    grouped: dict[tuple[str, str], list[str]] = {}
    for pod, container, cid in series:
        grouped.setdefault((pod, container), []).append(cid)
    return grouped


def aggregate_component(containers: list[dict[str, Any]]) -> dict[str, Any]:
    def values(field: str) -> list[float]:
        out = []
        for container in containers:
            value = container.get(field)
            if isinstance(value, (int, float)):
                out.append(float(value))
        return out

    limits = values("cpu_limit_cores")
    actual = values("cpu_actual_cores")
    util = values("cpu_actual_pct_of_limit")
    throttle = values("cpu_throttled_ratio")
    memory = values("memory_working_set_bytes_after")
    throttle_pairs = [
        (float(container["cpu_cfs_throttled_periods_delta"]),
         float(container["cpu_cfs_periods_delta"]))
        for container in containers
        if isinstance(container.get("cpu_cfs_throttled_periods_delta"), (int, float))
        and isinstance(container.get("cpu_cfs_periods_delta"), (int, float))
    ]
    pods = {container["pod"] for container in containers}

    actual_sum = sum(actual) if actual else None
    limit_sum = sum(limits) if limits else None
    util_sum: float | None = None
    if actual_sum is not None and limit_sum and limit_sum > 0:
        util_sum = actual_sum / limit_sum * 100.0
    throttle_sum: float | None = None
    period_total = sum(periods for _, periods in throttle_pairs)
    if throttle_pairs and period_total > 0:
        throttle_sum = sum(throttled for throttled, _ in throttle_pairs) / period_total

    return {
        "pods_observed": len(pods),
        "containers_observed": len(containers),
        "cpu_limit_cores_sum": round(limit_sum, 6) if limit_sum is not None else None,
        "cpu_actual_cores_sum": round(actual_sum, 6) if actual_sum is not None else None,
        "cpu_actual_cores_max": round(max(actual), 6) if actual else None,
        "cpu_actual_pct_of_limit": round(util_sum, 3) if util_sum is not None else None,
        "cpu_actual_pct_of_limit_max": round(max(util), 3) if util else None,
        "cpu_throttled_ratio": round(throttle_sum, 6) if throttle_sum is not None else None,
        "cpu_throttled_ratio_max": round(max(throttle), 6) if throttle else None,
        "memory_working_set_bytes_sum": int(sum(memory)) if memory else None,
        "memory_working_set_bytes_max": int(max(memory)) if memory else None,
    }


def load_window(scenario_dir: str, start: int | None, end: int | None) -> dict[str, Any]:
    window_file = os.path.join(scenario_dir, "cgroup", "window.json")
    if (start is None or end is None) and os.path.isfile(window_file):
        try:
            with open(window_file, "r", encoding="utf-8") as handle:
                data = json.load(handle)
            if start is None:
                start = data.get("before_unix")
            if end is None:
                end = data.get("after_unix")
        except (OSError, ValueError):
            pass
    seconds: float | None = None
    if isinstance(start, (int, float)) and isinstance(end, (int, float)) and end > start:
        seconds = float(end) - float(start)
    return {"before_unix": start, "after_unix": end, "seconds": seconds}


def file_metadata(pattern: str) -> tuple[list[dict[str, Any]], int]:
    files = []
    total_bytes = 0
    for path in sorted(glob.glob(pattern)):
        try:
            size = os.path.getsize(path)
        except OSError:
            size = 0
        total_bytes += size
        files.append({"file": os.path.basename(path), "bytes": size})
    return files, total_bytes


def summarise(args: argparse.Namespace) -> dict[str, Any]:
    scenario_dir = os.path.abspath(args.scenario_dir)
    cgroup_dir = os.path.join(scenario_dir, "cgroup")
    before_files, before_bytes = file_metadata(os.path.join(cgroup_dir, "*-before.prom"))
    after_files, after_bytes = file_metadata(os.path.join(cgroup_dir, "*-after.prom"))
    window = load_window(scenario_dir, args.window_start, args.window_end)
    required = [item for item in args.require.split(",") if item]

    result: dict[str, Any] = {
        "status": "skip",
        "reason": "",
        "namespace": args.namespace,
        "window": window,
        "required_components": required,
        "captured_components": [],
        "phases": {
            "before": before_files,
            "after": after_files,
            "before_bytes": before_bytes,
            "after_bytes": after_bytes,
        },
        "containers": [],
        "pods": [],
        "components": {},
        "notes": [
            "CPU usage is the cgroup counter delta divided by the capture window.",
            "Throttling is reported as evidence; it is never a pass/fail gate on its own.",
            "containers are grouped by pod/container; cgroup ids are summed to handle restarts.",
        ],
    }

    if not before_files or not after_files:
        result["reason"] = (
            "no before/after cAdvisor snapshots in cgroup/ (kubelet proxy "
            "unsupported or RBAC denied); see cgroup/*.err"
        )
        return result

    before: dict[tuple[str, str, str], dict[str, float]] = {}
    after: dict[tuple[str, str, str], dict[str, float]] = {}
    for meta in before_files:
        before.update(parse_prometheus(os.path.join(cgroup_dir, meta["file"]), args.namespace))
    for meta in after_files:
        after.update(parse_prometheus(os.path.join(cgroup_dir, meta["file"]), args.namespace))

    grouped = group_series(before)
    for key, ids in group_series(after).items():
        grouped.setdefault(key, [])
        for cid in ids:
            if cid not in grouped[key]:
                grouped[key].append(cid)

    containers: list[dict[str, Any]] = []
    for (pod, container), ids in sorted(grouped.items()):
        containers.append(
            merge_container(
                pod,
                container,
                ids,
                before,
                after,
                window["seconds"],
            )
        )

    if not containers:
        result["reason"] = (
            f"no container series for namespace '{args.namespace}' in the cAdvisor snapshots"
        )
        return result

    result["containers"] = containers
    components: dict[str, dict[str, Any]] = {}
    for container in containers:
        components.setdefault(container["component"], []).append(container)
    result["components"] = {
        name: aggregate_component(items) for name, items in sorted(components.items())
    }

    pods: dict[str, list[dict[str, Any]]] = {}
    for container in containers:
        pods.setdefault(container["pod"], []).append(container)
    result["pods"] = [
        {"pod": pod, **aggregate_component(items)} for pod, items in sorted(pods.items())
    ]

    captured = [name for name in required if name in result["components"]]
    missing = []
    for name in required:
        component = result["components"].get(name)
        if (
            component is None
            or component.get("containers_observed", 0) == 0
            or component.get("cpu_limit_cores_sum") is None
        ):
            missing.append(name)
    result["captured_components"] = captured
    if missing:
        result["reason"] = "missing usable cAdvisor CPU evidence for: " + ", ".join(missing)
        return result

    result["status"] = "pass"
    result["reason"] = "captured cAdvisor evidence for: " + ", ".join(required)
    return result


def format_cores(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:.3f}"


def format_pct(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:.1f}%"


def format_bytes(value: int | None) -> str:
    if value is None:
        return "n/a"
    units = ("B", "KiB", "MiB", "GiB")
    size = float(value)
    for unit in units:
        if size < 1024 or unit == units[-1]:
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{value} B"


def render_markdown(result: dict[str, Any]) -> str:
    lines = ["# Resource pressure evidence", ""]
    lines.append(f"- Status: **{result['status']}**")
    lines.append(f"- Reason: {result['reason']}")
    lines.append(f"- Namespace: `{result['namespace']}`")
    window = result.get("window") or {}
    seconds = window.get("seconds")
    if seconds is not None:
        lines.append(f"- Capture window: {seconds:.1f}s")
    else:
        lines.append("- Capture window: unknown")
    lines.append("")
    lines.append("| Pod | Container | Component | CPU limit | Actual cores | % of limit | Throttled | Memory working set |")
    lines.append("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |")
    for container in result.get("containers", []):
        lines.append(
            "| {pod} | {container} | {component} | {limit} | {actual} | {util} | {throttle} | {memory} |".format(
                pod=container["pod"],
                container=container["container"],
                component=container["component"],
                limit=format_cores(container["cpu_limit_cores"]),
                actual=format_cores(container["cpu_actual_cores"]),
                util=format_pct(container["cpu_actual_pct_of_limit"]),
                throttle=format_pct(
                    None
                    if container["cpu_throttled_ratio"] is None
                    else container["cpu_throttled_ratio"] * 100.0
                ),
                memory=format_bytes(container["memory_working_set_bytes_after"]),
            )
        )
    if not result.get("containers"):
        lines.append("| _none_ | — | — | — | — | — | — | — |")
    lines.append("")
    lines.append("## Component summary")
    lines.append("")
    lines.append("| Component | Pods | Containers | CPU cores (sum) | CPU limit (sum) | Max container util | Max throttle |")
    lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for name, component in sorted(result.get("components", {}).items()):
        lines.append(
            "| {name} | {pods} | {containers} | {actual} | {limit} | {util} | {throttle} |".format(
                name=name,
                pods=component["pods_observed"],
                containers=component["containers_observed"],
                actual=format_cores(component["cpu_actual_cores_sum"]),
                limit=format_cores(component["cpu_limit_cores_sum"]),
                util=format_pct(component["cpu_actual_pct_of_limit_max"]),
                throttle=format_pct(
                    None
                    if component["cpu_throttled_ratio_max"] is None
                    else component["cpu_throttled_ratio_max"] * 100.0
                ),
            )
        )
    if not result.get("components"):
        lines.append("| _none_ | — | — | — | — | — | — |")
    lines.append("")
    lines.append(
        "> CPU throttling is resource-pressure evidence, not an application regression by itself. "
        "Read it together with client percentiles, deficit and Kafka lag."
    )
    lines.append("")
    return "\n".join(lines)


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Summarise cAdvisor before/after snapshots for a K8s benchmark scenario."
    )
    parser.add_argument("--scenario-dir", required=True, help="scenario output directory")
    parser.add_argument("--namespace", default="nonoka", help="lab namespace (default: nonoka)")
    parser.add_argument(
        "--require",
        default="gateway,msgworker",
        help="comma-separated components required for status=pass",
    )
    parser.add_argument("--window-start", type=int, default=None, help="capture start (unix seconds)")
    parser.add_argument("--window-end", type=int, default=None, help="capture end (unix seconds)")
    parser.add_argument("--json-out", default=None, help="default: <scenario>/resources.json")
    parser.add_argument("--md-out", default=None, help="default: <scenario>/resources.md")
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    scenario_dir = os.path.abspath(args.scenario_dir)
    try:
        result = summarise(args)
    except Exception as exc:  # pragma: no cover - defensive: never fail the benchmark
        result = {
            "status": "skip",
            "reason": f"cgroup summary failed: {exc}",
            "namespace": args.namespace,
            "containers": [],
            "components": {},
        }

    json_out = args.json_out or os.path.join(scenario_dir, "resources.json")
    md_out = args.md_out or os.path.join(scenario_dir, "resources.md")
    try:
        os.makedirs(os.path.dirname(json_out) or ".", exist_ok=True)
        with open(json_out, "w", encoding="utf-8") as handle:
            json.dump(result, handle, indent=2, sort_keys=True)
            handle.write("\n")
        with open(md_out, "w", encoding="utf-8") as handle:
            handle.write(render_markdown(result))
    except OSError as exc:
        print(f"WARN: could not write cgroup summary: {exc}", file=sys.stderr)
        return 0

    print(
        f"cgroup: status={result['status']} "
        f"components={','.join(result.get('captured_components') or []) or '-'} "
        f"reason={result['reason']}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
