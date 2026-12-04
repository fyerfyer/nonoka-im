#!/usr/bin/env python3
"""Check relative links in tracked Markdown files.

External URLs, anchors, mailto/tel and code blocks are ignored. The check is
intentionally file-existence only; GitHub heading anchors are not validated.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from urllib.parse import unquote

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")
REF_RE = re.compile(r"^\s*\[[^\]]+\]:\s*(\S+)")
EXTERNAL = ("http://", "https://", "mailto:", "tel:", "data:", "javascript:")


def tracked_markdown() -> list[str]:
    out = subprocess.check_output(
        ["git", "-C", ROOT, "ls-files", "*.md"], text=True
    )
    return [line.strip() for line in out.splitlines() if line.strip()]


def normalize_target(raw: str) -> str | None:
    target = raw.strip()
    if target.startswith("<") and target.endswith(">"):
        target = target[1:-1]
    if not target or target.startswith("#"):
        return None
    if target.startswith(EXTERNAL):
        return None
    target = target.split("#", 1)[0].split("?", 1)[0]
    if not target:
        return None
    return unquote(target)


def check_file(path: str) -> list[tuple[int, str]]:
    broken: list[tuple[int, str]] = []
    in_fence = False
    fence_marker = ""
    with open(path, encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, 1):
            stripped = line.lstrip()
            if stripped.startswith("```") or stripped.startswith("~~~"):
                marker = stripped[:3]
                if not in_fence:
                    in_fence = True
                    fence_marker = marker
                elif marker == fence_marker:
                    in_fence = False
                continue
            if in_fence:
                continue

            # Ignore inline code so `[x](y)` examples do not create false positives.
            scan = re.sub(r"`[^`]*`", "", line)
            targets = [m.group(1) for m in LINK_RE.finditer(scan)]
            ref = REF_RE.match(scan)
            if ref:
                targets.append(ref.group(1))

            for raw in targets:
                target = normalize_target(raw)
                if target is None:
                    continue
                if target.startswith("/"):
                    resolved = os.path.join(ROOT, target.lstrip("/"))
                else:
                    resolved = os.path.join(os.path.dirname(path), target)
                if not os.path.exists(resolved):
                    broken.append((lineno, raw.strip()))
    return broken


def main() -> int:
    failures = 0
    for rel in tracked_markdown():
        path = os.path.join(ROOT, rel)
        for lineno, target in check_file(path):
            print(f"{rel}:{lineno}: broken link: {target}")
            failures += 1
    if failures:
        print(f"\n{failures} broken relative link(s)", file=sys.stderr)
        return 1
    print(f"checked {len(tracked_markdown())} Markdown files: links OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
