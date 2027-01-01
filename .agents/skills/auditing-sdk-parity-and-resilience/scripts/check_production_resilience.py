#!/usr/bin/env python3
"""Static scanner for production resilience anti-patterns in AxonRT modules.

Detects:
  1. Hardcoded pool / queue / slab / route capacities in implementation (.cpp) files.
  2. Unbounded drain loops (`while (...) { ... TakeSample/TryPop ... }`) without batch budget.
  3. Overloaded single `dropped_frames` counter across too many distinct failure paths.
  4. Unused `EndpointState::kDegraded` in transport implementations that expose State().
"""

import re
import sys
from pathlib import Path

SCAN_SUFFIXES = {".cpp", ".cc", ".cxx"}
SKIP_DIRS = {".git", "build", "out", "tests", "examples", "third_party"}

# 1. Hardcoded capacity constants in .cpp files (should be config-driven)
HARDCODED_CAP_RE = re.compile(
    r"^\s*constexpr\s+(?:std::)?(?:size_t|uint(?:32|64)_t|int)\s+"
    r"(k\w*(?:PoolCapacity|QueueCapacity|Tier\d+Capacity|SlotCapacity|MaxMatched\w+|CacheCapacity)\w*)"
    r"\s*=\s*\d+[uUlL]*\s*;"
)

# 2. Unbounded sample drain loop without a visible budget/limit guard
WHILE_LOOP_RE = re.compile(r"\bwhile\s*\((.+)\)\s*\{")
SAMPLE_TAKE_RE = re.compile(r"\b(TakeSample|subscriber\.take|TryTake|Dequeue)\s*\(")
BUDGET_GUARD_RE = re.compile(r"\b(budget|batch|max_batch|limit|quota|drained)\b", re.IGNORECASE)

# 3. Dropped frames overloading (matches dropped_frames and dropped_frames_)
DROPPED_FRAMES_RE = re.compile(r"\bdropped_frames_?\b\s*\.\s*fetch_add\s*\(")

# 4. Transport implementation lacking kDegraded handling
TRANSPORT_CLASS_RE = re.compile(r"\bclass\s+\w*Transport\b.*:\s*public\s+ITransport\b")
DEGRADED_STATE_RE = re.compile(r"\bEndpointState::kDegraded\b")


def scan_file(path: Path) -> list[tuple[str, str, int, str]]:
    findings: list[tuple[str, str, int, str]] = []
    try:
        text = path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return findings

    lines = text.splitlines()

    # Check 1: Hardcoded capacity constants
    for idx, line in enumerate(lines, start=1):
        m = HARDCODED_CAP_RE.search(line)
        if m:
            findings.append((
                "HARDCODED_CAPACITY",
                str(path),
                idx,
                f"Hardcoded capacity '{m.group(1)}' in .cpp; move to runtime config with startup preallocation.",
            ))

    # Check 2: Unbounded drain loops
    for idx, line in enumerate(lines, start=1):
        m = WHILE_LOOP_RE.search(line)
        if not m:
            continue
        cond = m.group(1)
        window = "\n".join(lines[idx - 1 : min(len(lines), idx + 12)])
        if SAMPLE_TAKE_RE.search(window) and not BUDGET_GUARD_RE.search(cond + "\n" + window):
            findings.append((
                "UNBOUNDED_DRAIN_LOOP",
                str(path),
                idx,
                "Receive/drain loop pulls samples without a per-channel batch budget (head-of-line blocking risk).",
            ))

    # Check 3: Overloaded dropped_frames counter (>= 4 distinct sites)
    drop_lines = [i for i, l in enumerate(lines, start=1) if DROPPED_FRAMES_RE.search(l)]
    if len(drop_lines) >= 4:
        findings.append((
            "OVERLOADED_DROP_COUNTER",
            str(path),
            drop_lines[0],
            f"`dropped_frames` incremented at {len(drop_lines)} distinct sites {drop_lines}; split by root cause.",
        ))

    # Check 4: Non-InProc transport missing kDegraded path
    if TRANSPORT_CLASS_RE.search(text) and "inproc" not in path.name.lower():
        if not DEGRADED_STATE_RE.search(text):
            findings.append((
                "MISSING_DEGRADED_PATH",
                str(path),
                1,
                "External/IPC transport never transitions to EndpointState::kDegraded (no fault/degraded handling).",
            ))

    return findings


def main() -> int:
    target = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(".").resolve()
    files = [target] if target.is_file() else [
        p for p in target.rglob("*")
        if p.is_file()
        and p.suffix.lower() in SCAN_SUFFIXES
        and not any(part in SKIP_DIRS for part in p.parts)
    ]

    all_findings: list[tuple[str, str, int, str]] = []
    for f in sorted(files):
        all_findings.extend(scan_file(f))

    if all_findings:
        print(f"FAIL: Found {len(all_findings)} production resilience issue(s):")
        for rule, fpath, lineno, msg in all_findings:
            print(f"  [{rule}] {fpath}:{lineno} -> {msg}")
        return 1

    print(f"PASS: Production resilience scan succeeded on '{target}' with 0 issues.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
