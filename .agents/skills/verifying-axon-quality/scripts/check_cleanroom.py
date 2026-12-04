#!/usr/bin/env python3
"""Scan AxonRT source tree for forbidden proprietary identifiers."""

import re
import sys
from pathlib import Path

FORBIDDEN_PATTERN = re.compile(
    r"\b(zkos|zeekr|zkac|zmessage|zmsg|zkrt|uxca|uxcb)\b|ara::",
    re.IGNORECASE,
)

SCAN_EXTENSIONS = {
    ".h", ".hpp", ".c", ".cpp", ".cc", ".cxx",
    ".cmake", ".txt", ".json", ".yaml", ".yml", ".sh", ".py", ".md",
}

# Files that legitimately document clean-room rules / forbidden token lists
ALLOWLIST_RELATIVE = {
    "AGENTS.md",
    ".agents/skills/scaffolding-axon-module/SKILL.md",
    ".agents/skills/scaffolding-axon-module/scripts/new_module.py",
    ".agents/skills/designing-cleanroom-architecture/SKILL.md",
    ".agents/skills/designing-cleanroom-architecture/references/module-mapping.md",
    ".agents/skills/verifying-axon-quality/scripts/check_cleanroom.py",
}

SKIP_DIRS = {".git", "build", "out", "__pycache__"}


def scan(root: Path) -> int:
    violations = []
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        if path.suffix.lower() not in SCAN_EXTENSIONS and path.name != "CMakeLists.txt":
            continue

        rel = path.relative_to(root).as_posix()
        if rel in ALLOWLIST_RELATIVE:
            continue

        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue

        for lineno, line in enumerate(text.splitlines(), start=1):
            match = FORBIDDEN_PATTERN.search(line)
            if match:
                violations.append((rel, lineno, match.group(0), line.strip()))

    if violations:
        print(f"FAIL: Found {len(violations)} clean-room violation(s):")
        for rel, lineno, token, snippet in violations:
            print(f"  {rel}:{lineno} [{token}] -> {snippet}")
        return 1

    print(f"PASS: Clean-room scan succeeded on '{root}' with 0 violations.")
    return 0


if __name__ == "__main__":
    target = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(".").resolve()
    raise SystemExit(scan(target))
