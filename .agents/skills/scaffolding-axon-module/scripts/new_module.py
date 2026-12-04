#!/usr/bin/env python3
"""Scaffold a new AxonRT C++ module following project conventions."""

import argparse
from pathlib import Path

VALID_LAYERS = {"core", "serialization", "comm", "soa", "platform", "hal"}
FORBIDDEN_TOKENS = ("zkos", "zeekr", "zkac", "zmsg", "zmessage", "ara")


def to_pascal_case(name: str) -> str:
    return "".join(part.capitalize() for part in name.split("_") if part)


def main() -> int:
    parser = argparse.ArgumentParser(description="Scaffold a new AxonRT module.")
    parser.add_argument("--layer", required=True, choices=sorted(VALID_LAYERS))
    parser.add_argument("--name", required=True, help="Module name (lowercase, snake_case)")
    parser.add_argument("--namespace", required=True, help="C++ namespace, e.g. axon::osal")
    parser.add_argument("--root", default=".", help="Path to axon_rt repository root")
    args = parser.parse_args()

    lower_name = args.name.lower()
    if any(tok in lower_name for tok in FORBIDDEN_TOKENS):
        raise SystemExit(f"Error: module name '{args.name}' contains a forbidden proprietary token.")

    repo_root = Path(args.root).resolve()
    skill_dir = Path(__file__).resolve().parent.parent
    assets_dir = skill_dir / "assets"

    if args.layer in {"core", "platform"}:
        mod_dir = repo_root / "modules" / args.layer / lower_name
    else:
        mod_dir = repo_root / "modules" / args.layer

    inc_dir = mod_dir / "include" / "axon" / lower_name
    src_dir = mod_dir / "src"
    inc_dir.mkdir(parents=True, exist_ok=True)
    src_dir.mkdir(parents=True, exist_ok=True)

    class_name = f"{to_pascal_case(lower_name)}Module"
    replacements = {
        "{{MODULE_NAME}}": lower_name,
        "{{NAMESPACE}}": args.namespace,
        "{{CLASS_NAME}}": class_name,
    }

    def render(template_name: str) -> str:
        text = (assets_dir / template_name).read_text(encoding="utf-8")
        for k, v in replacements.items():
            text = text.replace(k, v)
        return text

    cmake_path = mod_dir / "CMakeLists.txt"
    header_path = inc_dir / f"{lower_name}.hpp"
    source_path = src_dir / f"{lower_name}.cpp"

    if not cmake_path.exists():
        cmake_path.write_text(render("CMakeLists.txt.tpl"), encoding="utf-8")
    if not header_path.exists():
        header_path.write_text(render("module_header.hpp.tpl"), encoding="utf-8")
    if not source_path.exists():
        source_path.write_text(
            f'#include <axon/{lower_name}/{lower_name}.hpp>\n\n'
            f'namespace {args.namespace} {{\n\n'
            f'axon::core::Result<void> {class_name}::Initialize() noexcept {{\n'
            f'    return axon::core::Result<void>::Ok();\n'
            f'}}\n\n'
            f'}}  // namespace {args.namespace}\n',
            encoding="utf-8",
        )

    print(f"Scaffolded AxonRT module '{lower_name}' at: {mod_dir}")
    print(f"  - {cmake_path}")
    print(f"  - {header_path}")
    print(f"  - {source_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
