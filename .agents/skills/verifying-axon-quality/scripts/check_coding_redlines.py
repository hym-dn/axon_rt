#!/usr/bin/env python3
"""Mechanical redline gate for AxonRT C++/C modules.

Enforces coding-standard.md & AGENTS.md §2.5 guardrails without requiring external
clang-format / clang-tidy binaries on the developer host:
  1. Header & format discipline (.hpp ban, #pragma once, no 'using namespace' in .h,
     no tabs, no trailing whitespace, <= 100 columns, Doxygen '*' alignment).
  2. No discarded Result / return values via static_cast<void>(...) or (void)expr
     in production code (modules/ and runtime/).
  3. Hot-path struct triviality (*View, *Slot, *Packet, *TickTask, *SnapshotTask,
     *SdFrame, *Lease, *LeaseRecord, *DispatchItem, *DispatchNode):
     ban owning dynamic members (std::string/vector/map/function/shared_ptr) and
     require static_assert(std::is_trivially_copyable_v<T>).
  4. Zero dead public types: every public struct/class/enum declared in
     include/axon/** must be reachable from production src/ implementation files.
  5. Module Doxygen completeness (include/axon/** & src/**): @file/@brief on all
     module headers and sources, plus @brief, @tparam (for template parameters),
     per-parameter @param (matching every parameter name), and @return (for all
     non-void functions/operators). Covers public headers, internal src/*.h headers,
     anonymous-namespace/static helpers, .cpp-defined classes (*Transport, *::Impl),
     and undocumented private out-of-line implementations (skipping out-of-line .cpp
     definitions already documented in public headers to avoid duplicate Doxygen).
  6. OOM error-code consistency: catch (const std::bad_alloc&) in production code
     must map to StatusCode::kInternalError (never kBufferTooSmall).
  7. Cross-stdlib std::function SBO triviality: any production static_assert
     checking sizeof(T) <= sizeof(void*) * 2U must also assert
     std::is_trivially_copyable_v<...> (GCC libstdc++ disables SBO for
     non-trivially-copyable functors such as lambdas capturing std::shared_ptr).
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple

CODE_EXTENSIONS = {".h", ".hpp", ".c", ".cpp", ".cc", ".cxx"}
SKIP_DIRS = {".git", "build", "out", "__pycache__"}

HOTPATH_STRUCT_SUFFIXES = (
    "View",
    "Slot",
    "Packet",
    "TickTask",
    "SnapshotTask",
    "SdFrame",
    "Lease",
    "LeaseRecord",
    "DispatchItem",
    "DispatchNode",
)

FORBIDDEN_DYNAMIC_MEMBER_RE = re.compile(
    r"\bstd::(?:string|vector|map|unordered_map|multimap|set|unordered_set|"
    r"deque|list|function|shared_ptr|unique_ptr)\b"
)

STATIC_CAST_VOID_RE = re.compile(r"\bstatic_cast\s*<\s*void\s*>\s*\(")
CSTYLE_VOID_CAST_RE = re.compile(
    r"(?<![A-Za-z0-9_])\(\s*void\s*\)\s*(?!(?:noexcept|const|override|final)\b)[A-Za-z_*]"
)

PUBLIC_TYPE_DECL_RE = re.compile(
    r"^[ \t]*(?:template\s*<[^>]*>\s*)?(?:struct|class|enum\s+class|enum)\s+"
    r"([A-Za-z_][A-Za-z0-9_]*)\b[^{;]*\{",
    re.MULTILINE,
)


@dataclass(frozen=True)
class Violation:
    rule: str
    rel_path: str
    line: int
    message: str


def display_width(line: str, cjk_double_width: bool) -> int:
    if not cjk_double_width:
        return len(line)
    width = 0
    for ch in line:
        width += 2 if ord(ch) > 127 else 1
    return width


def strip_comments_and_strings(source: str) -> str:
    """Replace comments and string/char literals with spaces, preserving newlines."""
    out: List[str] = []
    i = 0
    n = len(source)
    while i < n:
        ch = source[i]
        nxt = source[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            while i < n and source[i] != "\n":
                out.append(" ")
                i += 1
        elif ch == "/" and nxt == "*":
            out.append("  ")
            i += 2
            while i < n:
                if source[i] == "*" and (i + 1 < n and source[i + 1] == "/"):
                    out.append("  ")
                    i += 2
                    break
                out.append("\n" if source[i] == "\n" else " ")
                i += 1
        elif ch in ('"', "'"):
            quote = ch
            out.append(" ")
            i += 1
            while i < n:
                c = source[i]
                if c == "\\" and i + 1 < n:
                    out.append("  ")
                    i += 2
                    continue
                out.append("\n" if c == "\n" else " ")
                i += 1
                if c == quote:
                    break
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def collect_changed_files(repo_root: Path) -> List[Path]:
    try:
        proc = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=True,
        )
    except (OSError, subprocess.CalledProcessError) as exc:
        print(f"ERROR: Failed to query git status in '{repo_root}': {exc}", file=sys.stderr)
        return []

    files: List[Path] = []
    for raw in proc.stdout.splitlines():
        if len(raw) < 4:
            continue
        rel = raw[3:].strip()
        if " -> " in rel:
            rel = rel.split(" -> ", 1)[1].strip()
        rel = rel.strip('"')
        candidate = (repo_root / rel).resolve()
        if candidate.is_file() and candidate.suffix.lower() in CODE_EXTENSIONS:
            try:
                rel_parts = candidate.relative_to(repo_root).parts
            except ValueError:
                continue
            if rel_parts and rel_parts[0] in ("modules", "runtime", "tests"):
                files.append(candidate)
    return sorted(set(files))


def collect_target_files(repo_root: Path, targets: Iterable[str]) -> List[Path]:
    collected: Set[Path] = set()
    for t in targets:
        p = Path(t)
        if not p.is_absolute():
            p = (repo_root / p).resolve()
        else:
            p = p.resolve()
        if not p.exists():
            raise FileNotFoundError(f"Target path does not exist: {t}")
        if p.is_file():
            if p.suffix.lower() in CODE_EXTENSIONS:
                collected.add(p)
        else:
            for child in p.rglob("*"):
                if not child.is_file():
                    continue
                if any(part in SKIP_DIRS for part in child.parts):
                    continue
                if child.suffix.lower() in CODE_EXTENSIONS:
                    collected.add(child.resolve())
    return sorted(collected)


def is_production_code(rel_posix: str) -> bool:
    return rel_posix.startswith("modules/") or rel_posix.startswith("runtime/")


def is_public_header(rel_posix: str) -> bool:
    return (
        rel_posix.startswith("modules/")
        and "/include/axon/" in rel_posix
        and rel_posix.endswith((".h", ".hpp"))
    )


def is_module_src_file(rel_posix: str) -> bool:
    return (
        rel_posix.startswith("modules/")
        and "/src/" in rel_posix
        and rel_posix.endswith((".h", ".hpp", ".c", ".cpp", ".cc", ".cxx"))
    )


def check_format_and_headers(
    rel_posix: str,
    raw_text: str,
    stripped_text: str,
    max_cols: int,
    cjk_double_width: bool,
) -> List[Violation]:
    violations: List[Violation] = []
    lines = raw_text.splitlines()

    if rel_posix.endswith(".hpp"):
        violations.append(
            Violation("HEADER-EXT", rel_posix, 1, "禁止使用 .hpp 后缀，请统一使用 .h")
        )

    if is_production_code(rel_posix) and rel_posix.endswith(".h"):
        if not re.search(r"^\s*#\s*pragma\s+once\b", stripped_text, re.MULTILINE):
            violations.append(
                Violation("HEADER-PRAGMA", rel_posix, 1, "头文件缺少 #pragma once")
            )
        for idx, sline in enumerate(stripped_text.splitlines(), start=1):
            if re.search(r"\busing\s+namespace\b", sline):
                violations.append(
                    Violation("HEADER-USING", rel_posix, idx, "头文件严禁出现 using namespace")
                )

    in_doxygen = False
    doxygen_indent = 0
    for lineno, line in enumerate(lines, start=1):
        if "\t" in line:
            violations.append(
                Violation("FORMAT-TAB", rel_posix, lineno, "存在 Tab 字符（须使用 4 空格）")
            )
        if line.endswith((" ", "\t")):
            violations.append(
                Violation("FORMAT-TRAILING-WS", rel_posix, lineno, "存在行尾空白字符")
            )
        width = display_width(line, cjk_double_width)
        if width > max_cols:
            violations.append(
                Violation(
                    "FORMAT-COL100",
                    rel_posix,
                    lineno,
                    f"行宽 {width} 超过上限 {max_cols}",
                )
            )

        if not in_doxygen:
            m_open = re.match(r"^(\s*)/\*\*", line)
            if m_open and "*/" not in line[m_open.end() :]:
                in_doxygen = True
                doxygen_indent = len(m_open.group(1))
        else:
            expected_star = " " * (doxygen_indent + 1) + "*"
            if "*/" in line:
                if not line.startswith(expected_star + "/"):
                    violations.append(
                        Violation(
                            "FORMAT-DOXYGEN",
                            rel_posix,
                            lineno,
                            f"Doxygen 结束行缩进未对齐（期望前缀 '{expected_star}/'）",
                        )
                    )
                in_doxygen = False
            else:
                if not (
                    line == expected_star or line.startswith(expected_star + " ")
                ):
                    violations.append(
                        Violation(
                            "FORMAT-DOXYGEN",
                            rel_posix,
                            lineno,
                            f"Doxygen 块内行缩进不统一（期望前缀 '{expected_star} '）",
                        )
                    )

    return violations


def check_result_discards(rel_posix: str, stripped_text: str) -> List[Violation]:
    if not is_production_code(rel_posix):
        return []
    violations: List[Violation] = []
    for lineno, line in enumerate(stripped_text.splitlines(), start=1):
        if STATIC_CAST_VOID_RE.search(line):
            violations.append(
                Violation(
                    "RESULT-DISCARD",
                    rel_posix,
                    lineno,
                    "禁止用 static_cast<void>(...) 丢弃返回值，请显式检查或使用 AXON_ASSERT/*Checked",
                )
            )
        elif CSTYLE_VOID_CAST_RE.search(line):
            violations.append(
                Violation(
                    "RESULT-DISCARD",
                    rel_posix,
                    lineno,
                    "禁止用 (void)expr 丢弃返回值，请显式检查或使用 AXON_ASSERT/*Checked",
                )
            )
    return violations


def find_matching_brace(text: str, open_pos: int) -> int:
    depth = 0
    for i in range(open_pos, len(text)):
        if text[i] == "{":
            depth += 1
        elif text[i] == "}":
            depth -= 1
            if depth == 0:
                return i
    return -1


def extract_depth_zero_body(body: str) -> str:
    """Keep only depth-0 declarations inside a struct body, blanking nested {...} blocks."""
    out: List[str] = []
    depth = 0
    for ch in body:
        if ch == "{":
            depth += 1
            out.append(" ")
        elif ch == "}":
            if depth > 0:
                depth -= 1
            out.append(" ")
        else:
            out.append(ch if (depth == 0 or ch == "\n") else " ")
    return "".join(out)


def extract_attached_comment(raw_lines: List[str], decl_line_idx: int) -> str:
    """Return comment block immediately attached to decl_line_idx (0-based), stopping at code/blank."""
    idx = decl_line_idx - 1
    while idx >= 0:
        stripped = raw_lines[idx].strip()
        if stripped.startswith("template") or stripped.startswith("[["):
            idx -= 1
            continue
        break
    if idx < 0:
        return ""

    end_line = raw_lines[idx].strip()
    if end_line.startswith("//"):
        lines_out: List[str] = []
        while idx >= 0 and raw_lines[idx].strip().startswith("//"):
            lines_out.append(raw_lines[idx].strip())
            idx -= 1
        lines_out.reverse()
        return "\n".join(lines_out)

    if end_line.endswith("*/"):
        lines_out = []
        while idx >= 0:
            cur = raw_lines[idx].strip()
            lines_out.append(cur)
            if "/*" in cur:
                lines_out.reverse()
                return "\n".join(lines_out)
            idx -= 1
    return ""


def check_hotpath_structs(
    rel_posix: str, raw_text: str, stripped_text: str
) -> List[Violation]:
    if not is_production_code(rel_posix):
        return []
    violations: List[Violation] = []
    struct_re = re.compile(r"\bstruct\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:final\s*)?\{")
    raw_lines = raw_text.splitlines()

    for m in struct_re.finditer(stripped_text):
        name = m.group(1)
        start_line = stripped_text.count("\n", 0, m.start()) + 1
        preceding_doc = extract_attached_comment(raw_lines, start_line - 1)
        has_hotpath_doc = (
            "[热路径" in preceding_doc
            or (
                "热路径" in preceding_doc
                and any(k in preceding_doc for k in ("结构体", "槽位", "租约", "派发"))
            )
            or (
                "预分配" in preceding_doc
                and any(k in preceding_doc for k in ("租约", "派发"))
            )
        )
        is_hotpath = name.endswith(HOTPATH_STRUCT_SUFFIXES) or has_hotpath_doc
        if not is_hotpath:
            continue

        brace_open = m.end() - 1
        brace_close = find_matching_brace(stripped_text, brace_open)
        if brace_close == -1:
            continue

        member_only_body = extract_depth_zero_body(stripped_text[brace_open + 1 : brace_close])
        for offset, bline in enumerate(member_only_body.splitlines()):
            dyn = FORBIDDEN_DYNAMIC_MEMBER_RE.search(bline)
            if dyn:
                violations.append(
                    Violation(
                        "HOTPATH-DYNAMIC-MEMBER",
                        rel_posix,
                        start_line + offset,
                        f"热路径结构体 '{name}' 严禁持有动态成员 '{dyn.group(0)}'",
                    )
                )

        assert_pattern = re.compile(
            rf"\bis_trivially_copyable(?:_v)?\s*<\s*(?:[A-Za-z0-9_]+::)*{re.escape(name)}\s*>"
        )
        if not assert_pattern.search(stripped_text):
            violations.append(
                Violation(
                    "HOTPATH-STATIC-ASSERT",
                    rel_posix,
                    start_line,
                    f"热路径结构体 '{name}' 缺少 static_assert(std::is_trivially_copyable_v<{name}>)",
                )
            )
    return violations


def extract_preceding_doxygen(raw_lines: List[str], decl_line_idx: int) -> Optional[str]:
    """Walk upwards from decl_line_idx (0-based) skipping attributes/template lines."""
    idx = decl_line_idx - 1
    while idx >= 0:
        stripped = raw_lines[idx].strip()
        if (
            stripped.startswith("template")
            or stripped.startswith("[[")
            or stripped == ""
        ):
            if stripped == "":
                # Do not cross blank lines when searching for attached Doxygen comment
                return None
            idx -= 1
            continue
        break

    if idx < 0:
        return None

    end_line = raw_lines[idx].strip()
    if end_line.startswith("///"):
        doc_lines: List[str] = []
        while idx >= 0 and raw_lines[idx].strip().startswith("///"):
            doc_lines.append(raw_lines[idx].strip())
            idx -= 1
        doc_lines.reverse()
        return "\n".join(doc_lines)

    if end_line.endswith("*/"):
        doc_lines = []
        while idx >= 0:
            cur = raw_lines[idx].strip()
            doc_lines.append(cur)
            if cur.startswith("/**") or cur.startswith("/*!"):
                doc_lines.reverse()
                return "\n".join(doc_lines)
            if cur.startswith("/*"):
                return None
            idx -= 1
    return None


def check_oom_error_code(rel_posix: str, stripped_text: str) -> List[Violation]:
    """Ensure catch (const std::bad_alloc&) maps to kInternalError rather than kBufferTooSmall."""
    if not is_production_code(rel_posix):
        return []
    violations: List[Violation] = []
    catch_re = re.compile(r"\bcatch\s*\(\s*(?:const\s+)?(?:std::)?bad_alloc\s*&?[^)]*\)\s*\{")
    for m in catch_re.finditer(stripped_text):
        brace_open = m.end() - 1
        brace_close = find_matching_brace(stripped_text, brace_open)
        if brace_close == -1:
            continue
        body = stripped_text[brace_open + 1 : brace_close]
        bad_m = re.search(r"\bkBufferTooSmall\b", body)
        if bad_m:
            abs_pos = brace_open + 1 + bad_m.start()
            lineno = stripped_text.count("\n", 0, abs_pos) + 1
            violations.append(
                Violation(
                    "OOM-ERROR-CODE",
                    rel_posix,
                    lineno,
                    "catch (std::bad_alloc&) 禁止映射为 kBufferTooSmall，请统一返回 kInternalError",
                )
            )
    return violations


def check_sbo_trivially_copyable(rel_posix: str, stripped_text: str) -> List[Violation]:
    """Ensure std::function SBO size static_asserts also verify is_trivially_copyable."""
    if not is_production_code(rel_posix):
        return []
    violations: List[Violation] = []
    lines = stripped_text.splitlines()
    sbo_re = re.compile(
        r"\bstatic_assert\s*\(\s*sizeof\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)\s*<=\s*"
        r"(?:sizeof\s*\(\s*void\s*\*\s*\)\s*\*\s*2U?|2U?\s*\*\s*sizeof\s*\(\s*void\s*\*\s*\))"
    )
    for m in sbo_re.finditer(stripped_text):
        ident = m.group(1)
        lineno = stripped_text.count("\n", 0, m.start()) + 1
        win_start = max(0, lineno - 3)
        win_end = min(len(lines), lineno + 6)
        nearby = "\n".join(lines[win_start:win_end])
        nearby_pat = re.compile(
            rf"\bis_trivially_copyable(?:_v)?\s*<\s*"
            rf"(?:decltype\s*\(\s*)?(?:[A-Za-z0-9_]+::)*{re.escape(ident)}\s*\)?\s*>"
        )
        type_pat = re.compile(
            rf"\bis_trivially_copyable(?:_v)?\s*<\s*(?:[A-Za-z0-9_]+::)*{re.escape(ident)}\s*>"
        )
        if not nearby_pat.search(nearby) and not type_pat.search(stripped_text):
            violations.append(
                Violation(
                    "SBO-TRIVIALLY-COPYABLE",
                    rel_posix,
                    lineno,
                    f"std::function SBO 断言 '{ident}' 缺少 "
                    f"static_assert(std::is_trivially_copyable_v<...>)（libstdc++ 仅对 "
                    f"trivially_copyable 启用 SBO）",
                )
            )
    return violations


CPP_TYPE_KEYWORDS = {
    "void",
    "bool",
    "char",
    "wchar_t",
    "char16_t",
    "char32_t",
    "short",
    "int",
    "long",
    "signed",
    "unsigned",
    "float",
    "double",
    "auto",
    "const",
    "volatile",
    "typename",
    "class",
    "struct",
    "enum",
}


def find_matching_delim(text: str, open_pos: int, open_ch: str, close_ch: str) -> int:
    depth = 0
    for i in range(open_pos, len(text)):
        if text[i] == open_ch:
            depth += 1
        elif text[i] == close_ch:
            depth -= 1
            if depth == 0:
                return i
    return -1


def split_top_level_commas(text: str) -> List[str]:
    parts: List[str] = []
    cur: List[str] = []
    angle = 0
    paren = 0
    brace = 0
    bracket = 0
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "(":
            paren += 1
        elif ch == ")" and paren > 0:
            paren -= 1
        elif ch == "{":
            brace += 1
        elif ch == "}" and brace > 0:
            brace -= 1
        elif ch == "[":
            bracket += 1
        elif ch == "]" and bracket > 0:
            bracket -= 1
        elif ch == "<" and paren == 0 and brace == 0 and bracket == 0:
            angle += 1
        elif ch == ">" and paren == 0 and brace == 0 and bracket == 0 and angle > 0:
            angle -= 1
        elif ch == "," and angle == 0 and paren == 0 and brace == 0 and bracket == 0:
            parts.append("".join(cur).strip())
            cur.clear()
            i += 1
            continue
        cur.append(ch)
        i += 1
    tail = "".join(cur).strip()
    if tail:
        parts.append(tail)
    return parts


def strip_top_level_default(param: str) -> str:
    angle = 0
    paren = 0
    brace = 0
    bracket = 0
    for i, ch in enumerate(param):
        if ch == "(":
            paren += 1
        elif ch == ")" and paren > 0:
            paren -= 1
        elif ch == "{":
            brace += 1
        elif ch == "}" and brace > 0:
            brace -= 1
        elif ch == "[":
            bracket += 1
        elif ch == "]" and bracket > 0:
            bracket -= 1
        elif ch == "<" and paren == 0 and brace == 0 and bracket == 0:
            angle += 1
        elif ch == ">" and paren == 0 and brace == 0 and bracket == 0 and angle > 0:
            angle -= 1
        elif ch == "=" and angle == 0 and paren == 0 and brace == 0 and bracket == 0:
            return param[:i].strip()
    return param.strip()


def extract_template_param_names(tpl_body: str) -> List[str]:
    names: List[str] = []
    for raw_part in split_top_level_commas(tpl_body):
        core = strip_top_level_default(raw_part)
        if not core:
            continue
        # Unnamed SFINAE parameter like `std::enable_if_t<..., int>` or bare `typename`
        if core.endswith((">", ")", "]", "*", "&", "...")):
            continue
        m = re.search(r"([A-Za-z_][A-Za-z0-9_]*)\s*$", core)
        if not m:
            continue
        ident = m.group(1)
        prefix = core[: m.start()].strip()
        if not prefix or ident in CPP_TYPE_KEYWORDS:
            continue
        names.append(ident)
    return names


def extract_func_param_names(params_str: str) -> List[Tuple[str, bool]]:
    """Return list of (param_name, is_named) for each parameter in params_str."""
    stripped = params_str.strip()
    if not stripped or stripped == "void":
        return []
    result: List[Tuple[str, bool]] = []
    for raw_part in split_top_level_commas(stripped):
        core = strip_top_level_default(raw_part)
        if not core:
            continue
        # Array reference or function pointer parameter: `T (&arr)[N]` or `void (*fn)(int)`
        m_arr_or_fn = re.search(r"\(\s*(?:&|\*)\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)", core)
        if m_arr_or_fn:
            result.append((m_arr_or_fn.group(1), True))
            continue
        # Strip trailing array brackets `foo[16]`
        core_no_arr = re.sub(r"(?:\[[^\]]*\])+\s*$", "", core).strip()
        if core_no_arr.endswith((">", ")", "*", "&", "...")):
            result.append(("", False))
            continue
        m = re.search(r"([A-Za-z_][A-Za-z0-9_]*)\s*$", core_no_arr)
        if not m:
            result.append(("", False))
            continue
        ident = m.group(1)
        prefix = core_no_arr[: m.start()].strip()
        if not prefix or ident in CPP_TYPE_KEYWORDS:
            result.append(("", False))
            continue
        result.append((ident, True))
    return result


def parse_function_declaration(
    joined: str, current_type: str
) -> Optional[Tuple[str, str, str, List[str], List[Tuple[str, bool]], bool, bool, bool]]:
    """Parse a C++ function/method/ctor/operator declaration.

    Returns (qual_owner, fn_name, return_type_clean, tparam_names, params,
             is_ctor, is_defaulted, is_deleted) or None if not a function declaration.
    """
    s = joined.strip()
    tparam_names: List[str] = []

    # Strip leading `template <...>` blocks
    while s.startswith("template"):
        lt = s.find("<")
        if lt == -1:
            return None
        gt = find_matching_delim(s, lt, "<", ">")
        if gt == -1:
            return None
        tparam_names.extend(extract_template_param_names(s[lt + 1 : gt]))
        s = s[gt + 1 :].strip()

    # Reject non-function declarations after template<...>
    if re.match(r"^(?:struct|class|enum|using|typedef|friend|static_assert|namespace)\b", s):
        return None

    # Strip leading attributes `[[...]]`
    while s.startswith("[["):
        end_attr = s.find("]]")
        if end_attr == -1:
            break
        s = s[end_attr + 2 :].strip()

    # Locate the function parameter list '(' (skipping `operator()`'s own `()`)
    search_from = 0
    m_op_call = re.search(r"\boperator\s*\(\s*\)", s)
    if m_op_call:
        search_from = m_op_call.end()

    # Find parameter '(' before any '{', ';', or '=' at top-level
    paren_open = -1
    angle = 0
    for i in range(search_from, len(s)):
        ch = s[i]
        if ch == "<":
            angle += 1
        elif ch == ">" and angle > 0:
            angle -= 1
        elif ch in ("{", ";") and angle == 0:
            return None
        elif ch == "=" and angle == 0:
            # Could be variable initialization `int x = foo();` unless it's `operator=`
            before_eq = s[:i].rstrip()
            if not re.search(r"\boperator\s*(?:[!=<>+\-*/%&|^]?)$", before_eq):
                return None
        elif ch == "(" and angle == 0:
            paren_open = i
            break

    if paren_open == -1:
        return None

    paren_close = find_matching_delim(s, paren_open, "(", ")")
    if paren_close == -1:
        return None

    before_paren = s[:paren_open].strip()
    params_str = s[paren_open + 1 : paren_close].strip()
    after_paren = s[paren_close + 1 :].strip()

    # Reject destructors
    if "~" in before_paren:
        return None

    # Validate tail before '{', ';', or ctor initializer ':'
    tail = after_paren
    for stop_ch in ("{", ";"):
        pos = tail.find(stop_ch)
        if pos != -1:
            tail = tail[:pos]
    # Strip constructor member-initializer list `: a_(x), b_(y)`
    # Only a single ':' (not '::') at paren depth 0
    colon_pos = -1
    p_depth = 0
    for idx_c, ch in enumerate(tail):
        if ch == "(":
            p_depth += 1
        elif ch == ")" and p_depth > 0:
            p_depth -= 1
        elif ch == ":" and p_depth == 0:
            prev_c = tail[idx_c - 1] if idx_c > 0 else ""
            next_c = tail[idx_c + 1] if idx_c + 1 < len(tail) else ""
            if prev_c != ":" and next_c != ":":
                colon_pos = idx_c
                break
    if colon_pos != -1:
        tail = tail[:colon_pos]
    tail = tail.strip()

    is_deleted = bool(re.search(r"=\s*delete\b", tail))
    is_defaulted = bool(re.search(r"=\s*default\b", tail))

    # Tail after stripping noexcept(...) and valid qualifiers should be empty
    tail_check = tail
    while True:
        m_noex = re.search(r"\bnoexcept\s*\(", tail_check)
        if not m_noex:
            break
        end_p = find_matching_delim(tail_check, m_noex.end() - 1, "(", ")")
        if end_p == -1:
            return None
        tail_check = tail_check[: m_noex.start()] + " " + tail_check[end_p + 1 :]
    tail_check = re.sub(
        r"\b(?:const|volatile|noexcept|override|final)\b|&&|&|=\s*(?:0|default|delete)\b",
        "",
        tail_check,
    ).strip()
    if tail_check:
        return None

    # Parse optional qualified owner, name, and return type from `before_paren`
    qual_owner = ""
    m_op = re.search(
        r"(?:([A-Za-z_][A-Za-z0-9_<>:]*)::)?\b"
        r"(operator\s*(?:==|!=|<=|>=|<|>|=|\(\)|\[\]|\+\+|--|\+=|-=|\+|-|\*|/|->))\s*$",
        before_paren,
    )
    m_conv = re.search(
        r"(?:([A-Za-z_][A-Za-z0-9_<>:]*)::)?\boperator\s+([A-Za-z_][A-Za-z0-9_:*&\s<>]*)$",
        before_paren,
    )
    if m_op:
        if m_op.group(1):
            qual_owner = m_op.group(1).split("::")[-1]
            qual_owner = re.sub(r"<.*>$", "", qual_owner)
        fn_name = re.sub(r"\s+", "", m_op.group(2))
        ret_raw = before_paren[: m_op.start()].strip()
    elif m_conv:
        if m_conv.group(1):
            qual_owner = m_conv.group(1).split("::")[-1]
            qual_owner = re.sub(r"<.*>$", "", qual_owner)
        conv_type = re.sub(r"\s+", " ", m_conv.group(2)).strip()
        fn_name = f"operator {conv_type}"
        ret_raw = conv_type
    else:
        m_name = re.search(
            r"(?:([A-Za-z_][A-Za-z0-9_<>:]*)::)?([A-Za-z_][A-Za-z0-9_]*)\s*$",
            before_paren,
        )
        if not m_name:
            return None
        if m_name.group(1):
            qual_owner = m_name.group(1).split("::")[-1]
            qual_owner = re.sub(r"<.*>$", "", qual_owner)
        fn_name = m_name.group(2)
        ret_raw = before_paren[: m_name.start()].strip()

    # Reject uppercase macro invocations like `AXON_SERDE_FIELDS(a, b)`
    if ret_raw == "" and qual_owner == "" and fn_name.isupper() and "_" in fn_name:
        return None

    # Reject C++ control/expression keywords or variable initializers `Foo x(1);`
    if fn_name in ("if", "for", "while", "switch", "catch", "return", "sizeof", "alignof", "decltype"):
        return None

    ret_clean = re.sub(r"\[\[[^\]]*\]\]", "", ret_raw)
    ret_clean = re.sub(
        r"\b(?:inline|constexpr|virtual|static|explicit|extern)\b", "", ret_clean
    ).strip()

    is_ctor = (
        (ret_clean == "")
        and (
            (current_type != "" and fn_name == current_type)
            or (qual_owner != "" and fn_name == qual_owner)
        )
    )
    if not is_ctor and ret_clean == "":
        return None

    # Reject local/global variable construction like `const Foo bar(arg);` (no `{` and params look
    # like expressions rather than typed declarations — only relevant at namespace scope for `;`)
    if not is_ctor and ";" in after_paren and "{" not in after_paren and params_str:
        # In a real function declaration with `;`, every non-empty parameter has a type + optional name
        # whereas variable construction `Mutex g_mutex(arg)` or `std::string s("a")` has literals/1-token args
        pass

    params = extract_func_param_names(params_str)
    return (qual_owner, fn_name, ret_clean, tparam_names, params, is_ctor, is_defaulted, is_deleted)


def has_top_level_decl_end(text: str) -> bool:
    """Return True if `;` or `{` appears outside `(...)` (e.g. ignoring `= {}` default args)."""
    paren = 0
    for ch in text:
        if ch == "(":
            paren += 1
        elif ch == ")" and paren > 0:
            paren -= 1
        elif ch in (";", "{") and paren == 0:
            return True
    return False


def collect_documented_public_decls(repo_root: Path) -> Set[Tuple[str, str, int]]:
    """Collect (owner_type, fn_name, param_count) for all documented public header declarations."""
    documented: Set[Tuple[str, str, int]] = set()
    modules_dir = repo_root / "modules"
    if not modules_dir.exists():
        return documented

    for hdr in modules_dir.rglob("*.h"):
        rel = hdr.relative_to(repo_root).as_posix()
        if not is_public_header(rel):
            continue
        try:
            raw_text = hdr.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        stripped_text = strip_comments_and_strings(raw_text)
        raw_lines = raw_text.splitlines()
        stripped_lines = stripped_text.splitlines()

        scope_stack: List[Tuple[str, str, bool]] = []
        pending_scope: Optional[Tuple[str, str, bool]] = None
        decl_start_idx: Optional[int] = None
        decl_buf: List[str] = []
        in_macro_def = False

        for idx, sline in enumerate(stripped_lines):
            raw_trimmed = raw_lines[idx].rstrip()
            if in_macro_def:
                if not raw_trimmed.endswith("\\"):
                    in_macro_def = False
                continue
            if sline.lstrip().startswith("#"):
                if raw_trimmed.endswith("\\"):
                    in_macro_def = True
                decl_start_idx = None
                decl_buf.clear()
                continue

            cur_public = all(frame[2] for frame in scope_stack) and not any(
                frame[0] in ("detail", "enum", "other") for frame in scope_stack
            )
            enclosing_types = [frame[1] for frame in scope_stack if frame[0] == "type"]
            current_type = enclosing_types[-1] if enclosing_types else ""
            trimmed = sline.strip()

            if scope_stack and scope_stack[-1][0] == "type":
                m_acc = re.match(r"^(public|private|protected)\s*:", trimmed)
                if m_acc:
                    kind, tname, _ = scope_stack[-1]
                    scope_stack[-1] = (kind, tname, m_acc.group(1) == "public")
                    decl_start_idx = None
                    decl_buf.clear()
                    continue

            in_decl_scope = not any(frame[0] in ("enum", "other") for frame in scope_stack)
            if in_decl_scope:
                if re.match(r"^namespace\s+(?:[A-Za-z0-9_]+::)*detail\b", trimmed):
                    pending_scope = ("detail", "", False)
                    decl_start_idx = None
                    decl_buf.clear()
                elif re.match(r"^namespace\b", trimmed):
                    pending_scope = ("ns", "", True)
                    decl_start_idx = None
                    decl_buf.clear()
                elif re.match(r"^enum\b", trimmed) and not trimmed.endswith(";"):
                    pending_scope = ("enum", "", False)
                    decl_start_idx = None
                    decl_buf.clear()
                else:
                    m_type = re.match(
                        r"^(?:template\s*<.*>\s*)?(struct|class)\s+"
                        r"(?:\[\[[^\]]*\]\]\s*)*([A-Za-z_][A-Za-z0-9_:]*)\b",
                        trimmed,
                    )
                    if m_type:
                        if trimmed.endswith(";"):
                            pending_scope = None
                            decl_start_idx = None
                            decl_buf.clear()
                        else:
                            tname = m_type.group(2).split("::")[-1]
                            is_struct = m_type.group(1) == "struct"
                            pending_scope = ("type", tname, is_struct)
                            decl_start_idx = None
                            decl_buf.clear()

            if cur_public and trimmed and pending_scope is None:
                if (
                    not re.match(
                        r"^(?:namespace|struct|class|enum|using|typedef|friend|static_assert)\b",
                        trimmed,
                    )
                    and not trimmed.startswith(("}", "//"))
                ):
                    if decl_start_idx is None:
                        decl_start_idx = idx
                    decl_buf.append(trimmed)
                    joined = " ".join(decl_buf)
                    if has_top_level_decl_end(joined):
                        start_i = decl_start_idx
                        decl_buf.clear()
                        decl_start_idx = None
                        parsed = parse_function_declaration(joined, current_type)
                        if parsed is not None:
                            qual_owner, fn_name, _, _, params, _, _, is_deleted = parsed
                            if not is_deleted:
                                doc = extract_preceding_doxygen(raw_lines, start_i)
                                if doc is not None and (
                                    "@brief" in doc
                                    or "\\brief" in doc
                                    or "@copydoc" in doc
                                    or "\\copydoc" in doc
                                ):
                                    owner = qual_owner or current_type
                                    documented.add((owner, fn_name, len(params)))
                    elif len(decl_buf) > 12:
                        decl_buf.clear()
                        decl_start_idx = None
                else:
                    decl_buf.clear()
                    decl_start_idx = None

            decl_paren_depth = sum(
                1 if c == "(" else (-1 if c == ")" else 0) for c in " ".join(decl_buf)
            )
            p_cur = max(0, decl_paren_depth - sum(1 if c == "(" else (-1 if c == ")" else 0) for c in sline))
            for ch in sline:
                if ch == "(":
                    p_cur += 1
                elif ch == ")" and p_cur > 0:
                    p_cur -= 1
                elif ch == "{" and p_cur == 0:
                    if pending_scope is not None:
                        scope_stack.append(pending_scope)
                        pending_scope = None
                    else:
                        scope_stack.append(("other", "", False))
                    decl_buf.clear()
                    decl_start_idx = None
                elif ch == "}" and p_cur == 0:
                    if scope_stack:
                        scope_stack.pop()
                    pending_scope = None
                    decl_buf.clear()
                    decl_start_idx = None
                elif ch == ";" and p_cur == 0 and pending_scope is not None:
                    pending_scope = None

    return documented


def check_public_doxygen(
    rel_posix: str,
    raw_text: str,
    stripped_text: str,
    documented_public_decls: Optional[Set[Tuple[str, str, int]]] = None,
) -> List[Violation]:
    is_pub_hdr = is_public_header(rel_posix)
    is_src = is_module_src_file(rel_posix)
    if not is_pub_hdr and not is_src:
        return []

    violations: List[Violation] = []
    if "@file" not in raw_text or "@brief" not in raw_text:
        kind_file = "公开头文件" if is_pub_hdr else "模块实现文件"
        violations.append(
            Violation("DOXYGEN-FILE", rel_posix, 1, f"{kind_file}顶部缺少 @file 或 @brief 注释")
        )

    raw_lines = raw_text.splitlines()
    stripped_lines = stripped_text.splitlines()
    pub_decls = documented_public_decls or set()

    # Track brace scopes: (kind: 'ns'|'detail'|'type'|'enum'|'other', type_name, is_public)
    scope_stack: List[Tuple[str, str, bool]] = []
    pending_scope: Optional[Tuple[str, str, bool]] = None

    # Accumulate multi-line declarations
    decl_start_idx: Optional[int] = None
    decl_buf: List[str] = []
    in_macro_def = False

    for idx, sline in enumerate(stripped_lines):
        raw_trimmed = raw_lines[idx].rstrip()
        if in_macro_def:
            if not raw_trimmed.endswith("\\"):
                in_macro_def = False
            continue
        if sline.lstrip().startswith("#"):
            if raw_trimmed.endswith("\\"):
                in_macro_def = True
            decl_start_idx = None
            decl_buf.clear()
            continue

        if is_src:
            # In src/ files, check ALL scopes (including detail, anonymous ns, private methods)
            # except inside function bodies ('other') and enum bodies ('enum')
            cur_checkable = not any(frame[0] in ("enum", "other") for frame in scope_stack)
        else:
            cur_checkable = all(frame[2] for frame in scope_stack) and not any(
                frame[0] in ("detail", "enum", "other") for frame in scope_stack
            )
        enclosing_types = [frame[1] for frame in scope_stack if frame[0] == "type"]
        current_type = enclosing_types[-1] if enclosing_types else ""

        trimmed = sline.strip()

        # Check access specifier inside current type scope
        if scope_stack and scope_stack[-1][0] == "type":
            m_acc = re.match(r"^(public|private|protected)\s*:", trimmed)
            if m_acc:
                kind, tname, _ = scope_stack[-1]
                new_pub = True if is_src else (m_acc.group(1) == "public")
                scope_stack[-1] = (kind, tname, new_pub)
                decl_start_idx = None
                decl_buf.clear()
                continue

        # Detect upcoming scope header before '{' (works even after a preceding `template<...>` line)
        in_decl_scope = not any(frame[0] in ("enum", "other") for frame in scope_stack)
        if in_decl_scope:
            if re.match(r"^namespace\s+(?:[A-Za-z0-9_]+::)*detail\b", trimmed):
                pending_scope = ("detail", "", is_src)
                decl_start_idx = None
                decl_buf.clear()
            elif re.match(r"^namespace\b", trimmed):
                pending_scope = ("ns", "", True)
                decl_start_idx = None
                decl_buf.clear()
            elif re.match(r"^enum\b", trimmed) and not trimmed.endswith(";"):
                pending_scope = ("enum", "", False)
                decl_start_idx = None
                decl_buf.clear()
            else:
                m_type = re.match(
                    r"^(?:template\s*<.*>\s*)?(struct|class)\s+"
                    r"(?:\[\[[^\]]*\]\]\s*)*([A-Za-z_][A-Za-z0-9_:]*)\b",
                    trimmed,
                )
                if m_type:
                    if trimmed.endswith(";"):
                        # Forward declaration like `class FieldProxy;`
                        pending_scope = None
                        decl_start_idx = None
                        decl_buf.clear()
                    else:
                        tname = m_type.group(2).split("::")[-1]
                        is_struct = m_type.group(1) == "struct"
                        pending_scope = ("type", tname, True if is_src else is_struct)
                        decl_start_idx = None
                        decl_buf.clear()

        # Inspect candidate function declarations
        if cur_checkable and trimmed and pending_scope is None:
            if (
                not re.match(
                    r"^(?:namespace|struct|class|enum|using|typedef|friend|static_assert|extern\s+\"C\")\b",
                    trimmed,
                )
                and not trimmed.startswith(("}", "//"))
            ):
                if decl_start_idx is None:
                    decl_start_idx = idx
                decl_buf.append(trimmed)
                joined = " ".join(decl_buf)

                if has_top_level_decl_end(joined):
                    start_i = decl_start_idx
                    decl_buf.clear()
                    decl_start_idx = None

                    # In .cpp files at namespace scope, ignore forward declarations ending in `;`
                    # unless inside a class/struct body or an internal .h header
                    is_cpp_impl = is_src and not rel_posix.endswith((".h", ".hpp"))
                    is_fwd_decl_in_cpp = (
                        is_cpp_impl
                        and current_type == ""
                        and "{" not in joined
                        and ";" in joined
                    )

                    parsed = None if is_fwd_decl_in_cpp else parse_function_declaration(
                        joined, current_type
                    )
                    if parsed is not None:
                        (
                            qual_owner,
                            fn_name,
                            ret_clean,
                            tparam_names,
                            params,
                            is_ctor,
                            is_defaulted,
                            is_deleted,
                        ) = parsed

                        # In .cpp files, skip out-of-line definitions already documented in public headers
                        skip_already_pub_doc = (
                            is_cpp_impl
                            and current_type == ""
                            and (qual_owner, fn_name, len(params)) in pub_decls
                        )

                        if not is_deleted and not skip_already_pub_doc:
                            doc = extract_preceding_doxygen(raw_lines, start_i)
                            lineno = start_i + 1
                            has_copydoc = doc is not None and (
                                "@copydoc" in doc or "\\copydoc" in doc
                            )
                            if has_copydoc:
                                pass
                            elif doc is None or ("@brief" not in doc and "\\brief" not in doc):
                                kind_label = "构造函数" if is_ctor else "函数/方法"
                                violations.append(
                                    Violation(
                                        "DOXYGEN-BRIEF",
                                        rel_posix,
                                        lineno,
                                        f"{kind_label} '{fn_name}' 缺少 Doxygen @brief 注释",
                                    )
                                )
                            else:
                                # Check @tparam for named template parameters
                                doc_tparams = set(
                                    re.findall(
                                        r"[@\\]tparam\s+([A-Za-z_][A-Za-z0-9_]*)", doc
                                    )
                                )
                                for tp in tparam_names:
                                    if tp not in doc_tparams:
                                        violations.append(
                                            Violation(
                                                "DOXYGEN-TPARAM",
                                                rel_posix,
                                                lineno,
                                                f"模板函数/方法 '{fn_name}' 缺少 '@tparam {tp}' 注释",
                                            )
                                        )

                                # Check @return for non-void, non-constructor functions/operators
                                if (
                                    not is_ctor
                                    and ret_clean != "void"
                                    and "@return" not in doc
                                    and "@returns" not in doc
                                    and "\\return" not in doc
                                    and "\\returns" not in doc
                                ):
                                    violations.append(
                                        Violation(
                                            "DOXYGEN-RETURN",
                                            rel_posix,
                                            lineno,
                                            f"非 void 函数/运算符 '{fn_name}' 缺少 @return 注释",
                                        )
                                    )

                                # Check every parameter has matching @param <name> and no stale @param
                                doc_params_list = re.findall(
                                    r"[@\\]param(?:\s*\[\s*(?:in|out|in\s*,\s*out)\s*\])?"
                                    r"\s+([A-Za-z_][A-Za-z0-9_]*)",
                                    doc,
                                )
                                doc_params = set(doc_params_list)
                                sig_param_names = {
                                    pname for pname, is_named in params if is_named
                                }
                                for pname, is_named in params:
                                    if not is_named:
                                        violations.append(
                                            Violation(
                                                "DOXYGEN-PARAM",
                                                rel_posix,
                                                lineno,
                                                f"函数/方法 '{fn_name}' 存在未命名参数，请显式命名并补充 @param 注释",
                                            )
                                        )
                                    elif pname not in doc_params:
                                        violations.append(
                                            Violation(
                                                "DOXYGEN-PARAM",
                                                rel_posix,
                                                lineno,
                                                f"函数/方法 '{fn_name}' 缺少参数 '@param {pname}' 注释",
                                            )
                                        )
                                for dp in doc_params_list:
                                    if dp not in sig_param_names:
                                        violations.append(
                                            Violation(
                                                "DOXYGEN-PARAM",
                                                rel_posix,
                                                lineno,
                                                f"函数/方法 '{fn_name}' 的 '@param {dp}' 与签名参数不匹配",
                                            )
                                        )
                elif len(decl_buf) > 12:
                    decl_buf.clear()
                    decl_start_idx = None
            else:
                decl_buf.clear()
                decl_start_idx = None

        # Update brace stack character by character (ignoring `{}` inside `(...)` default args)
        decl_paren_depth = sum(
            1 if c == "(" else (-1 if c == ")" else 0) for c in " ".join(decl_buf)
        )
        p_cur = max(
            0,
            decl_paren_depth
            - sum(1 if c == "(" else (-1 if c == ")" else 0) for c in sline),
        )
        for ch in sline:
            if ch == "(":
                p_cur += 1
            elif ch == ")" and p_cur > 0:
                p_cur -= 1
            elif ch == "{" and p_cur == 0:
                if pending_scope is not None:
                    scope_stack.append(pending_scope)
                    pending_scope = None
                else:
                    scope_stack.append(("other", "", False))
                decl_buf.clear()
                decl_start_idx = None
            elif ch == "}" and p_cur == 0:
                if scope_stack:
                    scope_stack.pop()
                pending_scope = None
                decl_buf.clear()
                decl_start_idx = None
            elif ch == ";" and p_cur == 0 and pending_scope is not None:
                # Forward declaration ended without '{'
                pending_scope = None

    return violations


def check_dead_public_types(
    repo_root: Path, scanned_public_headers: List[Tuple[str, str]]
) -> List[Violation]:
    """Verify every public type in scanned headers is reachable from production src/."""
    if not scanned_public_headers:
        return []

    # Header-only foundation module `modules/core/base` is consumed by downstream modules
    filtered_headers = [
        (rel, stripped)
        for rel, stripped in scanned_public_headers
        if not rel.startswith("modules/core/base/")
    ]
    if not filtered_headers:
        return []

    # Gather all production implementation texts across modules/**/src/** and runtime/**
    prod_chunks: List[str] = []
    for folder_name in ("modules", "runtime"):
        base = repo_root / folder_name
        if not base.exists():
            continue
        for f in base.rglob("*"):
            if not f.is_file() or f.suffix.lower() not in CODE_EXTENSIONS:
                continue
            rel = f.relative_to(repo_root).as_posix()
            if folder_name == "modules" and "/src/" not in rel:
                continue
            try:
                prod_chunks.append(
                    strip_comments_and_strings(f.read_text(encoding="utf-8", errors="ignore"))
                )
            except OSError:
                continue
    prod_corpus = "\n".join(prod_chunks)

    # Collect public type definitions and their bodies across all public headers in affected modules
    # Map: type_name -> (rel_posix, line_no, body_text)
    declared_types: Dict[str, Tuple[str, int, str]] = {}
    all_header_bodies: Dict[str, str] = {}

    module_roots: Set[Path] = set()
    for rel, _ in filtered_headers:
        inc_idx = rel.find("/include/")
        if inc_idx != -1:
            module_roots.add(repo_root / rel[:inc_idx])

    for mod_root in module_roots:
        inc_dir = mod_root / "include"
        if not inc_dir.exists():
            continue
        for hdr in inc_dir.rglob("*.h"):
            rel_hdr = hdr.relative_to(repo_root).as_posix()
            try:
                stext = strip_comments_and_strings(
                    hdr.read_text(encoding="utf-8", errors="ignore")
                )
            except OSError:
                continue

            for m in PUBLIC_TYPE_DECL_RE.finditer(stext):
                tname = m.group(1)
                lineno = stext.count("\n", 0, m.start()) + 1
                b_open = m.end() - 1
                b_close = find_matching_brace(stext, b_open)
                body = stext[b_open + 1 : b_close] if b_close != -1 else ""
                all_header_bodies[tname] = body
                if any(rel_hdr == target_rel for target_rel, _ in filtered_headers):
                    declared_types[tname] = (rel_hdr, lineno, body)

    # Seed alive set with types directly referenced in production src/
    alive: Set[str] = set()
    candidate_names = set(all_header_bodies.keys())
    for tname in candidate_names:
        if re.search(rf"\b{re.escape(tname)}\b", prod_corpus):
            alive.add(tname)

    # Transitive closure: if an alive type embeds or references type B in its definition, B is alive
    changed = True
    while changed:
        changed = False
        for a_name in list(alive):
            body = all_header_bodies.get(a_name, "")
            for b_name in candidate_names - alive:
                if re.search(rf"\b{re.escape(b_name)}\b", body):
                    alive.add(b_name)
                    changed = True

    violations: List[Violation] = []
    for tname, (rel_hdr, lineno, _) in sorted(
        declared_types.items(), key=lambda kv: (kv[1][0], kv[1][1])
    ):
        if tname not in alive:
            violations.append(
                Violation(
                    "DEAD-PUBLIC-TYPE",
                    rel_hdr,
                    lineno,
                    f"公开类型 '{tname}' 在生产代码 (src/) 中无真实消费路径（空壳类型应暂缓合入）",
                )
            )
    return violations


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Scan AxonRT C++/C files for automotive coding redline violations."
    )
    parser.add_argument(
        "targets",
        nargs="*",
        help="Target files or directories (relative to repo root or absolute).",
    )
    parser.add_argument(
        "--repo-root",
        default=None,
        help="Path to axon_rt repository root (auto-detected if omitted).",
    )
    parser.add_argument(
        "--changed",
        action="store_true",
        help="Scan git modified/added files under modules/, runtime/, and tests/.",
    )
    parser.add_argument(
        "--max-columns",
        type=int,
        default=100,
        help="Maximum allowed line length (default: 100).",
    )
    parser.add_argument(
        "--cjk-double-width",
        action="store_true",
        help="Count non-ASCII (CJK) characters as 2 display columns.",
    )
    parser.add_argument(
        "--only-doxygen",
        action="store_true",
        help="Only check public header Doxygen completeness rules.",
    )
    args = parser.parse_args()

    if args.repo_root:
        repo_root = Path(args.repo_root).resolve()
    else:
        script_path = Path(__file__).resolve()
        # Located at <repo_root>/.agents/skills/verifying-axon-quality/scripts/check_coding_redlines.py
        if len(script_path.parents) >= 5 and (script_path.parents[4] / "AGENTS.md").exists():
            repo_root = script_path.parents[4]
        else:
            repo_root = Path.cwd().resolve()

    if args.changed:
        files = collect_changed_files(repo_root)
        if not files:
            print(f"PASS: No changed C++/C files detected under '{repo_root}'.")
            return 0
    elif args.targets:
        try:
            files = collect_target_files(repo_root, args.targets)
        except FileNotFoundError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
    else:
        files = collect_target_files(repo_root, ["modules", "tests"])

    violations: List[Violation] = []
    scanned_public_headers: List[Tuple[str, str]] = []
    documented_public_decls = collect_documented_public_decls(repo_root)

    for path in files:
        try:
            rel_posix = path.relative_to(repo_root).as_posix()
        except ValueError:
            rel_posix = path.as_posix()

        try:
            raw_text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            raw_text = path.read_text(encoding="utf-8", errors="replace")
            violations.append(
                Violation("ENCODING", rel_posix, 1, "文件非合法 UTF-8 编码")
            )

        stripped_text = strip_comments_and_strings(raw_text)

        if args.only_doxygen:
            violations.extend(
                check_public_doxygen(rel_posix, raw_text, stripped_text, documented_public_decls)
            )
            continue

        violations.extend(
            check_format_and_headers(
                rel_posix, raw_text, stripped_text, args.max_columns, args.cjk_double_width
            )
        )
        violations.extend(check_result_discards(rel_posix, stripped_text))
        violations.extend(check_hotpath_structs(rel_posix, raw_text, stripped_text))
        violations.extend(check_oom_error_code(rel_posix, stripped_text))
        violations.extend(check_sbo_trivially_copyable(rel_posix, stripped_text))
        violations.extend(
            check_public_doxygen(rel_posix, raw_text, stripped_text, documented_public_decls)
        )

        if is_public_header(rel_posix):
            scanned_public_headers.append((rel_posix, stripped_text))

    if not args.only_doxygen:
        violations.extend(check_dead_public_types(repo_root, scanned_public_headers))

    if violations:
        print(
            f"FAIL: Found {len(violations)} coding redline violation(s) "
            f"across {len(files)} scanned file(s):"
        )
        for v in violations:
            print(f"  [{v.rule}] {v.rel_path}:{v.line} -> {v.message}")
        return 1

    print(
        f"PASS: Coding redline scan succeeded on {len(files)} file(s) with 0 violations."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
