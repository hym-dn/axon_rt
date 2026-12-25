#!/usr/bin/env python3
"""Mechanical redline gate for AxonRT C++/C modules.

Enforces coding-standard.md & AGENTS.md §2.5 guardrails without requiring external
clang-format / clang-tidy binaries on the developer host:
  1. Header & format discipline (.hpp ban, #pragma once, no 'using namespace' in .h,
     no tabs, no trailing whitespace, <= 100 columns, Doxygen '*' alignment).
  2. No discarded Result / return values via static_cast<void>(...) or (void)expr
     in production code (modules/ and runtime/).
  3. Hot-path struct triviality (*View, *Slot, *Packet, *TickTask, *SnapshotTask):
     ban owning dynamic members (std::string/vector/map/function/shared_ptr) and
     require static_assert(std::is_trivially_copyable_v<T>).
  4. Zero dead public types: every public struct/class/enum declared in
     include/axon/** must be reachable from production src/ implementation files.
  5. Public header Doxygen completeness: @file/@brief on files, plus @brief, @param
     (when parameters exist), and @return (for all non-void functions/operators,
     including one-line constexpr methods, operator==/!=/<, and move ctor/assign).
  6. OOM error-code consistency: catch (const std::bad_alloc&) in production code
     must map to StatusCode::kInternalError (never kBufferTooSmall).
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
        lookback_start = max(0, start_line - 12)
        preceding_doc = "\n".join(raw_lines[lookback_start:start_line])
        is_hotpath = name.endswith(HOTPATH_STRUCT_SUFFIXES) or ("[热路径" in preceding_doc)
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


def check_public_doxygen(
    rel_posix: str, raw_text: str, stripped_text: str
) -> List[Violation]:
    if not is_public_header(rel_posix):
        return []

    violations: List[Violation] = []
    if "@file" not in raw_text or "@brief" not in raw_text:
        violations.append(
            Violation("DOXYGEN-FILE", rel_posix, 1, "公开头文件顶部缺少 @file 或 @brief 注释")
        )

    raw_lines = raw_text.splitlines()
    stripped_lines = stripped_text.splitlines()

    # Track brace scopes to know current class/struct name, public visibility, and detail ns
    scope_stack: List[Tuple[str, str, bool]] = []
    # tuple: (kind: 'ns'|'detail'|'type'|'other', type_name, is_public)
    pending_scope: Optional[Tuple[str, str, bool]] = None

    # Accumulate multi-line declarations at public scope
    decl_start_idx: Optional[int] = None
    decl_buf: List[str] = []

    func_re = re.compile(
        r"^(?P<prefix>.+?)\b(?P<name>operator\s*(?:==|!=|<=|>=|<|>|=|\(\)|\[\])|"
        r"[A-Za-z_][A-Za-z0-9_]*)\s*\((?P<params>[^)]*)\)\s*"
        r"(?:const\s*)?(?:noexcept(?:\([^)]*\))?\s*)?(?:=\s*(?:0|default)\s*)?(?:;|(?=\{))$"
    )
    move_ctor_re = re.compile(
        r"^(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s*\(\s*(?P<param_type>[A-Za-z_][A-Za-z0-9_]*)\s*&&"
        r"[^)]*\)\s*(?:noexcept(?:\([^)]*\))?\s*)?(?:=\s*default\s*)?(?:;|(?=\{))$"
    )

    for idx, sline in enumerate(stripped_lines):
        cur_public = all(frame[2] for frame in scope_stack) and not any(
            frame[0] == "detail" for frame in scope_stack
        )
        enclosing_types = [frame[1] for frame in scope_stack if frame[0] == "type"]
        current_type = enclosing_types[-1] if enclosing_types else ""

        trimmed = sline.strip()

        # Check access specifier inside current type scope
        if scope_stack and scope_stack[-1][0] == "type":
            m_acc = re.match(r"^(public|private|protected)\s*:", trimmed)
            if m_acc:
                kind, tname, _ = scope_stack[-1]
                scope_stack[-1] = (kind, tname, m_acc.group(1) == "public")
                decl_start_idx = None
                decl_buf.clear()
                continue

        # Detect upcoming scope header before '{'
        if decl_start_idx is None:
            if re.match(r"^namespace\s+[A-Za-z0-9_:]+\bdetail\b", trimmed):
                pending_scope = ("detail", "", False)
            elif re.match(r"^namespace\b", trimmed):
                pending_scope = ("ns", "", True)
            else:
                m_type = re.match(
                    r"^(?:template\s*<[^>]*>\s*)?(struct|class)\s+([A-Za-z_][A-Za-z0-9_]*)\b",
                    trimmed,
                )
                if m_type and not trimmed.endswith(";"):
                    is_struct = m_type.group(1) == "struct"
                    pending_scope = ("type", m_type.group(2), is_struct)

        # Inspect candidate function declarations at public non-detail scope
        if cur_public and trimmed and not trimmed.startswith("#"):
            if (
                not re.match(r"^(?:namespace|struct|class|enum|using|typedef|friend|static_assert)\b", trimmed)
                and not trimmed.startswith(("}", "//"))
            ):
                if decl_start_idx is None:
                    decl_start_idx = idx
                decl_buf.append(trimmed)
                joined = " ".join(decl_buf)

                # Strip inline body on single-line methods: `... noexcept { return x; }`
                head = joined.split("{", 1)[0].strip() if "{" in joined else joined
                if ";" in joined or "{" in joined:
                    decl_buf.clear()
                    start_i = decl_start_idx
                    decl_start_idx = None

                    if "= delete" not in head and "~" not in head:
                        is_defaulted = "= default" in head
                        m_mctor = move_ctor_re.match(head if head.endswith(";") else head + ";")
                        if (
                            m_mctor
                            and current_type
                            and m_mctor.group("name") == current_type
                            and m_mctor.group("param_type") == current_type
                        ):
                            doc = extract_preceding_doxygen(raw_lines, start_i)
                            lineno = start_i + 1
                            if doc is None or "@brief" not in doc:
                                violations.append(
                                    Violation(
                                        "DOXYGEN-BRIEF",
                                        rel_posix,
                                        lineno,
                                        f"公开移动构造函数 '{current_type}' 缺少 Doxygen @brief 注释",
                                    )
                                )
                            elif "@param" not in doc:
                                violations.append(
                                    Violation(
                                        "DOXYGEN-PARAM",
                                        rel_posix,
                                        lineno,
                                        f"公开移动构造函数 '{current_type}' 缺少 @param 注释",
                                    )
                                )
                        else:
                            m_fn = func_re.match(head if head.endswith(";") else head + ";")
                            if m_fn:
                                fn_name = re.sub(r"\s+", "", m_fn.group("name"))
                                if not (is_defaulted and fn_name != "operator="):
                                    prefix = m_fn.group("prefix").strip()
                                    params = m_fn.group("params").strip()

                                    # Clean qualifiers from return type
                                    ret_clean = re.sub(r"\[\[[^\]]*\]\]", "", prefix)
                                    ret_clean = re.sub(r"template\s*<[^>]*>", "", ret_clean)
                                    ret_clean = re.sub(
                                        r"\b(?:inline|constexpr|virtual|static|explicit)\b",
                                        "",
                                        ret_clean,
                                    ).strip()

                                    # Skip constructors (fn_name == current_type and empty return type)
                                    is_ctor = (fn_name == current_type) and (ret_clean == "")
                                    if not is_ctor and ret_clean != "":
                                        doc = extract_preceding_doxygen(raw_lines, start_i)
                                        lineno = start_i + 1
                                        if doc is None or "@brief" not in doc:
                                            violations.append(
                                                Violation(
                                                    "DOXYGEN-BRIEF",
                                                    rel_posix,
                                                    lineno,
                                                    f"公开函数/方法 '{fn_name}' 缺少 Doxygen @brief 注释",
                                                )
                                            )
                                        else:
                                            if ret_clean != "void" and (
                                                "@return" not in doc and "@returns" not in doc
                                            ):
                                                violations.append(
                                                    Violation(
                                                        "DOXYGEN-RETURN",
                                                        rel_posix,
                                                        lineno,
                                                        f"非 void 公开函数/运算符 '{fn_name}' 缺少 @return 注释",
                                                    )
                                                )
                                            has_params = bool(params) and params != "void"
                                            if has_params and "@param" not in doc:
                                                violations.append(
                                                    Violation(
                                                        "DOXYGEN-PARAM",
                                                        rel_posix,
                                                        lineno,
                                                        f"带参公开函数/运算符 '{fn_name}' 缺少 @param 注释",
                                                    )
                                                )
                elif len(decl_buf) > 8:
                    decl_buf.clear()
                    decl_start_idx = None
            else:
                decl_buf.clear()
                decl_start_idx = None

        # Update brace stack character by character
        for ch in sline:
            if ch == "{":
                if pending_scope is not None:
                    scope_stack.append(pending_scope)
                    pending_scope = None
                else:
                    parent_pub = scope_stack[-1][2] if scope_stack else True
                    scope_stack.append(("other", "", False and parent_pub))
                decl_buf.clear()
                decl_start_idx = None
            elif ch == "}":
                if scope_stack:
                    scope_stack.pop()
                pending_scope = None
                decl_buf.clear()
                decl_start_idx = None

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

        violations.extend(
            check_format_and_headers(
                rel_posix, raw_text, stripped_text, args.max_columns, args.cjk_double_width
            )
        )
        violations.extend(check_result_discards(rel_posix, stripped_text))
        violations.extend(check_hotpath_structs(rel_posix, raw_text, stripped_text))
        violations.extend(check_oom_error_code(rel_posix, stripped_text))
        violations.extend(check_public_doxygen(rel_posix, raw_text, stripped_text))

        if is_public_header(rel_posix):
            scanned_public_headers.append((rel_posix, stripped_text))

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
