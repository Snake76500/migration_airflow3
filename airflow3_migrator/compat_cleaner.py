"""
Cleaner to strip Airflow 2 / Airflow 3 dual-compatibility constructs
(AIRFLOW_V_3_0_PLUS) and leave clean, pure Airflow 3 Python code.
"""

import ast
import re
import textwrap
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional, Set, Tuple

from .backup import BackupManager
from .scanner import FileType, ProjectScanner


@dataclass
class CleanCompatResult:
    files_scanned: int = 0
    files_modified: List[Path] = field(default_factory=list)
    total_changes: int = 0
    backup_path: Optional[Path] = None


def _is_v3_flag(node: ast.AST) -> bool:
    return isinstance(node, ast.Name) and node.id == "AIRFLOW_V_3_0_PLUS"


def _is_not_v3_flag(node: ast.AST) -> bool:
    return isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not) and _is_v3_flag(node.operand)


def _line_byte_slice(line: str, start_byte: int, end_byte: int) -> str:
    b = line.encode("utf-8")
    return b[start_byte:end_byte].decode("utf-8")


def _replace_ast_span(
    lines: List[str],
    start_lineno: int,
    start_col: int,
    end_lineno: int,
    end_col: int,
    replacement: str,
) -> List[str]:
    """Replaces a 1-indexed (lineno, utf8 byte col) span in keepends=True lines."""
    s_idx = start_lineno - 1
    e_idx = end_lineno - 1
    prefix = lines[s_idx].encode("utf-8")[:start_col].decode("utf-8")
    suffix = lines[e_idx].encode("utf-8")[end_col:].decode("utf-8")
    new_chunk = prefix + replacement + suffix
    new_lines = list(lines)
    new_lines[s_idx : e_idx + 1] = new_chunk.splitlines(keepends=True) if new_chunk else []
    return new_lines


def _extract_ast_span(
    lines: List[str],
    start_lineno: int,
    start_col: int,
    end_lineno: int,
    end_col: int,
) -> str:
    s_idx = start_lineno - 1
    e_idx = end_lineno - 1
    if s_idx == e_idx:
        return _line_byte_slice(lines[s_idx], start_col, end_col)
    parts = [lines[s_idx].encode("utf-8")[start_col:].decode("utf-8")]
    parts.extend(lines[s_idx + 1 : e_idx])
    parts.append(lines[e_idx].encode("utf-8")[:end_col].decode("utf-8"))
    return "".join(parts)


def _simplify_schedule_unpack(content: str) -> Tuple[str, int]:
    """
    Converts:
        **({"schedule": <val>} if AIRFLOW_V_3_0_PLUS else {"schedule_interval": <val>})
    into:
        schedule=<val>
    """
    pattern = re.compile(
        r'\*\*\(\s*\{\s*["\']schedule["\']\s*:\s*(?P<val>[^}]+?)\s*\}\s*'
        r'if\s+AIRFLOW_V_3_0_PLUS\s+else\s*'
        r'\{\s*["\']schedule_interval["\']\s*:\s*[^}]+?\s*\}\s*\)'
    )
    new_content, count = pattern.subn(lambda m: f"schedule={m.group('val').strip()}", content)
    return new_content, count


def _simplify_bool_and_flag(content: str) -> Tuple[str, int]:
    """Simplifies `AIRFLOW_V_3_0_PLUS and <expr>` -> `<expr>` and `<expr> and AIRFLOW_V_3_0_PLUS` -> `<expr>`."""
    count = 0
    new_content, c1 = re.subn(r"\bAIRFLOW_V_3_0_PLUS\s+and\s+", "", content)
    count += c1
    new_content, c2 = re.subn(r"\s+and\s+AIRFLOW_V_3_0_PLUS\b", "", new_content)
    count += c2
    return new_content, count


def _simplify_if_expressions(content: str) -> Tuple[str, int]:
    """Simplifies `(A if AIRFLOW_V_3_0_PLUS else B)` -> `A` (and `not AIRFLOW_V_3_0_PLUS` -> `B`)."""
    changes = 0
    for _ in range(50):
        try:
            tree = ast.parse(content)
        except SyntaxError:
            break

        target = None
        for node in ast.walk(tree):
            if isinstance(node, ast.IfExp) and (_is_v3_flag(node.test) or _is_not_v3_flag(node.test)):
                if node.end_lineno is not None and node.end_col_offset is not None:
                    target = node
                    break

        if target is None:
            break

        lines = content.splitlines(keepends=True)
        chosen = target.body if _is_v3_flag(target.test) else target.orelse
        chosen_src = _extract_ast_span(
            lines, chosen.lineno, chosen.col_offset, chosen.end_lineno, chosen.end_col_offset
        ).strip()

        s_line, s_col = target.lineno, target.col_offset
        e_line, e_col = target.end_lineno, target.end_col_offset

        # Strip immediately surrounding parentheses if present on the same line
        if s_line == e_line:
            line_b = lines[s_line - 1].encode("utf-8")
            if s_col > 0 and e_col < len(line_b) and line_b[s_col - 1 : s_col] == b"(" and line_b[e_col : e_col + 1] == b")":
                # Keep parentheses only if immediately preceded by an identifier/call (e.g. func(...))
                prev_char = line_b[s_col - 2 : s_col - 1] if s_col >= 2 else b""
                if not prev_char.isalnum() and prev_char not in (b"_", b")", b"]"):
                    s_col -= 1
                    e_col += 1

        new_lines = _replace_ast_span(lines, s_line, s_col, e_line, e_col, chosen_src)
        candidate = "".join(new_lines)
        try:
            ast.parse(candidate)
        except SyntaxError:
            break
        content = candidate
        changes += 1

    return content, changes


def _simplify_if_blocks(content: str) -> Tuple[str, int]:
    """Replaces `if AIRFLOW_V_3_0_PLUS: ... else: ...` with only the dedented Airflow 3 branch."""
    changes = 0
    for _ in range(50):
        try:
            tree = ast.parse(content)
        except SyntaxError:
            break

        target = None
        for node in ast.walk(tree):
            if isinstance(node, ast.If) and (_is_v3_flag(node.test) or _is_not_v3_flag(node.test)):
                if node.end_lineno is not None:
                    target = node
                    break

        if target is None:
            break

        lines = content.splitlines(keepends=True)
        if_line = lines[target.lineno - 1]
        base_indent = re.match(r"^\s*", if_line).group(0)

        branch = target.body if _is_v3_flag(target.test) else target.orelse
        if not branch:
            replacement = ""
        else:
            b_start = branch[0].lineno - 1
            b_end = (branch[-1].end_lineno or branch[-1].lineno)
            raw_branch = "".join(lines[b_start:b_end])
            dedented = textwrap.dedent(raw_branch)
            reindented_lines = []
            for ln in dedented.splitlines(keepends=True):
                if ln.strip():
                    reindented_lines.append(base_indent + ln)
                else:
                    reindented_lines.append(ln)
            replacement = "".join(reindented_lines)
            if replacement and not replacement.endswith("\n") and lines[target.end_lineno - 1].endswith("\n"):
                replacement += "\n"

        new_lines = list(lines)
        new_lines[target.lineno - 1 : target.end_lineno] = (
            replacement.splitlines(keepends=True) if replacement else []
        )
        candidate = "".join(new_lines)
        try:
            ast.parse(candidate)
        except SyntaxError:
            break
        content = candidate
        changes += 1

    return content, changes


def _remove_unused_legacy_aliases(content: str) -> Tuple[str, int]:
    """
    Removes bidirectional compat aliases generated by ImportsMigrationRule:
      - `EmptyOperator, EmptyOperator as DummyOperator` -> `EmptyOperator` (if DummyOperator unused)
      - `Asset, Asset as Dataset` -> `Asset` (if Dataset unused)
    """
    try:
        tree = ast.parse(content)
    except SyntaxError:
        return content, 0

    used_names: Set[str] = {
        node.id for node in ast.walk(tree) if isinstance(node, ast.Name)
    }

    legacy_aliases = {
        ("airflow.providers.standard.operators.empty", "EmptyOperator", "DummyOperator"),
        ("airflow.sdk", "Asset", "Dataset"),
    }

    lines = content.splitlines(keepends=True)
    changes = 0
    for node in sorted(
        (n for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)),
        key=lambda n: n.lineno,
        reverse=True,
    ):
        if not node.module:
            continue
        new_aliases = []
        removed_any = False
        for alias in node.names:
            if (node.module, alias.name, alias.asname) in legacy_aliases and alias.asname not in used_names:
                removed_any = True
            else:
                new_aliases.append(alias)
        if removed_any and new_aliases:
            start_idx = node.lineno - 1
            end_idx = node.end_lineno or node.lineno
            indent = re.match(r"^\s*", lines[start_idx]).group(0)
            formatted = ", ".join(f"{a.name} as {a.asname}" if a.asname else a.name for a in new_aliases)
            has_nl = lines[end_idx - 1].endswith("\n")
            lines[start_idx:end_idx] = [f"{indent}from {node.module} import {formatted}" + ("\n" if has_nl else "")]
            changes += 1

    return "".join(lines), changes


def _is_v3_compat_try_block(node: ast.Try) -> bool:
    """Detects `try: from ... import AIRFLOW_V_3_0_PLUS except ImportError: ... AIRFLOW_V_3_0_PLUS = ...`."""
    all_stmts = list(node.body) + [s for h in node.handlers for s in h.body] + list(node.orelse) + list(node.finalbody)
    defines_flag = False
    for stmt in all_stmts:
        if isinstance(stmt, ast.ImportFrom) and any(a.name == "AIRFLOW_V_3_0_PLUS" for a in stmt.names):
            defines_flag = True
        elif isinstance(stmt, ast.ImportFrom) and stmt.module == "airflow.version":
            continue
        elif isinstance(stmt, ast.Assign) and all(
            isinstance(t, ast.Name) and t.id == "AIRFLOW_V_3_0_PLUS" for t in stmt.targets
        ):
            defines_flag = True
        elif isinstance(stmt, ast.Pass):
            continue
        else:
            return False
    return defines_flag


def _remove_unused_v3_flag_definitions(content: str) -> Tuple[str, int]:
    """Removes AIRFLOW_V_3_0_PLUS try/except header or import if no references remain."""
    try:
        tree = ast.parse(content)
    except SyntaxError:
        return content, 0

    # Check if AIRFLOW_V_3_0_PLUS is still read anywhere (ast.Load)
    still_used = any(
        isinstance(n, ast.Name) and n.id == "AIRFLOW_V_3_0_PLUS" and isinstance(n.ctx, ast.Load)
        for n in ast.walk(tree)
    )
    if still_used:
        return content, 0

    lines = content.splitlines(keepends=True)
    changes = 0
    nodes_to_edit: List[ast.stmt] = []

    for node in tree.body:
        if isinstance(node, ast.Try) and _is_v3_compat_try_block(node):
            nodes_to_edit.append(node)
        elif isinstance(node, ast.ImportFrom) and any(a.name == "AIRFLOW_V_3_0_PLUS" for a in node.names):
            nodes_to_edit.append(node)
        elif isinstance(node, ast.Assign) and all(
            isinstance(t, ast.Name) and t.id == "AIRFLOW_V_3_0_PLUS" for t in node.targets
        ):
            nodes_to_edit.append(node)

    for node in sorted(nodes_to_edit, key=lambda n: n.lineno, reverse=True):
        s_idx = node.lineno - 1
        e_idx = node.end_lineno or node.lineno
        if isinstance(node, ast.ImportFrom) and len(node.names) > 1:
            remaining = [a for a in node.names if a.name != "AIRFLOW_V_3_0_PLUS"]
            indent = re.match(r"^\s*", lines[s_idx]).group(0)
            formatted = ", ".join(f"{a.name} as {a.asname}" if a.asname else a.name for a in remaining)
            has_nl = lines[e_idx - 1].endswith("\n")
            lines[s_idx:e_idx] = [f"{indent}from {node.module} import {formatted}" + ("\n" if has_nl else "")]
        else:
            # Also remove one immediately following blank line to avoid leftover gaps
            if e_idx < len(lines) and lines[e_idx].strip() == "":
                e_idx += 1
            lines[s_idx:e_idx] = []
        changes += 1

    cleaned = "".join(lines)
    if changes:
        cleaned = re.sub(r"\n{4,}", "\n\n\n", cleaned)
        cleaned = cleaned.lstrip("\n")
    return cleaned, changes


def clean_dual_compat_content(content: str) -> Tuple[str, int]:
    """
    Removes Airflow 2/3 dual-compatibility constructs from Python source code,
    returning (cleaned_content, total_changes).
    """
    total_changes = 0
    current = content

    for step_fn in (
        _simplify_schedule_unpack,
        _simplify_bool_and_flag,
        _simplify_if_expressions,
        _simplify_if_blocks,
        _remove_unused_legacy_aliases,
        _remove_unused_v3_flag_definitions,
    ):
        current, count = step_fn(current)
        total_changes += count

    return current, total_changes


def clean_dual_compat_project(
    root_path: str,
    dry_run: bool = False,
    create_backup: bool = True,
    exclude_paths: Optional[Set[Path]] = None,
) -> CleanCompatResult:
    """
    Scans Python files under root_path (respecting exclude_paths) and strips
    Airflow 2/3 dual-compatibility code to leave pure Airflow 3 code.
    """
    resolved_root = Path(root_path).resolve()
    scanner = ProjectScanner(str(resolved_root), exclude_paths=exclude_paths)
    scanned = scanner.scan()
    result = CleanCompatResult()

    pending_writes: List[Tuple[Path, str, int]] = []

    for item in scanned:
        if item["type"] not in (FileType.PYTHON_DAG, FileType.PYTHON_MODULE):
            continue
        file_path = Path(item["path"])
        result.files_scanned += 1

        try:
            original = file_path.read_text(encoding="utf-8")
        except Exception:
            continue

        if "AIRFLOW_V_3_0_PLUS" not in original and "EmptyOperator as DummyOperator" not in original and "Asset as Dataset" not in original:
            continue

        cleaned, changes = clean_dual_compat_content(original)
        if changes > 0 and cleaned != original:
            pending_writes.append((file_path, cleaned, changes))
            result.files_modified.append(file_path)
            result.total_changes += changes

    if dry_run or not pending_writes:
        return result

    if create_backup:
        backup_mgr = BackupManager(str(resolved_root))
        result.backup_path = backup_mgr.create_backup(
            [str(p) for p, _, _ in pending_writes],
            backup_type="apply",
        )

    for file_path, cleaned, _ in pending_writes:
        file_path.write_text(cleaned, encoding="utf-8")

    return result
