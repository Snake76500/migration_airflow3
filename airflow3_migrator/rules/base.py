"""
Base data models and abstract class for Airflow migration rules.
"""

from abc import ABC, abstractmethod
import ast
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional


class IssueSeverity(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


class IssueCategory(str, Enum):
    IMPORT = "import"
    OPERATOR = "operator"
    PARAMETER = "parameter"
    CONTEXT = "context"
    DATASET = "dataset"
    DATABASE = "database"
    CONFIG = "config"
    DEPENDENCY = "dependency"


@dataclass
class MigrationIssue:
    rule_id: str
    category: IssueCategory
    severity: IssueSeverity
    title: str
    description: str
    line_number: int
    column: int = 0
    end_line_number: Optional[int] = None
    end_column: Optional[int] = None
    file_path: str = ""
    auto_fixable: bool = True
    original_code: str = ""
    suggested_code: str = ""
    documentation_url: str = ""

    def to_dict(self) -> dict:
        return {
            "rule_id": self.rule_id,
            "category": self.category.value,
            "severity": self.severity.value,
            "title": self.title,
            "description": self.description,
            "line_number": self.line_number,
            "column": self.column,
            "end_line_number": self.end_line_number,
            "end_column": self.end_column,
            "file_path": self.file_path,
            "auto_fixable": self.auto_fixable,
            "original_code": self.original_code,
            "suggested_code": self.suggested_code,
            "documentation_url": self.documentation_url,
        }


@dataclass
class RuleResult:
    issues: List[MigrationIssue] = field(default_factory=list)
    new_content: Optional[str] = None
    applied_fixes: int = 0


class BaseRule(ABC):
    """Abstract base class for all Airflow migration rules."""

    rule_id: str = "BASE"
    category: IssueCategory = IssueCategory.IMPORT
    title: str = "Base Migration Rule"
    description: str = "Base rule description"
    documentation_url: str = "https://airflow.apache.org/docs/apache-airflow/stable/upgrading-to-airflow-3.html"

    def __init__(self, dual_compat: bool = True):
        self.dual_compat = dual_compat

    @abstractmethod
    def analyze(self, content: str, file_path: str) -> List[MigrationIssue]:
        """
        Analyzes file content and returns detected issues.
        Does not mutate the file.
        """
        pass

    @abstractmethod
    def fix(self, content: str, file_path: str) -> tuple[str, List[MigrationIssue]]:
        """
        Analyzes and applies fixes to file content.
        Returns (new_content, applied_issues).
        """
        pass

    @staticmethod
    def _is_top_level_import_block(node: ast.stmt) -> bool:
        """
        Returns True if a top-level AST statement is an import or a compat
        try/except / if block that only contains imports or AIRFLOW_V_3_0_PLUS setup.
        """
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            return True

        def _is_import_only_stmt(stmt: ast.stmt) -> bool:
            if isinstance(stmt, (ast.Import, ast.ImportFrom, ast.Pass)):
                return True
            if isinstance(stmt, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == "AIRFLOW_V_3_0_PLUS" for t in stmt.targets
            ):
                return True
            if isinstance(stmt, ast.If):
                return all(_is_import_only_stmt(s) for s in stmt.body + stmt.orelse)
            if isinstance(stmt, ast.Try):
                handler_stmts = [s for h in stmt.handlers for s in h.body]
                return all(_is_import_only_stmt(s) for s in stmt.body + handler_stmts + stmt.orelse + stmt.finalbody)
            return False

        if isinstance(node, (ast.If, ast.Try)):
            return _is_import_only_stmt(node)
        return False

    def insert_top_level_imports(self, content: str, import_lines: List[str]) -> str:
        """
        Inserts top-level import lines at the end of the file's leading import block
        (never inside functions/classes or after executable code in the middle of the file).
        """
        if not import_lines:
            return content

        try:
            tree = ast.parse(content)
        except SyntaxError:
            return content

        lines = content.splitlines(keepends=True)
        normalized_imports = [line if line.endswith("\n") else line + "\n" for line in import_lines]

        docstring_end = 0
        last_top_import_line = 0

        for idx, stmt in enumerate(tree.body):
            # Leading module docstring
            if (
                idx == 0
                and isinstance(stmt, ast.Expr)
                and isinstance(stmt.value, ast.Constant)
                and isinstance(stmt.value.value, str)
            ):
                docstring_end = stmt.end_lineno or stmt.lineno
                continue

            if self._is_top_level_import_block(stmt):
                end_line = stmt.end_lineno or stmt.lineno
                if end_line > last_top_import_line:
                    last_top_import_line = end_line
            else:
                # Stop at the first non-import top-level statement so imports
                # are never inserted in the middle of the file.
                break

        if last_top_import_line > 0:
            if last_top_import_line <= len(lines) and not lines[last_top_import_line - 1].endswith("\n"):
                lines[last_top_import_line - 1] += "\n"
            lines[last_top_import_line:last_top_import_line] = normalized_imports
        elif docstring_end > 0:
            if docstring_end <= len(lines) and not lines[docstring_end - 1].endswith("\n"):
                lines[docstring_end - 1] += "\n"
            lines[docstring_end:docstring_end] = ["\n"] + normalized_imports
        else:
            insert_idx = 0
            while insert_idx < len(lines) and (
                lines[insert_idx].startswith("#!")
                or "coding:" in lines[insert_idx]
                or "coding=" in lines[insert_idx]
            ):
                insert_idx += 1
            lines[insert_idx:insert_idx] = normalized_imports

        return "".join(lines)

    def ensure_airflow_v3_compat_import(self, content: str) -> str:
        """
        Ensures that AIRFLOW_V_3_0_PLUS compatibility flag is imported or defined
        at the top of the file if not already present.
        """
        try:
            tree = ast.parse(content)
        except SyntaxError:
            return content

        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and any(a.name == "AIRFLOW_V_3_0_PLUS" for a in node.names):
                return content
            if isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == "AIRFLOW_V_3_0_PLUS" for t in node.targets
            ):
                return content

        compat_header = (
            "try:\n"
            "    from bp2i_airflow_library.version_compat import AIRFLOW_V_3_0_PLUS\n"
            "except ImportError:\n"
            "    from airflow.version import version\n"
            '    AIRFLOW_V_3_0_PLUS = version.startswith("3")\n'
        )

        lines = content.splitlines(keepends=True)
        insert_after = 0
        for idx, stmt in enumerate(tree.body):
            if (
                idx == 0
                and isinstance(stmt, ast.Expr)
                and isinstance(stmt.value, ast.Constant)
                and isinstance(stmt.value.value, str)
            ):
                insert_after = stmt.end_lineno or stmt.lineno
                continue
            if isinstance(stmt, ast.ImportFrom) and stmt.module == "__future__":
                insert_after = stmt.end_lineno or stmt.lineno
                continue
            break

        if insert_after > 0:
            lines.insert(insert_after, "\n" + compat_header + "\n")
        else:
            insert_idx = 0
            while insert_idx < len(lines) and (
                lines[insert_idx].startswith("#!")
                or "coding:" in lines[insert_idx]
                or "coding=" in lines[insert_idx]
            ):
                insert_idx += 1
            lines.insert(insert_idx, compat_header + "\n")

        return "".join(lines)
