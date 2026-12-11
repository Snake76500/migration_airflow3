"""
Utility to duplicate Airflow DAG 'v1' directories into 'v2' directories
and rename files inside 'v2' by replacing 'v1' with 'v2'.
"""

import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional, Tuple

from .backup import BackupManager
from .scanner import IGNORE_DIRS


@dataclass
class V2CreationResult:
    dags_dirs_scanned: List[Path] = field(default_factory=list)
    created_dirs: List[Tuple[Path, Path]] = field(default_factory=list)
    skipped_dirs: List[Tuple[Path, Path]] = field(default_factory=list)
    renamed_files: List[Tuple[Path, Path]] = field(default_factory=list)
    backup_path: Optional[Path] = None


def _find_dags_dirs(root_path: Path) -> List[Path]:
    """Locate 'dags' directories starting from root_path."""
    if not root_path.exists() or not root_path.is_dir():
        return []

    if root_path.name == "dags":
        return [root_path]

    direct_dags = root_path / "dags"
    if direct_dags.is_dir():
        return [direct_dags]

    found: List[Path] = []
    for current_root, dirs, _ in os.walk(root_path):
        dirs[:] = [d for d in sorted(dirs) if d not in IGNORE_DIRS and not d.startswith(".")]
        if "dags" in dirs:
            found.append(Path(current_root) / "dags")
            dirs.remove("dags")
    return found


def find_v1_dirs(root_path: str) -> List[Path]:
    """Locate all 'v1' directories inside 'dags' directories under root_path."""
    resolved_root = Path(root_path).resolve()
    dags_dirs = _find_dags_dirs(resolved_root)
    v1_dirs: List[Path] = []

    for dags_dir in dags_dirs:
        for current_root, dirs, _ in os.walk(dags_dir):
            dirs[:] = [d for d in sorted(dirs) if d not in IGNORE_DIRS and not d.startswith(".")]
            if "v1" in dirs:
                v1_dirs.append(Path(current_root) / "v1")
                dirs.remove("v1")
            if "v2" in dirs:
                dirs.remove("v2")

    return v1_dirs


def find_v2_dirs(root_path: str) -> List[Path]:
    """Locate all 'v2' directories inside 'dags' directories under root_path."""
    resolved_root = Path(root_path).resolve()
    dags_dirs = _find_dags_dirs(resolved_root)
    v2_dirs: List[Path] = []

    for dags_dir in dags_dirs:
        for current_root, dirs, _ in os.walk(dags_dir):
            dirs[:] = [d for d in sorted(dirs) if d not in IGNORE_DIRS and not d.startswith(".")]
            if "v2" in dirs:
                v2_dirs.append(Path(current_root) / "v2")
                dirs.remove("v2")
            if "v1" in dirs:
                dirs.remove("v1")

    return v2_dirs


def create_v2_from_v1(
    root_path: str,
    dry_run: bool = False,
    force: bool = False,
    create_backup: bool = True,
) -> V2CreationResult:
    """
    Scans the 'dags' directory under root_path.
    For every 'v1' directory found, duplicates its full directory tree into a
    sibling 'v2' directory and renames every file inside 'v2' by replacing 'v1' with 'v2'.
    When create_backup is True (and not dry_run), records a rollback snapshot in
    BackupManager so 'rollback' removes the created v2 directories (and restores
    previous v2 contents if overwritten with force=True).
    """
    resolved_root = Path(root_path).resolve()
    result = V2CreationResult()
    dags_dirs = _find_dags_dirs(resolved_root)
    result.dags_dirs_scanned = dags_dirs

    to_create: List[Tuple[Path, Path]] = []

    for dags_dir in dags_dirs:
        for current_root, dirs, _ in os.walk(dags_dir):
            dirs[:] = [d for d in sorted(dirs) if d not in IGNORE_DIRS and not d.startswith(".")]

            if "v1" in dirs:
                v1_dir = Path(current_root) / "v1"
                v2_dir = Path(current_root) / "v2"
                # Do not descend into v1 (and v2) once handled
                dirs.remove("v1")
                if "v2" in dirs:
                    dirs.remove("v2")

                if v2_dir.exists() and not force:
                    result.skipped_dirs.append((v1_dir, v2_dir))
                    continue

                to_create.append((v1_dir, v2_dir))

    if dry_run:
        for v1_dir, v2_dir in to_create:
            result.created_dirs.append((v1_dir, v2_dir))
            for sub_root, sub_dirs, files in os.walk(v1_dir):
                sub_dirs[:] = [
                    d for d in sorted(sub_dirs) if d not in IGNORE_DIRS and not d.startswith(".")
                ]
                rel_sub = Path(sub_root).relative_to(v1_dir)
                for filename in sorted(files):
                    if "v1" in filename:
                        old_in_v2 = v2_dir / rel_sub / filename
                        new_in_v2 = v2_dir / rel_sub / filename.replace("v1", "v2")
                        result.renamed_files.append((old_in_v2, new_in_v2))
        return result

    if create_backup and to_create:
        overwritten_files: List[str] = []
        for _, v2_dir in to_create:
            if v2_dir.exists():
                for sub_root, sub_dirs, files in os.walk(v2_dir):
                    sub_dirs[:] = [
                        d for d in sorted(sub_dirs) if d not in IGNORE_DIRS and not d.startswith(".")
                    ]
                    for filename in sorted(files):
                        overwritten_files.append(str(Path(sub_root) / filename))
        backup_mgr = BackupManager(str(resolved_root))
        result.backup_path = backup_mgr.create_backup(
            overwritten_files,
            created_dirs=[str(v2_dir) for _, v2_dir in to_create],
            backup_type="v2",
        )

    for v1_dir, v2_dir in to_create:
        if v2_dir.exists() and force:
            shutil.rmtree(v2_dir)

        shutil.copytree(
            v1_dir,
            v2_dir,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".DS_Store"),
        )
        result.created_dirs.append((v1_dir, v2_dir))

        # Rename all files inside v2 whose name contains 'v1'
        for sub_root, sub_dirs, files in os.walk(v2_dir):
            sub_dirs[:] = [
                d for d in sorted(sub_dirs) if d not in IGNORE_DIRS and not d.startswith(".")
            ]
            for filename in sorted(files):
                if "v1" in filename:
                    old_path = Path(sub_root) / filename
                    new_name = filename.replace("v1", "v2")
                    new_path = Path(sub_root) / new_name
                    old_path.rename(new_path)
                    result.renamed_files.append((old_path, new_path))

    return result
