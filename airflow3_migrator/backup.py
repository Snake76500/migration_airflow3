"""
Backup and Rollback Manager for Airflow migration.
"""

import hashlib
import json
import shutil
import time
from datetime import datetime
from pathlib import Path
from typing import List, Dict, Optional


class BackupManager:
    """Manages snapshots of files prior to migration for safe rollbacks."""

    def __init__(self, workspace_root: str, backup_root: Optional[str] = None):
        self.workspace_root = Path(workspace_root).resolve()
        self.backup_root = (
            Path(backup_root).resolve()
            if backup_root is not None
            else (Path.home() / ".airflow_migration_backups")
        )
        project_hash = hashlib.sha256(str(self.workspace_root).encode("utf-8")).hexdigest()[:12]
        project_name = self.workspace_root.name or "root"
        self.backup_dir = self.backup_root / f"{project_name}_{project_hash}"

    def create_backup(
        self,
        files_to_backup: List[str],
        created_dirs: Optional[List[str]] = None,
        backup_type: str = "apply",
    ) -> Path:
        """
        Creates a timestamped snapshot of specified files (and optionally tracks
        newly created directories such as 'v2' copies) under ~/.airflow_migration_backups.
        Returns the path to the created backup directory.
        """
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        snapshot_dir = self.backup_dir / f"backup_{timestamp}"
        snapshot_dir.mkdir(parents=True, exist_ok=True)

        manifest: Dict[str, any] = {
            "timestamp": timestamp,
            "created_at": time.asctime(),
            "workspace_root": str(self.workspace_root),
            "backup_type": backup_type,
            "files": [],
            "created_dirs": [str(Path(d).resolve()) for d in (created_dirs or [])],
        }

        for file_str in files_to_backup:
            file_path = Path(file_str).resolve()
            if not file_path.exists():
                continue

            try:
                rel_path = file_path.relative_to(self.workspace_root)
            except ValueError:
                rel_path = Path(file_path.name)

            dest_path = snapshot_dir / rel_path
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(file_path, dest_path)

            manifest["files"].append({
                "original_path": str(file_path),
                "relative_path": str(rel_path),
            })

        with open(snapshot_dir / "manifest.json", "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2, ensure_ascii=False)

        return snapshot_dir

    def list_backups(self) -> List[Dict[str, any]]:
        """Returns list of available backups with details."""
        if not self.backup_dir.exists():
            return []

        backups = []
        for item in sorted(self.backup_dir.iterdir(), reverse=True):
            if item.is_dir() and item.name.startswith("backup_"):
                manifest_path = item / "manifest.json"
                if manifest_path.exists():
                    try:
                        with open(manifest_path, "r", encoding="utf-8") as f:
                            data = json.load(f)
                            data["backup_dir"] = str(item)
                            backups.append(data)
                    except Exception:
                        pass
        return backups

    def _cleanup_backup_dirs(self) -> None:
        """Removes this project's backup directory and the root backup dir if empty."""
        if self.backup_dir.exists():
            shutil.rmtree(self.backup_dir)
        if self.backup_root.exists():
            remaining = [p for p in self.backup_root.iterdir() if p.name != ".DS_Store"]
            if not remaining:
                shutil.rmtree(self.backup_root)

    def _cleanup_empty_dirs(self) -> None:
        """Removes this project's backup directory if empty, and the root backup dir if empty."""
        if self.backup_dir.exists():
            remaining_proj = [p for p in self.backup_dir.iterdir() if p.name != ".DS_Store"]
            if not remaining_proj:
                shutil.rmtree(self.backup_dir)
        if self.backup_root.exists():
            remaining_root = [p for p in self.backup_root.iterdir() if p.name != ".DS_Store"]
            if not remaining_root:
                shutil.rmtree(self.backup_root)

    @staticmethod
    def _is_v2_snapshot(snapshot: Dict[str, any]) -> bool:
        return snapshot.get("backup_type") == "v2" or bool(snapshot.get("created_dirs"))

    def restore_latest(self, only_v2: bool = False) -> Optional[int]:
        """
        Restores pending backup snapshots in reverse chronological order (newest to oldest).
        When only_v2 is True, restores and removes only v2 creation snapshots while keeping
        classic 'apply' snapshots intact.
        Returns total number of restored files and removed created directories.
        """
        backups = self.list_backups()
        if not backups:
            self._cleanup_backup_dirs()
            return None

        target_snapshots = [s for s in backups if self._is_v2_snapshot(s)] if only_v2 else backups
        if not target_snapshots:
            return None

        restored_count = 0
        for snapshot in target_snapshots:
            backup_path = Path(snapshot["backup_dir"])

            # Remove directories created during this operation (e.g. v2 copies)
            for dir_str in snapshot.get("created_dirs", []):
                created_dir = Path(dir_str)
                if created_dir.exists():
                    shutil.rmtree(created_dir)
                    restored_count += 1

            for file_info in snapshot.get("files", []):
                orig = Path(file_info["original_path"])
                src = backup_path / file_info["relative_path"]
                if src.exists():
                    orig.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src, orig)
                    restored_count += 1

            if backup_path.exists():
                shutil.rmtree(backup_path)

        if only_v2:
            self._cleanup_empty_dirs()
        else:
            self._cleanup_backup_dirs()

        return restored_count
