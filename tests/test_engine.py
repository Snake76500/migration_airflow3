"""
Integration tests for MigrationEngine, BackupManager, and CLI flows.
"""

import unittest
import tempfile
import shutil
from pathlib import Path
from unittest.mock import patch
from airflow3_migrator.engine import MigrationEngine
from airflow3_migrator.backup import BackupManager


class TestMigrationEngine(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.fake_home = Path(self.temp_dir) / "home"
        self.fake_home.mkdir(parents=True, exist_ok=True)
        self.home_patcher = patch.object(Path, "home", return_value=self.fake_home)
        self.home_patcher.start()

        self.fixtures_dir = Path(__file__).parent / "fixtures"

        # Copy fixtures to temp directory for testing modifications
        shutil.copytree(self.fixtures_dir, Path(self.temp_dir) / "project")
        self.project_path = str(Path(self.temp_dir) / "project")

    def tearDown(self):
        self.home_patcher.stop()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_analyze_fixtures_detects_issues(self):
        engine = MigrationEngine(self.project_path)
        summary = engine.analyze()

        self.assertGreater(summary.total_files_scanned, 0)
        self.assertGreater(summary.files_with_issues, 0)
        self.assertGreater(summary.total_issues, 0)
        self.assertGreater(summary.auto_fixable_issues, 0)
        self.assertGreater(summary.critical_issues, 0)

        # Check that diff is computed for modified files
        plans_with_diff = [p for p in summary.plans if p.diff]
        self.assertGreater(len(plans_with_diff), 0)

    def test_apply_and_rollback_workflow(self):
        engine = MigrationEngine(self.project_path)

        # 1. Apply changes
        summary = engine.apply(create_backup=True)
        self.assertIsNotNone(summary.backup_path)
        self.assertGreater(summary.files_modified, 0)

        # Verify DAG file was modified
        dag_file = Path(self.project_path) / "sample_dag_airflow2.py"
        with open(dag_file, "r", encoding="utf-8") as f:
            dag_content = f.read()

        self.assertIn("airflow.providers.standard.operators.bash", dag_content)
        self.assertIn("airflow.providers.standard.operators.empty", dag_content)
        self.assertIn('"schedule": "0 2 * * *"', dag_content)
        self.assertIn("AIRFLOW_V_3_0_PLUS", dag_content)
        self.assertIn("EmptyOperator", dag_content)
        self.assertIn("logical_date", dag_content)

        # 2. Rollback: verify backup is stored under ~/.airflow_migration_backups and NOT inside the project
        backup_path = Path(summary.backup_path)
        backup_root = self.fake_home / ".airflow_migration_backups"
        self.assertTrue(backup_path.exists())
        self.assertTrue(str(backup_path).startswith(str(backup_root)))
        self.assertFalse((Path(self.project_path) / ".airflow_migration_backups").exists())
        (backup_root / ".DS_Store").write_text("", encoding="utf-8")

        restored_count = engine.rollback()
        self.assertEqual(restored_count, summary.files_modified)

        # Verify backup snapshot and parent ~/.airflow_migration_backups directory were removed
        self.assertFalse(backup_path.exists())
        self.assertFalse(backup_root.exists())
        self.assertIsNone(engine.rollback())

        # Verify an orphaned/empty project backup directory is also cleaned up on rollback
        engine.backup_mgr.backup_dir.mkdir(parents=True, exist_ok=True)
        self.assertIsNone(engine.rollback())
        self.assertFalse(engine.backup_mgr.backup_dir.exists())
        self.assertFalse(backup_root.exists())

        # Verify DAG file was restored to original
        with open(dag_file, "r", encoding="utf-8") as f:
            restored_content = f.read()

        self.assertIn('schedule_interval="0 2 * * *"', restored_content)
        self.assertIn("DummyOperator", restored_content)

    def test_backups_are_isolated_per_project_in_home(self):
        project_b = Path(self.temp_dir) / "project_b"
        shutil.copytree(self.fixtures_dir, project_b)

        engine_a = MigrationEngine(self.project_path)
        engine_b = MigrationEngine(str(project_b))

        summary_a = engine_a.apply(create_backup=True)
        summary_b = engine_b.apply(create_backup=True)

        backup_a = Path(summary_a.backup_path)
        backup_b = Path(summary_b.backup_path)
        self.assertNotEqual(backup_a.parent, backup_b.parent)

        # Rolling back project A removes A's backup but keeps B's backup intact
        engine_a.rollback()
        self.assertFalse(backup_a.exists())
        self.assertTrue(backup_b.exists())

        # Rolling back project B removes B's backup and cleans up ~/.airflow_migration_backups
        engine_b.rollback()
        self.assertFalse(backup_b.exists())
        self.assertFalse((self.fake_home / ".airflow_migration_backups").exists())

    def test_cli_dual_compat_flag_controls_compat_blocks(self):
        from airflow3_migrator.cli import create_parser, handle_apply

        parser = create_parser()
        for cmd in ("scan", "report", "apply", "check"):
            self.assertFalse(parser.parse_args([cmd, self.project_path]).dual_compat)
            self.assertTrue(parser.parse_args([cmd, self.project_path, "--dual-compat"]).dual_compat)
            self.assertFalse(parser.parse_args([cmd, self.project_path, "--no-dual-compat"]).dual_compat)
            self.assertFalse(parser.parse_args([cmd, self.project_path, "--pure-v3"]).dual_compat)

        # Without --dual-compat: pure Airflow 3 migration (no AIRFLOW_V_3_0_PLUS compat blocks)
        project_pure = Path(self.temp_dir) / "project_pure"
        shutil.copytree(self.fixtures_dir, project_pure)
        args_pure = parser.parse_args(["apply", str(project_pure), "--no-backup"])
        handle_apply(args_pure)
        pure_dag = (project_pure / "sample_dag_airflow2.py").read_text(encoding="utf-8")
        self.assertNotIn("AIRFLOW_V_3_0_PLUS", pure_dag)
        self.assertNotIn("if AIRFLOW_V_3_0_PLUS:", pure_dag)
        self.assertIn("from airflow.providers.standard.operators.bash import BashOperator", pure_dag)

        # With --dual-compat: generates AIRFLOW_V_3_0_PLUS compat blocks
        project_dual = Path(self.temp_dir) / "project_dual"
        shutil.copytree(self.fixtures_dir, project_dual)
        args_dual = parser.parse_args(["apply", str(project_dual), "--no-backup", "--dual-compat"])
        handle_apply(args_dual)
        dual_dag = (project_dual / "sample_dag_airflow2.py").read_text(encoding="utf-8")
        self.assertIn("AIRFLOW_V_3_0_PLUS", dual_dag)
        self.assertIn("if AIRFLOW_V_3_0_PLUS:", dual_dag)


if __name__ == "__main__":
    unittest.main()
