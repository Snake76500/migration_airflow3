"""
Tests for V2 directory duplication and file renaming (v1 -> v2).
"""

import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from airflow3_migrator.cli import create_parser, handle_apply, handle_create_v2, handle_rollback
from airflow3_migrator.v2_creator import create_v2_from_v1


class TestV2Creator(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.fake_home = Path(self.temp_dir) / "home"
        self.fake_home.mkdir(parents=True, exist_ok=True)
        self.home_patcher = patch.object(Path, "home", return_value=self.fake_home)
        self.home_patcher.start()

        self.project_root = Path(self.temp_dir) / "project"
        self.v1_dir = self.project_root / "dags" / "product_a" / "v1"
        (self.v1_dir / "sql").mkdir(parents=True, exist_ok=True)
        (self.v1_dir / "my_dag.v1.py").write_text(
            "from airflow.operators.dummy_operator import DummyOperator\n"
            "start = DummyOperator(task_id='start')\n",
            encoding="utf-8",
        )
        (self.v1_dir / "sql" / "extract_v1.sql").write_text("SELECT 1;\n", encoding="utf-8")
        (self.v1_dir / "sql" / "common.sql").write_text("SELECT 2;\n", encoding="utf-8")

        # Also a second v1 directory deeper under dags
        self.v1_dir_b = self.project_root / "dags" / "domain" / "product_b" / "v1"
        self.v1_dir_b.mkdir(parents=True, exist_ok=True)
        (self.v1_dir_b / "dag_v1_load.py").write_text("x = 1\n", encoding="utf-8")

    def tearDown(self):
        self.home_patcher.stop()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_create_v2_duplicates_tree_and_renames_files(self):
        result = create_v2_from_v1(str(self.project_root))

        self.assertEqual(len(result.created_dirs), 2)
        self.assertEqual(len(result.skipped_dirs), 0)
        self.assertEqual(len(result.renamed_files), 3)

        v2_dir = self.project_root / "dags" / "product_a" / "v2"
        self.assertTrue((v2_dir / "my_dag.v2.py").exists())
        self.assertFalse((v2_dir / "my_dag.v1.py").exists())
        self.assertTrue((v2_dir / "sql" / "extract_v2.sql").exists())
        self.assertFalse((v2_dir / "sql" / "extract_v1.sql").exists())
        self.assertTrue((v2_dir / "sql" / "common.sql").exists())

        v2_dir_b = self.project_root / "dags" / "domain" / "product_b" / "v2"
        self.assertTrue((v2_dir_b / "dag_v2_load.py").exists())
        self.assertFalse((v2_dir_b / "dag_v1_load.py").exists())

        # Original v1 files remain untouched
        self.assertTrue((self.v1_dir / "my_dag.v1.py").exists())
        self.assertTrue((self.v1_dir / "sql" / "extract_v1.sql").exists())

    def test_create_v2_skips_existing_unless_force(self):
        create_v2_from_v1(str(self.project_root))
        v2_dir = self.project_root / "dags" / "product_a" / "v2"
        marker = v2_dir / "marker.txt"
        marker.write_text("keep", encoding="utf-8")

        # Without force: skipped
        res_skip = create_v2_from_v1(str(self.project_root), force=False)
        self.assertEqual(len(res_skip.created_dirs), 0)
        self.assertEqual(len(res_skip.skipped_dirs), 2)
        self.assertTrue(marker.exists())

        # With force: recreated cleanly
        res_force = create_v2_from_v1(str(self.project_root), force=True)
        self.assertEqual(len(res_force.created_dirs), 2)
        self.assertFalse(marker.exists())
        self.assertTrue((v2_dir / "my_dag.v2.py").exists())

    def test_create_v2_dry_run_makes_no_changes(self):
        result = create_v2_from_v1(str(self.project_root), dry_run=True)

        self.assertEqual(len(result.created_dirs), 2)
        self.assertEqual(len(result.renamed_files), 3)
        self.assertFalse((self.project_root / "dags" / "product_a" / "v2").exists())
        self.assertFalse((self.project_root / "dags" / "domain" / "product_b" / "v2").exists())

    def test_cli_create_v2_and_apply_with_create_v2(self):
        parser = create_parser()

        # Test standalone create-v2 --dry-run
        args_dry = parser.parse_args(["create-v2", str(self.project_root / "dags"), "--dry-run"])
        self.assertEqual(handle_create_v2(args_dry), 0)
        self.assertFalse((self.project_root / "dags" / "product_a" / "v2").exists())

        # Test apply --create-v2: creates v2, renames files, and migrates only v2 (v1 untouched)
        args_apply = parser.parse_args(["apply", str(self.project_root), "--create-v2", "--no-backup"])
        self.assertEqual(handle_apply(args_apply), 0)

        v1_content = (self.v1_dir / "my_dag.v1.py").read_text(encoding="utf-8")
        self.assertIn("DummyOperator", v1_content)

        v2_file = self.project_root / "dags" / "product_a" / "v2" / "my_dag.v2.py"
        self.assertTrue(v2_file.exists())
        v2_content = v2_file.read_text(encoding="utf-8")
        self.assertIn("EmptyOperator", v2_content)
        self.assertNotIn("DummyOperator", v2_content)

    def test_rollback_after_create_v2_removes_created_dirs_and_backup(self):
        parser = create_parser()
        args_create = parser.parse_args(["create-v2", str(self.project_root)])
        self.assertEqual(handle_create_v2(args_create), 0)

        v2_a = self.project_root / "dags" / "product_a" / "v2"
        v2_b = self.project_root / "dags" / "domain" / "product_b" / "v2"
        self.assertTrue(v2_a.exists())
        self.assertTrue(v2_b.exists())
        self.assertTrue((self.fake_home / ".airflow_migration_backups").exists())

        args_rollback = parser.parse_args(["rollback", str(self.project_root)])
        self.assertEqual(handle_rollback(args_rollback), 0)

        self.assertFalse(v2_a.exists())
        self.assertFalse(v2_b.exists())
        self.assertTrue(self.v1_dir.exists())
        self.assertFalse((self.fake_home / ".airflow_migration_backups").exists())

    def test_rollback_after_create_v2_force_restores_previous_v2(self):
        parser = create_parser()
        v2_a = self.project_root / "dags" / "product_a" / "v2"
        v2_a.mkdir(parents=True, exist_ok=True)
        old_file = v2_a / "legacy_v2.py"
        old_file.write_text("# previous v2 content\n", encoding="utf-8")

        args_force = parser.parse_args(["create-v2", str(self.project_root), "--force"])
        self.assertEqual(handle_create_v2(args_force), 0)
        self.assertFalse(old_file.exists())
        self.assertTrue((v2_a / "my_dag.v2.py").exists())

        args_rollback = parser.parse_args(["rollback", str(self.project_root)])
        self.assertEqual(handle_rollback(args_rollback), 0)
        self.assertTrue(old_file.exists())
        self.assertEqual(old_file.read_text(encoding="utf-8"), "# previous v2 content\n")
        self.assertFalse((v2_a / "my_dag.v2.py").exists())
        self.assertFalse((self.project_root / "dags" / "domain" / "product_b" / "v2").exists())

    def test_rollback_after_apply_with_create_v2(self):
        parser = create_parser()
        args_apply = parser.parse_args(["apply", str(self.project_root), "--create-v2"])
        self.assertEqual(handle_apply(args_apply), 0)

        v2_a = self.project_root / "dags" / "product_a" / "v2"
        self.assertTrue((v2_a / "my_dag.v2.py").exists())

        args_rollback = parser.parse_args(["rollback", str(self.project_root)])
        self.assertEqual(handle_rollback(args_rollback), 0)

        self.assertFalse(v2_a.exists())
        self.assertFalse((self.project_root / "dags" / "domain" / "product_b" / "v2").exists())
        self.assertTrue((self.v1_dir / "my_dag.v1.py").exists())
        self.assertFalse((self.fake_home / ".airflow_migration_backups").exists())

    def test_rollback_after_apply_then_create_v2_restores_both(self):
        parser = create_parser()

        # 1. Classic apply modifies v1 files
        args_apply = parser.parse_args(["apply", str(self.project_root)])
        self.assertEqual(handle_apply(args_apply), 0)
        v1_after_apply = (self.v1_dir / "my_dag.v1.py").read_text(encoding="utf-8")
        self.assertIn("EmptyOperator", v1_after_apply)
        self.assertNotIn("DummyOperator", v1_after_apply)

        # 2. Followed by create-v2
        args_create_v2 = parser.parse_args(["create-v2", str(self.project_root)])
        self.assertEqual(handle_create_v2(args_create_v2), 0)
        v2_a = self.project_root / "dags" / "product_a" / "v2"
        self.assertTrue((v2_a / "my_dag.v2.py").exists())

        # 3. Single rollback must remove v2 AND restore original v1 files from apply
        args_rollback = parser.parse_args(["rollback", str(self.project_root)])
        self.assertEqual(handle_rollback(args_rollback), 0)

        self.assertFalse(v2_a.exists())
        self.assertFalse((self.project_root / "dags" / "domain" / "product_b" / "v2").exists())
        v1_restored = (self.v1_dir / "my_dag.v1.py").read_text(encoding="utf-8")
        self.assertIn("DummyOperator", v1_restored)
        self.assertNotIn("EmptyOperator", v1_restored)
        self.assertFalse((self.fake_home / ".airflow_migration_backups").exists())

    def test_rollback_v2_only_keeps_apply_changes_and_apply_backup(self):
        parser = create_parser()

        # 1. Classic apply modifies v1 files
        args_apply = parser.parse_args(["apply", str(self.project_root)])
        self.assertEqual(handle_apply(args_apply), 0)

        # Rollback --v2-only before any create-v2 does nothing and keeps apply backup
        args_v2_only = parser.parse_args(["rollback", str(self.project_root), "--v2-only"])
        self.assertEqual(handle_rollback(args_v2_only), 1)
        self.assertTrue((self.fake_home / ".airflow_migration_backups").exists())

        # 2. Followed by create-v2
        args_create_v2 = parser.parse_args(["create-v2", str(self.project_root)])
        self.assertEqual(handle_create_v2(args_create_v2), 0)
        v2_a = self.project_root / "dags" / "product_a" / "v2"
        self.assertTrue((v2_a / "my_dag.v2.py").exists())

        # 3. Rollback --v2-only removes ONLY v2 dirs, keeps apply changes & apply backup
        self.assertEqual(handle_rollback(args_v2_only), 0)
        self.assertFalse(v2_a.exists())
        self.assertFalse((self.project_root / "dags" / "domain" / "product_b" / "v2").exists())
        v1_still_migrated = (self.v1_dir / "my_dag.v1.py").read_text(encoding="utf-8")
        self.assertIn("EmptyOperator", v1_still_migrated)
        self.assertNotIn("DummyOperator", v1_still_migrated)
        self.assertTrue((self.fake_home / ".airflow_migration_backups").exists())

        # 4. A subsequent full rollback still restores the apply backup and cleans up
        args_rollback = parser.parse_args(["rollback", str(self.project_root)])
        self.assertEqual(handle_rollback(args_rollback), 0)
        v1_restored = (self.v1_dir / "my_dag.v1.py").read_text(encoding="utf-8")
        self.assertIn("DummyOperator", v1_restored)
        self.assertFalse((self.fake_home / ".airflow_migration_backups").exists())

    def test_apply_v2_only_modifies_only_v2_and_supports_rollback(self):
        parser = create_parser()

        # First create v2 directories without migrating
        create_v2_from_v1(str(self.project_root), create_backup=False)
        v2_file = self.project_root / "dags" / "product_a" / "v2" / "my_dag.v2.py"
        self.assertIn("DummyOperator", v2_file.read_text(encoding="utf-8"))

        # Apply modifications only on v2
        args_apply_v2 = parser.parse_args(["apply", str(self.project_root), "--v2-only"])
        self.assertEqual(handle_apply(args_apply_v2), 0)

        # v2 is migrated, v1 is completely untouched
        self.assertIn("EmptyOperator", v2_file.read_text(encoding="utf-8"))
        self.assertNotIn("DummyOperator", v2_file.read_text(encoding="utf-8"))
        v1_content = (self.v1_dir / "my_dag.v1.py").read_text(encoding="utf-8")
        self.assertIn("DummyOperator", v1_content)
        self.assertNotIn("EmptyOperator", v1_content)

        # Rollback restores v2 back to its pre-apply content and cleans up backup
        args_rollback = parser.parse_args(["rollback", str(self.project_root)])
        self.assertEqual(handle_rollback(args_rollback), 0)
        self.assertIn("DummyOperator", v2_file.read_text(encoding="utf-8"))
        self.assertFalse((self.fake_home / ".airflow_migration_backups").exists())


if __name__ == "__main__":
    unittest.main()
