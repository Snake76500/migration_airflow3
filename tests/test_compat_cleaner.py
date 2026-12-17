"""
Tests for stripping Airflow 2 / Airflow 3 dual-compatibility code into pure Airflow 3.
"""

import ast
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from airflow3_migrator.cli import create_parser, handle_clean_compat, handle_rollback
from airflow3_migrator.compat_cleaner import clean_dual_compat_content, clean_dual_compat_project
from airflow3_migrator.engine import MigrationEngine
from airflow3_migrator.gui import build_cli_steps, execute_action


class TestCompatCleaner(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.fake_home = Path(self.temp_dir) / "home"
        self.fake_home.mkdir(parents=True, exist_ok=True)
        self.home_patcher = patch.object(Path, "home", return_value=self.fake_home)
        self.home_patcher.start()

        self.fixtures_dir = Path(__file__).parent / "fixtures"
        self.project_root = Path(self.temp_dir) / "project"
        shutil.copytree(self.fixtures_dir, self.project_root)

    def tearDown(self):
        self.home_patcher.stop()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_clean_roundtrip_on_dual_compat_fixture(self):
        # 1. Migrate sample DAG with dual_compat=True
        engine = MigrationEngine(str(self.project_root), dual_compat=True)
        engine.apply(create_backup=False)
        dag_file = self.project_root / "sample_dag_airflow2.py"
        dual_content = dag_file.read_text(encoding="utf-8")
        self.assertIn("AIRFLOW_V_3_0_PLUS", dual_content)
        self.assertIn("if AIRFLOW_V_3_0_PLUS:", dual_content)
        self.assertIn("EmptyOperator as DummyOperator", dual_content)
        self.assertIn("Asset as Dataset", dual_content)
        self.assertIn("schedule_interval", dual_content)

        # 2. Clean dual-compat constructs
        cleaned, changes = clean_dual_compat_content(dual_content)
        self.assertGreater(changes, 0)
        ast.parse(cleaned)  # Must be valid Python

        self.assertNotIn("AIRFLOW_V_3_0_PLUS", cleaned)
        self.assertNotIn("bp2i_airflow_library.version_compat", cleaned)
        self.assertNotIn("EmptyOperator as DummyOperator", cleaned)
        self.assertNotIn("Asset as Dataset", cleaned)
        self.assertNotIn("schedule_interval", cleaned)
        self.assertNotIn('kwargs["execution_date"]', cleaned)

        self.assertIn("from airflow.providers.standard.operators.bash import BashOperator", cleaned)
        self.assertIn("from airflow.providers.standard.operators.empty import EmptyOperator", cleaned)
        self.assertIn("from airflow.sdk import Asset", cleaned)
        self.assertIn('schedule="0 2 * * *"', cleaned)
        self.assertIn('kwargs["logical_date"]', cleaned)

    def test_clean_product_action_and_if_not_v3_and_standalone_import(self):
        code = (
            "from pathlib import Path\n"
            "from bp2i_airflow_library.version_compat import AIRFLOW_V_3_0_PLUS\n"
            "from bp2i_airflow_library.config import ENVIRONMENT\n"
            "\n"
            "if AIRFLOW_V_3_0_PLUS:\n"
            "    from sqlalchemy.orm import declarative_base\n"
            "else:\n"
            "    from sqlalchemy.ext.declarative import declarative_base\n"
            "\n"
            "def f(ti):\n"
            "    if not AIRFLOW_V_3_0_PLUS:\n"
            "        x = 1\n"
            "    else:\n"
            "        x = 2\n"
            "    dt = (ti.logical_date if AIRFLOW_V_3_0_PLUS else ti.execution_date)\n"
            "    action_id = (\n"
            '        Path(__file__).stem.replace(".v1.", ".v2")\n'
            '        if AIRFLOW_V_3_0_PLUS and not ENVIRONMENT.endswith("prod")\n'
            "        else Path(__file__).stem\n"
            "    )\n"
            "    return x, dt, action_id\n"
        )
        cleaned, changes = clean_dual_compat_content(code)
        self.assertGreater(changes, 0)
        ast.parse(cleaned)
        self.assertNotIn("AIRFLOW_V_3_0_PLUS", cleaned)
        self.assertIn("from sqlalchemy.orm import declarative_base", cleaned)
        self.assertNotIn("sqlalchemy.ext.declarative", cleaned)
        self.assertIn("    x = 2", cleaned)
        self.assertIn("    dt = ti.logical_date", cleaned)
        self.assertIn('if not ENVIRONMENT.endswith("prod")', cleaned)

    def test_clean_project_cli_dry_run_and_rollback(self):
        engine = MigrationEngine(str(self.project_root), dual_compat=True)
        engine.apply(create_backup=False)
        dag_file = self.project_root / "sample_dag_airflow2.py"
        original_dual = dag_file.read_text(encoding="utf-8")

        parser = create_parser()
        # Dry-run makes no changes
        args_dry = parser.parse_args(["clean-compat", str(self.project_root), "--dry-run"])
        self.assertEqual(handle_clean_compat(args_dry), 0)
        self.assertEqual(dag_file.read_text(encoding="utf-8"), original_dual)

        # Real run cleans file and creates backup
        args_clean = parser.parse_args(["clean-compat", str(self.project_root)])
        self.assertEqual(handle_clean_compat(args_clean), 0)
        self.assertNotIn("AIRFLOW_V_3_0_PLUS", dag_file.read_text(encoding="utf-8"))
        self.assertTrue((self.fake_home / ".airflow_migration_backups").exists())

        # Rollback restores dual-compat code and removes backup
        args_rb = parser.parse_args(["rollback", str(self.project_root)])
        self.assertEqual(handle_rollback(args_rb), 0)
        self.assertEqual(dag_file.read_text(encoding="utf-8"), original_dual)
        self.assertFalse((self.fake_home / ".airflow_migration_backups").exists())

    def test_gui_clean_compat_action(self):
        self.assertEqual(
            build_cli_steps({"action": "clean-compat", "path": "/proj", "exclude_v1": True}),
            [["clean-compat", "/proj", "--exclude-v1"]],
        )
        engine = MigrationEngine(str(self.project_root), dual_compat=True)
        engine.apply(create_backup=False)
        res = execute_action({"action": "clean-compat", "path": str(self.project_root)})
        self.assertEqual(res["exit_code"], 0)
        dag_file = self.project_root / "sample_dag_airflow2.py"
        self.assertNotIn("AIRFLOW_V_3_0_PLUS", dag_file.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
