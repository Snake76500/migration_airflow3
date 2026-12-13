"""
Tests for the simplified local web GUI (report generation & apply v1/v2 options).
"""

import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from airflow3_migrator.cli import create_parser
from airflow3_migrator.gui import _render_html, build_cli_steps, execute_action, inspect_project_status


class TestMigratorGUI(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.fake_home = Path(self.temp_dir) / "home"
        self.fake_home.mkdir(parents=True, exist_ok=True)
        self.home_patcher = patch.object(Path, "home", return_value=self.fake_home)
        self.home_patcher.start()

        self.project_root = Path(self.temp_dir) / "project"
        self.v1_dir = self.project_root / "dags" / "product_a" / "v1"
        self.v1_dir.mkdir(parents=True, exist_ok=True)
        (self.v1_dir / "my_dag.v1.py").write_text(
            "from airflow.operators.dummy_operator import DummyOperator\n"
            "start = DummyOperator(task_id='start')\n",
            encoding="utf-8",
        )

    def tearDown(self):
        self.home_patcher.stop()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_build_cli_steps_combinations(self):
        # Report
        self.assertEqual(
            build_cli_steps({"action": "report", "path": "/proj", "report_format": "html", "output_dir": "./out"}),
            [["report", "/proj", "--format", "html", "--output-dir", "./out"]],
        )
        # Apply v1 only
        self.assertEqual(
            build_cli_steps({"action": "apply", "path": "/proj", "apply_v1": True, "apply_v2": False}),
            [["apply", "/proj", "--v1-only"]],
        )
        # Apply v2 only with dual-compat
        self.assertEqual(
            build_cli_steps({
                "action": "apply",
                "path": "/proj",
                "dual_compat": True,
                "apply_v1": False,
                "apply_v2": True,
            }),
            [["apply", "/proj", "--v2-only", "--dual-compat"]],
        )
        # Apply both v1 and v2 (versioned dirs only)
        self.assertEqual(
            build_cli_steps({"action": "apply", "path": "/proj", "apply_v1": True, "apply_v2": True}),
            [["apply", "/proj", "--v1-only", "--v2-only"]],
        )
        # Apply both v1, v2, and other files -> whole project
        self.assertEqual(
            build_cli_steps({
                "action": "apply",
                "path": "/proj",
                "apply_v1": True,
                "apply_v2": True,
                "apply_other": True,
            }),
            [["apply", "/proj"]],
        )
        # Create v2 + apply v2 AND other non-v1 files (without dual-compat)
        self.assertEqual(
            build_cli_steps({
                "action": "apply",
                "path": "/proj",
                "create_v2": True,
                "apply_v1": False,
                "apply_v2": True,
                "apply_other": True,
                "dual_compat": False,
            }),
            [["apply", "/proj", "--create-v2", "--exclude-v1"]],
        )
        # Create v2 + apply v2 only
        self.assertEqual(
            build_cli_steps({
                "action": "apply",
                "path": "/proj",
                "create_v2": True,
                "apply_v1": False,
                "apply_v2": True,
            }),
            [["apply", "/proj", "--create-v2"]],
        )
        # Create v2 + apply both v1, v2 and other files
        self.assertEqual(
            build_cli_steps({
                "action": "apply",
                "path": "/proj",
                "create_v2": True,
                "apply_v1": True,
                "apply_v2": True,
                "apply_other": True,
                "dual_compat": True,
            }),
            [["create-v2", "/proj"], ["apply", "/proj", "--dual-compat"]],
        )
        # Create v2 only (neither v1 nor v2 checked)
        self.assertEqual(
            build_cli_steps({
                "action": "apply",
                "path": "/proj",
                "create_v2": True,
                "apply_v1": False,
                "apply_v2": False,
            }),
            [["create-v2", "/proj"]],
        )
        # Rollback (full and v2-only)
        self.assertEqual(
            build_cli_steps({"action": "rollback", "path": "/proj", "v2_only": False}),
            [["rollback", "/proj"]],
        )
        self.assertEqual(
            build_cli_steps({"action": "rollback", "path": "/proj", "v2_only": True}),
            [["rollback", "/proj", "--v2-only"]],
        )
        # Nothing checked -> error
        with self.assertRaises(ValueError):
            build_cli_steps({"action": "apply", "path": "/proj"})

    def test_gui_html_contains_simplified_controls(self):
        html = _render_html("/proj")
        self.assertIn('id="btn-report"', html)
        self.assertIn('id="open-report-link"', html)
        self.assertIn('target="_blank"', html)
        self.assertIn('id="opt-dual-compat"', html)
        self.assertIn('id="opt-create-v2"', html)
        self.assertIn('id="opt-apply-v1"', html)
        self.assertIn('id="opt-apply-v2" disabled', html)
        self.assertIn('id="opt-apply-other"', html)
        self.assertIn('id="btn-apply"', html)
        self.assertIn('id="btn-rollback"', html)
        self.assertIn('id="btn-rollback-v2"', html)

    def test_gui_parser_command(self):
        parser = create_parser()
        args = parser.parse_args(["gui", str(self.project_root), "--port", "9000", "--no-browser"])
        self.assertEqual(args.command, "gui")
        self.assertEqual(args.port, 9000)
        self.assertTrue(args.no_browser)

    def test_report_action_returns_html_report_path(self):
        out_dir = Path(self.temp_dir) / "reports"
        res = execute_action({
            "action": "report",
            "path": str(self.project_root),
            "report_format": "html",
            "output_dir": str(out_dir),
        })
        self.assertEqual(res["exit_code"], 0)
        self.assertIsNotNone(res["html_report_path"])
        self.assertTrue(Path(res["html_report_path"]).is_file())

    def test_apply_create_v2_and_v1_v2_targets(self):
        # 1. Create v2 and apply ONLY on v2 (v1 untouched)
        res = execute_action({
            "action": "apply",
            "path": str(self.project_root),
            "create_v2": True,
            "apply_v1": False,
            "apply_v2": True,
            "dual_compat": False,
        })
        self.assertEqual(res["exit_code"], 0)
        self.assertEqual(res["status"]["v1_count"], 1)
        self.assertEqual(res["status"]["v2_count"], 1)
        v1_file = self.v1_dir / "my_dag.v1.py"
        v2_file = self.project_root / "dags" / "product_a" / "v2" / "my_dag.v2.py"
        self.assertIn("DummyOperator", v1_file.read_text(encoding="utf-8"))
        self.assertIn("EmptyOperator", v2_file.read_text(encoding="utf-8"))

        # 2. Apply ONLY on v1 with dual_compat=True (v2 untouched)
        res_v1 = execute_action({
            "action": "apply",
            "path": str(self.project_root),
            "create_v2": False,
            "apply_v1": True,
            "apply_v2": False,
            "dual_compat": True,
        })
        self.assertEqual(res_v1["exit_code"], 0)
        self.assertIn("AIRFLOW_V_3_0_PLUS", v1_file.read_text(encoding="utf-8"))
        self.assertNotIn("AIRFLOW_V_3_0_PLUS", v2_file.read_text(encoding="utf-8"))
        self.assertEqual(res_v1["status"]["total_backups"], 2)

        # 3. Rollback v2 only keeps v1 migration
        res_rb_v2 = execute_action({"action": "rollback", "path": str(self.project_root), "v2_only": True})
        self.assertEqual(res_rb_v2["exit_code"], 0)
        self.assertFalse(v2_file.exists())
        self.assertIn("AIRFLOW_V_3_0_PLUS", v1_file.read_text(encoding="utf-8"))
        self.assertEqual(res_rb_v2["status"]["apply_backups"], 1)

        # 4. Full rollback restores v1 and clears backups
        res_rb_all = execute_action({"action": "rollback", "path": str(self.project_root), "v2_only": False})
        self.assertEqual(res_rb_all["exit_code"], 0)
        self.assertIn("DummyOperator", v1_file.read_text(encoding="utf-8"))
        self.assertEqual(res_rb_all["status"]["total_backups"], 0)

    def test_create_v2_and_apply_including_non_v1_files_without_dual_compat(self):
        # Add files OUTSIDE any v1 directory (common DAG + shared lib)
        common_dag = self.project_root / "dags" / "common_dag.py"
        common_dag.write_text(
            "from airflow.operators.dummy_operator import DummyOperator\n"
            "t = DummyOperator(task_id='common')\n",
            encoding="utf-8",
        )
        shared_lib = self.project_root / "libs" / "helper.py"
        shared_lib.parent.mkdir(parents=True, exist_ok=True)
        shared_lib.write_text(
            "from airflow.operators.bash_operator import BashOperator\n",
            encoding="utf-8",
        )

        # Create v2 + apply on v2 & non-v1 files WITHOUT dual_compat (v1 stays untouched)
        res = execute_action({
            "action": "apply",
            "path": str(self.project_root),
            "create_v2": True,
            "apply_v1": False,
            "apply_v2": True,
            "apply_other": True,
            "dual_compat": False,
        })
        self.assertEqual(res["exit_code"], 0)

        v1_file = self.v1_dir / "my_dag.v1.py"
        v2_file = self.project_root / "dags" / "product_a" / "v2" / "my_dag.v2.py"

        # v1 untouched
        self.assertIn("DummyOperator", v1_file.read_text(encoding="utf-8"))
        # v2 migrated (pure v3, no AIRFLOW_V_3_0_PLUS)
        self.assertIn("EmptyOperator", v2_file.read_text(encoding="utf-8"))
        self.assertNotIn("AIRFLOW_V_3_0_PLUS", v2_file.read_text(encoding="utf-8"))
        # Non-v1 files ALSO migrated (pure v3)
        self.assertIn("EmptyOperator", common_dag.read_text(encoding="utf-8"))
        self.assertNotIn("AIRFLOW_V_3_0_PLUS", common_dag.read_text(encoding="utf-8"))
        self.assertIn("airflow.providers.standard.operators.bash", shared_lib.read_text(encoding="utf-8"))

        # Full rollback deletes v2 AND restores common_dag & shared_lib
        res_rb = execute_action({"action": "rollback", "path": str(self.project_root), "v2_only": False})
        self.assertEqual(res_rb["exit_code"], 0)
        self.assertFalse(v2_file.exists())
        self.assertIn("DummyOperator", common_dag.read_text(encoding="utf-8"))
        self.assertIn("airflow.operators.bash_operator", shared_lib.read_text(encoding="utf-8"))
        self.assertEqual(res_rb["status"]["total_backups"], 0)


if __name__ == "__main__":
    unittest.main()
