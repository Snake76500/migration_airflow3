"""
Tests for the local web GUI backend helpers (command builder, status inspector, action runner).
"""

import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from airflow3_migrator.cli import create_parser
from airflow3_migrator.gui import _render_html, build_cli_argv, execute_action, inspect_project_status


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

    def test_build_cli_argv_combinations(self):
        self.assertEqual(
            build_cli_argv({"action": "scan", "path": "/proj", "dual_compat": True, "no_diff": True}),
            ["scan", "/proj", "--no-color", "--no-diff", "--dual-compat"],
        )
        self.assertEqual(
            build_cli_argv({"action": "report", "path": "/proj", "report_format": "all", "output_dir": "./out"}),
            ["report", "/proj", "--format", "all", "--output-dir", "./out"],
        )
        self.assertEqual(
            build_cli_argv({
                "action": "create-v2",
                "path": "/proj",
                "dry_run": True,
                "force_v2": True,
                "create_backup": False,
            }),
            ["create-v2", "/proj", "--dry-run", "--force", "--no-backup"],
        )
        self.assertEqual(
            build_cli_argv({
                "action": "apply",
                "path": "/proj",
                "dual_compat": True,
                "create_backup": False,
                "create_v2": True,
                "force_v2": True,
            }),
            ["apply", "/proj", "--dual-compat", "--no-backup", "--create-v2", "--force-v2"],
        )
        self.assertEqual(
            build_cli_argv({"action": "apply", "path": "/proj", "v2_only": True, "create_backup": True}),
            ["apply", "/proj", "--v2-only"],
        )
        self.assertEqual(
            build_cli_argv({"action": "rollback", "path": "/proj", "v2_only": True}),
            ["rollback", "/proj", "--v2-only"],
        )
        with self.assertRaises(ValueError):
            build_cli_argv({"action": "check", "path": "/proj"})

    def test_gui_html_uses_select_dropdown_and_excludes_check(self):
        html = _render_html("/proj")
        self.assertIn('<select id="action-select"', html)
        self.assertNotIn('value="check"', html)
        self.assertIn('id="open-report-link"', html)
        self.assertIn('target="_blank"', html)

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
        self.assertEqual(Path(res["html_report_path"]).name, "migration_report.html")

    def test_gui_parser_command(self):
        parser = create_parser()
        args = parser.parse_args(["gui", str(self.project_root), "--port", "9000", "--no-browser"])
        self.assertEqual(args.command, "gui")
        self.assertEqual(args.port, 9000)
        self.assertTrue(args.no_browser)

    def test_execute_action_end_to_end_and_status(self):
        st0 = inspect_project_status(str(self.project_root))
        self.assertTrue(st0["exists"])
        self.assertEqual(st0["dags_count"], 1)
        self.assertEqual(st0["v2_count"], 0)
        self.assertEqual(st0["total_backups"], 0)

        # 1. create-v2 via GUI backend
        res_v2 = execute_action({
            "action": "create-v2",
            "path": str(self.project_root),
            "create_backup": True,
        })
        self.assertEqual(res_v2["exit_code"], 0)
        self.assertEqual(res_v2["status"]["v2_count"], 1)
        self.assertEqual(res_v2["status"]["v2_backups"], 1)

        # 2. apply --v2-only without dual-compat
        res_apply = execute_action({
            "action": "apply",
            "path": str(self.project_root),
            "v2_only": True,
            "dual_compat": False,
            "create_backup": True,
        })
        self.assertEqual(res_apply["exit_code"], 0)
        self.assertEqual(res_apply["status"]["apply_backups"], 1)
        v2_file = self.project_root / "dags" / "product_a" / "v2" / "my_dag.v2.py"
        self.assertIn("EmptyOperator", v2_file.read_text(encoding="utf-8"))
        self.assertIn("DummyOperator", (self.v1_dir / "my_dag.v1.py").read_text(encoding="utf-8"))

        # 3. full rollback via GUI backend
        res_rb = execute_action({"action": "rollback", "path": str(self.project_root)})
        self.assertEqual(res_rb["exit_code"], 0)
        self.assertEqual(res_rb["status"]["v2_count"], 0)
        self.assertEqual(res_rb["status"]["total_backups"], 0)


if __name__ == "__main__":
    unittest.main()
