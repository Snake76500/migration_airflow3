"""
Simplified Local Web GUI for Airflow 2 -> Airflow 3 Migrator.
Zero external dependencies (uses Python stdlib http.server + webbrowser).
"""

import contextlib
import io
import json
import platform
import re
import subprocess
import time
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urlparse

from .backup import BackupManager
from .v2_creator import _find_dags_dirs, find_v1_dirs, find_v2_dirs

ANSI_ESCAPE_RE = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")


def build_cli_steps(payload: Dict[str, Any]) -> List[List[str]]:
    """Builds the ordered list of CLI argv commands to run for a GUI request."""
    action = str(payload.get("action", "report")).strip()
    path = str(payload.get("path", ".") or ".").strip()

    if action == "report":
        fmt = str(payload.get("report_format", "html"))
        if fmt not in ("html", "md", "json", "all"):
            fmt = "html"
        output_dir = str(payload.get("output_dir", "./reports") or "./reports").strip()
        argv = ["report", path, "--format", fmt, "--output-dir", output_dir]
        if payload.get("dual_compat"):
            argv.append("--dual-compat")
        return [argv]

    if action == "apply":
        dual_compat = bool(payload.get("dual_compat", False))
        create_v2 = bool(payload.get("create_v2", False))
        apply_v1 = bool(payload.get("apply_v1", False))
        apply_v2 = bool(payload.get("apply_v2", False))
        apply_other = bool(payload.get("apply_other", False))

        if not create_v2 and not apply_v1 and not apply_v2 and not apply_other:
            raise ValueError("Sélectionnez au moins une cible (v1, v2, hors v1/v2) ou « Créer une version v2 ».")

        steps: List[List[str]] = []

        # Case A: include files outside v1/v2
        if apply_other:
            if create_v2 and apply_v2 and not apply_v1:
                argv = ["apply", path, "--create-v2", "--exclude-v1"]
                if dual_compat:
                    argv.append("--dual-compat")
                steps.append(argv)
                return steps

            if create_v2:
                steps.append(["create-v2", path])

            argv = ["apply", path]
            if not apply_v1:
                argv.append("--exclude-v1")
            if not apply_v2:
                argv.append("--exclude-v2")
            if dual_compat:
                argv.append("--dual-compat")
            steps.append(argv)
            return steps

        # Case B: only versioned directories (v1 / v2)
        if create_v2 and apply_v2 and not apply_v1:
            argv = ["apply", path, "--create-v2"]
            if dual_compat:
                argv.append("--dual-compat")
            steps.append(argv)
            return steps

        if create_v2:
            steps.append(["create-v2", path])

        if apply_v1 and apply_v2:
            argv = ["apply", path, "--v1-only", "--v2-only"]
            if dual_compat:
                argv.append("--dual-compat")
            steps.append(argv)
        elif apply_v1:
            argv = ["apply", path, "--v1-only"]
            if dual_compat:
                argv.append("--dual-compat")
            steps.append(argv)
        elif apply_v2:
            argv = ["apply", path, "--v2-only"]
            if dual_compat:
                argv.append("--dual-compat")
            steps.append(argv)

        return steps

    if action == "clean-compat":
        argv = ["clean-compat", path]
        if payload.get("exclude_v1"):
            argv.append("--exclude-v1")
        if payload.get("exclude_v2"):
            argv.append("--exclude-v2")
        return [argv]

    if action == "rollback":
        argv = ["rollback", path]
        if payload.get("v2_only"):
            argv.append("--v2-only")
        return [argv]

    raise ValueError(f"Action non reconnue : {action}")


def inspect_project_status(path_str: str) -> Dict[str, Any]:
    """Returns basic metadata about the selected path."""
    p = Path(path_str or ".").expanduser()
    try:
        resolved = p.resolve()
    except Exception:
        resolved = p

    exists = resolved.exists()
    is_dir = resolved.is_dir()
    dags_dirs = _find_dags_dirs(resolved) if is_dir else []
    v1_dirs = find_v1_dirs(str(resolved)) if is_dir else []
    v2_dirs = find_v2_dirs(str(resolved)) if is_dir else []
    backups = BackupManager(str(resolved)).list_backups() if exists else []
    v2_backups = [b for b in backups if BackupManager._is_v2_snapshot(b)]
    apply_backups = [b for b in backups if not BackupManager._is_v2_snapshot(b)]

    return {
        "resolved_path": str(resolved),
        "exists": exists,
        "dags_count": len(dags_dirs),
        "v1_count": len(v1_dirs),
        "v2_count": len(v2_dirs),
        "total_backups": len(backups),
        "apply_backups": len(apply_backups),
        "v2_backups": len(v2_backups),
    }


def execute_action(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Executes the requested GUI action(s) in-process and captures stdout/stderr."""
    from .cli import main as cli_main

    steps = build_cli_steps(payload)
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    started = time.perf_counter()
    exit_code = 0
    commands: List[str] = []

    try:
        for argv in steps:
            commands.append("python3 migrate.py " + " ".join(argv))
            with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
                rc = cli_main(argv)
            if rc != 0:
                exit_code = rc
                break
    except SystemExit as exc:
        exit_code = exc.code if isinstance(exc.code, int) else 1
    except Exception as exc:
        stderr_buf.write(f"Erreur interne : {exc}\n")
        exit_code = 1

    elapsed_ms = int((time.perf_counter() - started) * 1000)
    raw_output = stdout_buf.getvalue()
    raw_error = stderr_buf.getvalue()
    combined = raw_output + (("\n" + raw_error) if raw_error else "")
    clean_output = ANSI_ESCAPE_RE.sub("", combined)

    html_report_path: Optional[str] = None
    if payload.get("action") == "report" and exit_code == 0:
        fmt = str(payload.get("report_format", "html"))
        if fmt in ("html", "all"):
            out_dir = Path(str(payload.get("output_dir", "./reports") or "./reports")).expanduser().resolve()
            candidate = out_dir / "migration_report.html"
            if candidate.is_file():
                html_report_path = str(candidate)

    return {
        "exit_code": exit_code,
        "steps": steps,
        "command": " && ".join(commands),
        "output": clean_output,
        "elapsed_ms": elapsed_ms,
        "html_report_path": html_report_path,
        "status": inspect_project_status(str(payload.get("path", ".") or ".")),
    }


def _pick_folder_native() -> Optional[str]:
    """Opens a native macOS folder selection dialog via osascript if available."""
    if platform.system() != "Darwin":
        return None
    try:
        proc = subprocess.run(
            [
                "osascript",
                "-e",
                'POSIX path of (choose folder with prompt "Sélectionnez le répertoire du projet Airflow")',
            ],
            capture_output=True,
            text=True,
            timeout=120,
        )
        if proc.returncode == 0:
            selected = proc.stdout.strip()
            return selected.rstrip("/") or "/"
    except Exception:
        return None
    return None


def _render_html(initial_path: str) -> str:
    escaped_initial = json.dumps(initial_path)
    return f"""<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Airflow 2 ➔ 3 Migrator</title>
  <style>
    :root {{
      color-scheme: light dark;
      --bg: #f5f7fb;
      --surface: #ffffff;
      --surface-alt: #f0f3f9;
      --border: #d8e0ec;
      --text: #162032;
      --muted: #5a677d;
      --primary: #2563eb;
      --primary-hover: #1d4ed8;
      --success: #15803d;
      --warn: #b45309;
      --danger: #dc2626;
      --code-bg: #0f172a;
      --code-text: #e2e8f0;
      --radius: 12px;
    }}
    @media (prefers-color-scheme: dark) {{
      :root {{
        --bg: #0b1120;
        --surface: #111a2e;
        --surface-alt: #18233c;
        --border: #273452;
        --text: #eef2ff;
        --muted: #94a3b8;
        --primary: #3b82f6;
        --primary-hover: #2563eb;
        --code-bg: #060b16;
        --code-text: #e2e8f0;
      }}
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }}
    .container {{
      max-width: 920px;
      margin: 0 auto;
      padding: 24px 20px 48px;
    }}
    h1 {{
      margin: 0 0 18px;
      font-size: 1.5rem;
    }}
    .card {{
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 18px 20px;
      margin-bottom: 16px;
    }}
    .card h2 {{
      margin: 0 0 14px;
      font-size: 1.05rem;
    }}
    .grid-2 {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(360px, 1fr));
      gap: 16px;
      margin-bottom: 16px;
    }}
    .grid-2 .card {{
      margin-bottom: 0;
      display: flex;
      flex-direction: column;
      justify-content: space-between;
    }}
    .row {{
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      align-items: center;
    }}
    input[type="text"], select {{
      flex: 1;
      min-width: 180px;
      padding: 9px 12px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: var(--surface-alt);
      color: var(--text);
      font-size: 0.94rem;
    }}
    button, a.btn-link {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 6px;
      padding: 10px 16px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: var(--surface-alt);
      color: var(--text);
      font-weight: 600;
      cursor: pointer;
      font-size: 0.92rem;
      text-decoration: none;
    }}
    button.primary, a.btn-link.primary {{
      background: var(--primary);
      border-color: var(--primary);
      color: #fff;
    }}
    button.primary:hover, a.btn-link.primary:hover {{ background: var(--primary-hover); }}
    button.danger {{
      background: var(--danger);
      border-color: var(--danger);
      color: #fff;
    }}
    button.danger:hover {{ filter: brightness(0.92); }}
    button:disabled {{ opacity: 0.55; cursor: not-allowed; }}
    .check-item.disabled {{
      opacity: 0.45;
      cursor: not-allowed;
    }}
    a.btn-link[hidden] {{ display: none; }}
    .field {{
      display: flex;
      flex-direction: column;
      gap: 5px;
      margin-bottom: 12px;
      font-size: 0.9rem;
    }}
    .check-item {{
      display: flex;
      align-items: center;
      gap: 10px;
      margin: 10px 0;
      cursor: pointer;
      font-size: 0.94rem;
    }}
    .check-item input[type="checkbox"] {{
      width: 17px;
      height: 17px;
    }}
    .target-box {{
      margin-top: 12px;
      padding: 12px 14px;
      border-radius: 8px;
      background: var(--surface-alt);
      border: 1px solid var(--border);
    }}
    .target-box .label {{
      font-weight: 600;
      font-size: 0.9rem;
      margin-bottom: 6px;
    }}
    .target-checks {{
      display: flex;
      gap: 24px;
      flex-wrap: wrap;
    }}
    .target-checks .check-item {{
      margin: 4px 0;
    }}
    .status-bar {{
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
      margin-top: 10px;
      font-size: 0.84rem;
    }}
    .pill {{
      padding: 3px 10px;
      border-radius: 999px;
      background: var(--surface-alt);
      border: 1px solid var(--border);
      color: var(--muted);
    }}
    .pill.ok {{ color: var(--success); border-color: var(--success); }}
    .pill.warn {{ color: var(--warn); border-color: var(--warn); }}
    .pill.err {{ color: var(--danger); border-color: var(--danger); }}
    .card-footer {{
      margin-top: 16px;
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      align-items: center;
    }}
    .output-header {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
      margin-bottom: 10px;
      flex-wrap: wrap;
    }}
    pre.console {{
      margin: 0;
      padding: 14px;
      border-radius: 8px;
      background: var(--code-bg);
      color: var(--code-text);
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 0.84rem;
      min-height: 180px;
      max-height: 460px;
      overflow: auto;
      white-space: pre-wrap;
      word-break: break-word;
    }}
  </style>
</head>
<body>
  <div class="container">
    <h1>🚀 Airflow 2 ➔ Airflow 3 Migrator</h1>

    <section class="card">
      <h2>Projet cible</h2>
      <div class="row">
        <input type="text" id="project-path" placeholder="/chemin/vers/votre/projet" />
        <button type="button" id="browse-btn">📂 Parcourir…</button>
      </div>
      <div class="status-bar" id="status-bar"></div>
    </section>

    <div class="grid-2">
      <section class="card">
        <div>
          <h2>📄 Générer les rapports</h2>
          <div class="field">
            <label for="report-format">Format</label>
            <select id="report-format">
              <option value="html">HTML</option>
              <option value="md">Markdown</option>
              <option value="json">JSON</option>
              <option value="all">Tous (HTML + MD + JSON)</option>
            </select>
          </div>
          <div class="field">
            <label for="output-dir">Répertoire de sortie</label>
            <input type="text" id="output-dir" value="./reports" />
          </div>
        </div>
        <div class="card-footer">
          <button type="button" class="primary" id="btn-report">📄 Générer le rapport</button>
          <a id="open-report-link" class="btn-link" href="#" target="_blank" rel="noopener noreferrer" hidden>🌐 Ouvrir le rapport HTML</a>
        </div>
      </section>

      <section class="card">
        <div>
          <h2>⚡ Appliquer la migration (Apply)</h2>
          <label class="check-item">
            <input type="checkbox" id="opt-dual-compat" />
            <span>Appliquer la rétrocompatibilité</span>
          </label>
          <label class="check-item">
            <input type="checkbox" id="opt-create-v2" />
            <span>Créer une version v2</span>
          </label>
          <div class="target-box">
            <div class="label">Appliquer les modifications sur :</div>
            <div class="target-checks">
              <label class="check-item">
                <input type="checkbox" id="opt-apply-v1" checked />
                <span><strong>v1</strong></span>
              </label>
              <label class="check-item" id="label-apply-v2">
                <input type="checkbox" id="opt-apply-v2" disabled />
                <span><strong>v2</strong></span>
              </label>
              <label class="check-item">
                <input type="checkbox" id="opt-apply-other" checked />
                <span><strong>Autres fichiers (hors v1/v2)</strong></span>
              </label>
            </div>
          </div>
        </div>
        <div class="card-footer">
          <button type="button" class="primary" id="btn-apply">⚡ Lancer l'apply</button>
          <button type="button" id="btn-clean-compat">🧹 Nettoyer rétrocompat (v3 pur)</button>
          <button type="button" class="danger" id="btn-rollback" disabled>↩️ Rollback</button>
          <button type="button" id="btn-rollback-v2" disabled>↩️ Rollback v2 seul</button>
        </div>
      </section>
    </div>

    <section class="card">
      <div class="output-header">
        <h2 style="margin: 0;">Sortie d'exécution</h2>
        <span id="exec-badge" class="pill">En attente</span>
      </div>
      <pre class="console" id="console-output" aria-live="polite">Prêt.</pre>
    </section>
  </div>

  <script>
    const pathInput = document.getElementById("project-path");
    const statusBar = document.getElementById("status-bar");
    const consoleOutput = document.getElementById("console-output");
    const execBadge = document.getElementById("exec-badge");
    const openReportLink = document.getElementById("open-report-link");
    const btnReport = document.getElementById("btn-report");
    const btnApply = document.getElementById("btn-apply");
    const btnCleanCompat = document.getElementById("btn-clean-compat");
    const btnRollback = document.getElementById("btn-rollback");
    const btnRollbackV2 = document.getElementById("btn-rollback-v2");

    const optDualCompat = document.getElementById("opt-dual-compat");
    const optCreateV2 = document.getElementById("opt-create-v2");
    const optApplyV1 = document.getElementById("opt-apply-v1");
    const optApplyV2 = document.getElementById("opt-apply-v2");
    const optApplyOther = document.getElementById("opt-apply-other");
    const labelApplyV2 = document.getElementById("label-apply-v2");

    let lastStatus = {{ total_backups: 0, v2_backups: 0 }};

    pathInput.value = {escaped_initial};

    function updateApplyControls() {{
      const canSelectV2 = optCreateV2.checked;
      optApplyV2.disabled = !canSelectV2;
      labelApplyV2.classList.toggle("disabled", !canSelectV2);
      if (!canSelectV2) {{
        optApplyV2.checked = false;
      }}
      btnApply.disabled = !(optCreateV2.checked || optApplyV1.checked || optApplyV2.checked || optApplyOther.checked);
      btnRollback.disabled = !(lastStatus && lastStatus.total_backups > 0);
      btnRollbackV2.disabled = !(lastStatus && lastStatus.v2_backups > 0);
    }}

    function renderStatus(st) {{
      lastStatus = st || {{ total_backups: 0, v2_backups: 0 }};
      statusBar.replaceChildren();
      const addPill = (text, cls = "") => {{
        const span = document.createElement("span");
        span.className = "pill" + (cls ? " " + cls : "");
        span.textContent = text;
        statusBar.appendChild(span);
      }};
      if (!st.exists) {{
        addPill("❌ Chemin introuvable", "err");
        updateApplyControls();
        return;
      }}
      addPill("✓ Chemin valide", "ok");
      addPill(`v1 : ${{st.v1_count}}`);
      addPill(`v2 : ${{st.v2_count}}`);
      if (st.total_backups > 0) {{
        addPill(`📦 Sauvegardes : ${{st.total_backups}} (apply: ${{st.apply_backups}}, v2: ${{st.v2_backups}})`, "warn");
      }} else {{
        addPill("Aucune sauvegarde");
      }}
      updateApplyControls();
    }}

    async function refreshStatus() {{
      const p = encodeURIComponent(pathInput.value.trim() || ".");
      try {{
        const res = await fetch(`/api/status?path=${{p}}`);
        if (res.ok) renderStatus(await res.json());
      }} catch (_) {{}}
    }}

    async function runPayload(payload) {{
      btnReport.disabled = true;
      btnApply.disabled = true;
      btnCleanCompat.disabled = true;
      btnRollback.disabled = true;
      btnRollbackV2.disabled = true;
      execBadge.className = "pill warn";
      execBadge.textContent = "Exécution en cours…";
      consoleOutput.textContent = "Exécution en cours…";

      try {{
        const res = await fetch("/api/run", {{
          method: "POST",
          headers: {{ "Content-Type": "application/json" }},
          body: JSON.stringify(payload),
        }});
        const data = await res.json();
        if (data.status) renderStatus(data.status);
        if (data.html_report_path) {{
          openReportLink.href = `/api/report?path=${{encodeURIComponent(data.html_report_path)}}`;
          openReportLink.hidden = false;
        }}
        const ok = data.exit_code === 0;
        execBadge.className = ok ? "pill ok" : "pill err";
        execBadge.textContent = `${{ok ? "Succès" : "Erreur (code " + data.exit_code + ")"}} (${{data.elapsed_ms}} ms)`;
        consoleOutput.textContent = `$ ${{data.command || ""}}\n\n${{data.output || "(Aucune sortie)"}}`;
      }} catch (err) {{
        execBadge.className = "pill err";
        execBadge.textContent = "Erreur";
        consoleOutput.textContent = String(err);
      }} finally {{
        btnReport.disabled = false;
        btnCleanCompat.disabled = false;
        updateApplyControls();
      }}
    }}

    btnReport.addEventListener("click", () => {{
      runPayload({{
        action: "report",
        path: pathInput.value.trim() || ".",
        report_format: document.getElementById("report-format").value,
        output_dir: document.getElementById("output-dir").value.trim() || "./reports",
        dual_compat: optDualCompat.checked,
      }});
    }});

    btnApply.addEventListener("click", () => {{
      runPayload({{
        action: "apply",
        path: pathInput.value.trim() || ".",
        dual_compat: optDualCompat.checked,
        create_v2: optCreateV2.checked,
        apply_v1: optApplyV1.checked,
        apply_v2: optCreateV2.checked && optApplyV2.checked,
        apply_other: optApplyOther.checked,
      }});
    }});

    btnCleanCompat.addEventListener("click", () => {{
      runPayload({{
        action: "clean-compat",
        path: pathInput.value.trim() || ".",
        exclude_v1: !optApplyV1.checked,
      }});
    }});

    btnRollback.addEventListener("click", () => {{
      runPayload({{
        action: "rollback",
        path: pathInput.value.trim() || ".",
        v2_only: false,
      }});
    }});

    btnRollbackV2.addEventListener("click", () => {{
      runPayload({{
        action: "rollback",
        path: pathInput.value.trim() || ".",
        v2_only: true,
      }});
    }});

    [optCreateV2, optApplyV1, optApplyV2, optApplyOther].forEach((cb) => cb.addEventListener("change", updateApplyControls));
    pathInput.addEventListener("change", refreshStatus);

    document.getElementById("browse-btn").addEventListener("click", async () => {{
      try {{
        const res = await fetch("/api/browse", {{ method: "POST" }});
        const data = await res.json();
        if (data.path) {{
          pathInput.value = data.path;
          refreshStatus();
        }}
      }} catch (_) {{}}
    }});

    updateApplyControls();
    refreshStatus();
  </script>
</body>
</html>
"""


def _make_handler(initial_path: str):
    html_bytes = _render_html(initial_path).encode("utf-8")

    class MigratorGUIHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, data: Dict[str, Any], status: int = HTTPStatus.OK) -> None:
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/":
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html_bytes)))
                self.end_headers()
                self.wfile.write(html_bytes)
            elif parsed.path == "/api/status":
                qs = parse_qs(parsed.query)
                target_path = qs.get("path", [initial_path])[0]
                self._send_json(inspect_project_status(target_path))
            elif parsed.path == "/api/report":
                qs = parse_qs(parsed.query)
                report_path_str = qs.get("path", [""])[0]
                report_path = Path(report_path_str).expanduser().resolve() if report_path_str else None
                if report_path and report_path.is_file() and report_path.name == "migration_report.html":
                    content = report_path.read_bytes()
                    self.send_response(HTTPStatus.OK)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(content)))
                    self.end_headers()
                    self.wfile.write(content)
                else:
                    self.send_error(HTTPStatus.NOT_FOUND, "Rapport HTML introuvable")
            else:
                self.send_error(HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/api/browse":
                selected = _pick_folder_native()
                self._send_json({"path": selected})
                return

            if parsed.path == "/api/run":
                length = int(self.headers.get("Content-Length", "0") or "0")
                raw = self.rfile.read(length) if length > 0 else b"{}"
                try:
                    payload = json.loads(raw.decode("utf-8"))
                    result = execute_action(payload)
                    self._send_json(result)
                except Exception as exc:
                    self._send_json(
                        {"exit_code": 1, "output": f"Erreur : {exc}", "elapsed_ms": 0},
                        HTTPStatus.BAD_REQUEST,
                    )
                return

            self.send_error(HTTPStatus.NOT_FOUND)

    return MigratorGUIHandler


def launch_gui(initial_path: str = ".", port: int = 8765, open_browser: bool = True) -> int:
    """Starts the local web GUI server on 127.0.0.1 and opens the browser."""
    resolved = str(Path(initial_path).expanduser().resolve()) if initial_path else "."
    server = ThreadingHTTPServer(("127.0.0.1", port), _make_handler(resolved))
    actual_port = server.server_address[1]
    url = f"http://127.0.0.1:{actual_port}"

    print(f"🖥️  Interface graphique démarrée sur : {url}")
    print("   Appuyez sur Ctrl+C pour arrêter le serveur.")

    if open_browser:
        webbrowser.open(url)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n👋 Interface graphique arrêtée.")
    finally:
        server.server_close()

    return 0
