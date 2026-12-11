"""
Local Web GUI for Airflow 2 -> Airflow 3 Migrator.
Zero external dependencies (uses Python stdlib http.server + webbrowser).
"""

import contextlib
import io
import json
import platform
import re
import subprocess
import sys
import time
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

from .backup import BackupManager
from .v2_creator import _find_dags_dirs, find_v2_dirs

ANSI_ESCAPE_RE = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")


def build_cli_argv(payload: Dict[str, Any]) -> List[str]:
    """Builds a safe CLI argv list from GUI form options."""
    action = str(payload.get("action", "scan")).strip()
    path = str(payload.get("path", ".") or ".").strip()

    if action not in ("scan", "report", "create-v2", "apply", "rollback"):
        raise ValueError(f"Action non reconnue : {action}")

    argv: List[str] = [action, path]

    if action == "scan":
        argv.append("--no-color")
        if payload.get("no_diff"):
            argv.append("--no-diff")
        if payload.get("dual_compat"):
            argv.append("--dual-compat")

    elif action == "report":
        fmt = str(payload.get("report_format", "html"))
        if fmt not in ("html", "md", "json", "all"):
            fmt = "html"
        argv.extend(["--format", fmt])
        output_dir = str(payload.get("output_dir", ".") or ".").strip()
        argv.extend(["--output-dir", output_dir])
        if payload.get("dual_compat"):
            argv.append("--dual-compat")

    elif action == "create-v2":
        if payload.get("dry_run"):
            argv.append("--dry-run")
        if payload.get("force_v2"):
            argv.append("--force")
        if not payload.get("create_backup", True):
            argv.append("--no-backup")

    elif action == "apply":
        if payload.get("dual_compat"):
            argv.append("--dual-compat")
        if not payload.get("create_backup", True):
            argv.append("--no-backup")
        if payload.get("create_v2"):
            argv.append("--create-v2")
            if payload.get("force_v2"):
                argv.append("--force-v2")
        elif payload.get("v2_only"):
            argv.append("--v2-only")

    elif action == "rollback":
        if payload.get("v2_only"):
            argv.append("--v2-only")

    return argv


def inspect_project_status(path_str: str) -> Dict[str, Any]:
    """Returns live metadata about the selected path (exists, dags/v1/v2, backups)."""
    p = Path(path_str or ".").expanduser()
    try:
        resolved = p.resolve()
    except Exception:
        resolved = p

    exists = resolved.exists()
    is_dir = resolved.is_dir()
    dags_dirs = _find_dags_dirs(resolved) if is_dir else []
    v2_dirs = find_v2_dirs(str(resolved)) if is_dir else []

    backups = BackupManager(str(resolved)).list_backups() if exists else []
    v2_backups = [b for b in backups if BackupManager._is_v2_snapshot(b)]
    apply_backups = [b for b in backups if not BackupManager._is_v2_snapshot(b)]

    return {
        "resolved_path": str(resolved),
        "exists": exists,
        "is_dir": is_dir,
        "dags_count": len(dags_dirs),
        "v2_count": len(v2_dirs),
        "total_backups": len(backups),
        "apply_backups": len(apply_backups),
        "v2_backups": len(v2_backups),
    }


def execute_action(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Executes the requested CLI action in-process and captures stdout/stderr."""
    from .cli import main as cli_main

    argv = build_cli_argv(payload)
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    started = time.perf_counter()

    try:
        with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
            exit_code = cli_main(argv)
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
            out_dir = Path(str(payload.get("output_dir", ".") or ".")).expanduser().resolve()
            candidate = out_dir / "migration_report.html"
            if candidate.is_file():
                html_report_path = str(candidate)

    return {
        "exit_code": exit_code,
        "argv": argv,
        "command": "python3 migrate.py " + " ".join(argv),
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
  <title>Airflow 2 ➔ 3 Migrator — Interface</title>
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
      --danger: #dc2626;
      --success: #15803d;
      --warn: #b45309;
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
      max-width: 1100px;
      margin: 0 auto;
      padding: 24px 20px 48px;
    }}
    header {{
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      margin-bottom: 20px;
    }}
    header h1 {{
      margin: 0;
      font-size: 1.55rem;
    }}
    header p {{
      margin: 4px 0 0;
      color: var(--muted);
      font-size: 0.95rem;
    }}
    .card {{
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 18px 20px;
      margin-bottom: 16px;
    }}
    .card h2 {{
      margin: 0 0 12px;
      font-size: 1.05rem;
    }}
    .path-row {{
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
    }}
    input[type="text"], select {{
      flex: 1;
      min-width: 240px;
      padding: 10px 12px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: var(--surface-alt);
      color: var(--text);
      font-size: 0.95rem;
    }}
    button {{
      padding: 10px 16px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: var(--surface-alt);
      color: var(--text);
      font-weight: 600;
      cursor: pointer;
      font-size: 0.92rem;
    }}
    button:hover {{ filter: brightness(0.96); }}
    button.primary {{
      background: var(--primary);
      border-color: var(--primary);
      color: #fff;
    }}
    button.primary:hover {{ background: var(--primary-hover); }}
    button.danger {{
      background: var(--danger);
      border-color: var(--danger);
      color: #fff;
    }}
    button:disabled {{ opacity: 0.6; cursor: wait; }}
    .status-bar {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      margin-top: 12px;
      font-size: 0.85rem;
    }}
    .pill {{
      padding: 4px 10px;
      border-radius: 999px;
      background: var(--surface-alt);
      border: 1px solid var(--border);
      color: var(--muted);
    }}
    .pill.ok {{ color: var(--success); border-color: var(--success); }}
    .pill.warn {{ color: var(--warn); border-color: var(--warn); }}
    .pill.err {{ color: var(--danger); border-color: var(--danger); }}
    .action-select {{
      width: 100%;
      padding: 11px 14px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: var(--surface-alt);
      color: var(--text);
      font-size: 0.96rem;
      font-weight: 600;
    }}
    a.btn-link {{
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 6px 12px;
      border-radius: 8px;
      background: var(--primary);
      color: #fff;
      text-decoration: none;
      font-size: 0.86rem;
      font-weight: 600;
    }}
    a.btn-link:hover {{ background: var(--primary-hover); }}
    a.btn-link[hidden] {{ display: none; }}
    .output-actions {{
      display: flex;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
    }}
    .options-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(270px, 1fr));
      gap: 12px;
    }}
    .opt-group {{
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 12px 14px;
      background: var(--surface-alt);
    }}
    .opt-group legend {{
      font-weight: 700;
      font-size: 0.88rem;
      padding: 0 6px;
      color: var(--muted);
    }}
    .check-item {{
      display: flex;
      align-items: flex-start;
      gap: 10px;
      margin: 8px 0;
      cursor: pointer;
      font-size: 0.9rem;
    }}
    .check-item.disabled {{
      opacity: 0.45;
      cursor: not-allowed;
    }}
    .check-item input[type="checkbox"] {{
      margin-top: 3px;
      width: 16px;
      height: 16px;
    }}
    .field-row {{
      display: flex;
      flex-direction: column;
      gap: 4px;
      margin: 8px 0;
      font-size: 0.88rem;
    }}
    .cmd-box {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      background: var(--code-bg);
      color: var(--code-text);
      padding: 12px 14px;
      border-radius: 8px;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 0.88rem;
      overflow-x: auto;
    }}
    .run-row {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      flex-wrap: wrap;
      gap: 12px;
      margin-top: 14px;
    }}
    pre.console {{
      margin: 0;
      padding: 16px;
      border-radius: 8px;
      background: var(--code-bg);
      color: var(--code-text);
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 0.84rem;
      min-height: 200px;
      max-height: 520px;
      overflow: auto;
      white-space: pre-wrap;
      word-break: break-word;
    }}
    .output-header {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 10px;
      gap: 10px;
    }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>🚀 Airflow 2 ➔ Airflow 3 Migrator</h1>
        <p>Sélectionnez votre projet, combinez les options souhaitées et lancez vos actions en un clic.</p>
      </div>
    </header>

    <form id="migrator-form">
      <section class="card">
        <h2>1. Projet cible</h2>
        <div class="path-row">
          <input type="text" id="project-path" name="path" placeholder="/chemin/vers/votre/projet" required />
          <button type="button" id="browse-btn">📂 Parcourir…</button>
          <button type="button" id="refresh-status-btn">↻ Actualiser</button>
        </div>
        <div class="status-bar" id="status-bar"></div>
      </section>

      <section class="card">
        <h2>2. Action à exécuter</h2>
        <select id="action-select" name="action" class="action-select" aria-label="Action à exécuter">
          <option value="scan">🔍 Scan — Analyser le projet sans modifier les fichiers (Dry-run)</option>
          <option value="report">📄 Report — Générer les rapports (HTML / Markdown / JSON)</option>
          <option value="create-v2">📁 Create V2 — Dupliquer dags/**/v1 ➔ v2 et renommer les fichiers</option>
          <option value="apply">⚡ Apply — Appliquer les modifications de migration</option>
          <option value="rollback">↩️ Rollback — Restaurer les sauvegardes</option>
        </select>
      </section>

      <section class="card">
        <h2>3. Options &amp; combinaisons</h2>
        <div class="options-grid">
          <fieldset class="opt-group">
            <legend>Compatibilité &amp; Sauvegarde</legend>
            <label class="check-item" data-actions="scan report apply">
              <input type="checkbox" id="opt-dual-compat" />
              <span><strong>Mode rétrocompatible (--dual-compat)</strong><br/><small>Génère les blocs <code>if AIRFLOW_V_3_0_PLUS:</code></small></span>
            </label>
            <label class="check-item" data-actions="apply create-v2">
              <input type="checkbox" id="opt-backup" checked />
              <span><strong>Créer une sauvegarde (rollback)</strong><br/><small>Stockée dans <code>~/.airflow_migration_backups</code></small></span>
            </label>
          </fieldset>

          <fieldset class="opt-group">
            <legend>Gestion des versions v1 / v2</legend>
            <label class="check-item" data-actions="apply">
              <input type="checkbox" id="opt-create-v2" />
              <span><strong>Créer v2 avant migration (--create-v2)</strong><br/><small>Duplique v1 ➔ v2 puis migre uniquement v2</small></span>
            </label>
            <label class="check-item" data-actions="apply rollback">
              <input type="checkbox" id="opt-v2-only" />
              <span><strong>Cibler uniquement v2 (--v2-only)</strong><br/><small>Apply sans toucher v1 / Rollback v2 seul</small></span>
            </label>
            <label class="check-item" data-actions="create-v2 apply">
              <input type="checkbox" id="opt-force-v2" />
              <span><strong>Écraser v2 existant (--force / --force-v2)</strong><br/><small>Remplace un répertoire v2 déjà présent</small></span>
            </label>
            <label class="check-item" data-actions="create-v2">
              <input type="checkbox" id="opt-dry-run" />
              <span><strong>Simulation (--dry-run)</strong><br/><small>Prévisualise sans créer ni renommer</small></span>
            </label>
          </fieldset>

          <fieldset class="opt-group">
            <legend>Affichage &amp; Rapports</legend>
            <label class="check-item" data-actions="scan">
              <input type="checkbox" id="opt-no-diff" />
              <span><strong>Masquer les diffs (--no-diff)</strong><br/><small>Liste uniquement les anomalies</small></span>
            </label>
            <div class="field-row" data-actions="report">
              <label for="opt-report-format"><strong>Format du rapport</strong></label>
              <select id="opt-report-format">
                <option value="html">HTML interactif</option>
                <option value="md">Markdown</option>
                <option value="json">JSON</option>
                <option value="all">Tous (HTML + MD + JSON)</option>
              </select>
            </div>
            <div class="field-row" data-actions="report">
              <label for="opt-output-dir"><strong>Répertoire de sortie</strong></label>
              <input type="text" id="opt-output-dir" value="./reports" />
            </div>
          </fieldset>
        </div>

        <div style="margin-top: 16px;">
          <div class="cmd-box">
            <code id="cmd-preview">python3 migrate.py scan .</code>
            <button type="button" id="copy-cmd-btn">📋 Copier</button>
          </div>
          <div class="run-row">
            <span id="run-hint" style="color: var(--muted); font-size: 0.88rem;"></span>
            <button type="submit" class="primary" id="run-btn">▶ Lancer l'action</button>
          </div>
        </div>
      </section>
    </form>

    <section class="card">
      <div class="output-header">
        <h2 style="margin: 0;">4. Sortie d'exécution</h2>
        <div class="output-actions">
          <a id="open-report-link" class="btn-link" href="#" target="_blank" rel="noopener noreferrer" hidden>🌐 Ouvrir le rapport HTML</a>
          <span id="exec-badge" class="pill">En attente</span>
        </div>
      </div>
      <pre class="console" id="console-output" aria-live="polite">Prêt. Choisissez une action et cliquez sur « Lancer l'action ».</pre>
    </section>
  </div>

  <script>
    const initialPath = {escaped_initial};
    const pathInput = document.getElementById("project-path");
    const actionSelect = document.getElementById("action-select");
    const statusBar = document.getElementById("status-bar");
    const cmdPreview = document.getElementById("cmd-preview");
    const consoleOutput = document.getElementById("console-output");
    const execBadge = document.getElementById("exec-badge");
    const openReportLink = document.getElementById("open-report-link");
    const runBtn = document.getElementById("run-btn");
    const runHint = document.getElementById("run-hint");

    pathInput.value = initialPath;

    function getSelectedAction() {{
      return actionSelect.value || "scan";
    }}

    function collectPayload() {{
      return {{
        action: getSelectedAction(),
        path: pathInput.value.trim() || ".",
        dual_compat: document.getElementById("opt-dual-compat").checked,
        create_backup: document.getElementById("opt-backup").checked,
        create_v2: document.getElementById("opt-create-v2").checked,
        v2_only: document.getElementById("opt-v2-only").checked,
        force_v2: document.getElementById("opt-force-v2").checked,
        dry_run: document.getElementById("opt-dry-run").checked,
        no_diff: document.getElementById("opt-no-diff").checked,
        report_format: document.getElementById("opt-report-format").value,
        output_dir: document.getElementById("opt-output-dir").value.trim() || ".",
      }};
    }}

    function buildCommandText(p) {{
      const parts = ["python3", "migrate.py", p.action, p.path];
      if (p.action === "scan") {{
        if (p.no_diff) parts.push("--no-diff");
        if (p.dual_compat) parts.push("--dual-compat");
      }} else if (p.action === "report") {{
        parts.push("--format", p.report_format, "--output-dir", p.output_dir);
        if (p.dual_compat) parts.push("--dual-compat");
      }} else if (p.action === "create-v2") {{
        if (p.dry_run) parts.push("--dry-run");
        if (p.force_v2) parts.push("--force");
        if (!p.create_backup) parts.push("--no-backup");
      }} else if (p.action === "apply") {{
        if (p.dual_compat) parts.push("--dual-compat");
        if (!p.create_backup) parts.push("--no-backup");
        if (p.create_v2) {{
          parts.push("--create-v2");
          if (p.force_v2) parts.push("--force-v2");
        }} else if (p.v2_only) {{
          parts.push("--v2-only");
        }}
      }} else if (p.action === "rollback") {{
        if (p.v2_only) parts.push("--v2-only");
      }}
      return parts.join(" ");
    }}

    function updateUiState() {{
      const action = getSelectedAction();
      const createV2Cb = document.getElementById("opt-create-v2");
      const v2OnlyCb = document.getElementById("opt-v2-only");

      // Prevent mutually exclusive --create-v2 and --v2-only on apply
      if (action === "apply" && createV2Cb.checked && v2OnlyCb.checked) {{
        v2OnlyCb.checked = false;
      }}

      document.querySelectorAll("[data-actions]").forEach((el) => {{
        const allowed = el.getAttribute("data-actions").split(" ");
        let enabled = allowed.includes(action);
        if (el.contains(document.getElementById("opt-force-v2")) && action === "apply" && !createV2Cb.checked) {{
          enabled = false;
        }}
        el.classList.toggle("disabled", !enabled);
        el.querySelectorAll("input, select").forEach((inp) => {{
          inp.disabled = !enabled;
        }});
      }});

      const payload = collectPayload();
      cmdPreview.textContent = buildCommandText(payload);

      if (action === "rollback") {{
        runBtn.className = "danger";
        runBtn.textContent = "↩️ Lancer le rollback";
        runHint.textContent = payload.v2_only
          ? "Annulera uniquement les répertoires v2 créés."
          : "Restaurera toutes les sauvegardes en attente pour ce projet.";
      }} else if (action === "apply") {{
        runBtn.className = "primary";
        runBtn.textContent = "⚡ Appliquer la migration";
        runHint.textContent = payload.create_backup
          ? "Une sauvegarde de sécurité sera créée dans ~/.airflow_migration_backups."
          : "Attention : sauvegarde désactivée (--no-backup).";
      }} else {{
        runBtn.className = "primary";
        runBtn.textContent = "▶ Lancer l'action";
        runHint.textContent = "";
      }}
    }}

    function renderStatus(st) {{
      statusBar.replaceChildren();
      const addPill = (text, cls = "") => {{
        const span = document.createElement("span");
        span.className = "pill" + (cls ? " " + cls : "");
        span.textContent = text;
        statusBar.appendChild(span);
      }};
      if (!st.exists) {{
        addPill("❌ Chemin introuvable", "err");
        return;
      }}
      addPill("✓ Chemin valide", "ok");
      addPill(`dags: ${{st.dags_count}}`);
      addPill(`v2 existants: ${{st.v2_count}}`);
      if (st.total_backups > 0) {{
        addPill(
          `📦 Sauvegardes: ${{st.total_backups}} (apply: ${{st.apply_backups}}, v2: ${{st.v2_backups}})`,
          "warn"
        );
      }} else {{
        addPill("Aucune sauvegarde en attente");
      }}
    }}

    async function refreshStatus() {{
      const p = encodeURIComponent(pathInput.value.trim() || ".");
      try {{
        const res = await fetch(`/api/status?path=${{p}}`);
        if (res.ok) renderStatus(await res.json());
      }} catch (_) {{}}
    }}

    document.getElementById("migrator-form").addEventListener("change", (e) => {{
      if (e.target.id === "opt-v2-only" && e.target.checked) {{
        document.getElementById("opt-create-v2").checked = false;
      }}
      updateUiState();
    }});
    pathInput.addEventListener("input", updateUiState);
    pathInput.addEventListener("change", refreshStatus);
    document.getElementById("refresh-status-btn").addEventListener("click", refreshStatus);

    document.getElementById("browse-btn").addEventListener("click", async () => {{
      try {{
        const res = await fetch("/api/browse", {{ method: "POST" }});
        const data = await res.json();
        if (data.path) {{
          pathInput.value = data.path;
          updateUiState();
          refreshStatus();
        }}
      }} catch (_) {{}}
    }});

    document.getElementById("copy-cmd-btn").addEventListener("click", async () => {{
      try {{
        await navigator.clipboard.writeText(cmdPreview.textContent);
        const btn = document.getElementById("copy-cmd-btn");
        btn.textContent = "✓ Copié";
        setTimeout(() => (btn.textContent = "📋 Copier"), 1500);
      }} catch (_) {{}}
    }});

    document.getElementById("migrator-form").addEventListener("submit", async (e) => {{
      e.preventDefault();
      const payload = collectPayload();
      runBtn.disabled = true;
      openReportLink.hidden = true;
      execBadge.className = "pill warn";
      execBadge.textContent = "Exécution en cours…";
      consoleOutput.textContent = `$ ${{buildCommandText(payload)}}\n\nExécution en cours…`;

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
        }} else {{
          openReportLink.hidden = true;
        }}
        const ok = data.exit_code === 0;
        execBadge.className = ok ? "pill ok" : "pill err";
        execBadge.textContent = `${{ok ? "Succès" : "Code retour " + data.exit_code}} (${{data.elapsed_ms}} ms)`;
        consoleOutput.textContent = `$ ${{data.command}}\n\n${{data.output || "(Aucune sortie)"}}`;
      }} catch (err) {{
        execBadge.className = "pill err";
        execBadge.textContent = "Erreur réseau";
        consoleOutput.textContent = String(err);
      }} finally {{
        runBtn.disabled = false;
      }}
    }});

    updateUiState();
    refreshStatus();
  </script>
</body>
</html>
"""


def _make_handler(initial_path: str):
    html_bytes = _render_html(initial_path).encode("utf-8")

    class MigratorGUIHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            # Silence default HTTP access logs in terminal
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
                    self._send_json({"exit_code": 1, "output": f"Erreur : {exc}", "elapsed_ms": 0}, HTTPStatus.BAD_REQUEST)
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
