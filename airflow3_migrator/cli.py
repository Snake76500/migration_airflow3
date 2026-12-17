"""
Command Line Interface (CLI) for Airflow 3 Migration Tool.
"""

import argparse
import sys
from pathlib import Path
from typing import Optional

from .backup import BackupManager
from .compat_cleaner import clean_dual_compat_project, CleanCompatResult
from .engine import MigrationEngine
from .gui import launch_gui
from .reporter import MigrationReporter
from .v2_creator import create_v2_from_v1, find_v1_dirs, find_v2_dirs, V2CreationResult


def create_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="airflow3-migrate",
        description="🚀 Outil complet d'analyse, de rapport et de migration d'Airflow 2 vers Airflow 3.",
    )

    subparsers = parser.add_subparsers(dest="command", help="Commandes disponibles")

    # Command: scan (dry run analysis)
    scan_parser = subparsers.add_parser("scan", help="Analyser le projet sans modifier les fichiers (Dry-run)")
    scan_parser.add_argument("path", nargs="?", default=".", help="Chemin du projet ou fichier à analyser (défaut: .)")
    scan_parser.add_argument("--no-diff", action="store_true", help="Masquer le diff de code dans la console")
    scan_parser.add_argument("--no-color", action="store_true", help="Désactiver les couleurs ANSI")
    scan_parser.add_argument(
        "--dual-compat",
        dest="dual_compat",
        action="store_true",
        default=False,
        help="Active le mode bi-compatible Airflow 2 et Airflow 3 avec bloc 'if AIRFLOW_V_3_0_PLUS:'",
    )
    scan_parser.add_argument(
        "--no-dual-compat",
        "--pure-v3",
        dest="dual_compat",
        action="store_false",
        help="Désactiver le mode bi-compatible (migration directe vers Airflow 3 pur, comportement par défaut)",
    )

    # Command: report (generate report files)
    report_parser = subparsers.add_parser("report", help="Générer un rapport complet (HTML, Markdown, JSON)")
    report_parser.add_argument("path", nargs="?", default=".", help="Chemin du projet ou fichier (défaut: .)")
    report_parser.add_argument(
        "--format",
        choices=["html", "md", "json", "all"],
        default="html",
        help="Format du rapport à générer (défaut: html)",
    )
    report_parser.add_argument(
        "--output-dir",
        default=".",
        help="Répertoire de sortie pour enregistrer les rapports (défaut: .)",
    )
    report_parser.add_argument(
        "--dual-compat",
        dest="dual_compat",
        action="store_true",
        default=False,
        help="Active le mode bi-compatible Airflow 2 et Airflow 3 avec bloc 'if AIRFLOW_V_3_0_PLUS:'",
    )
    report_parser.add_argument(
        "--no-dual-compat",
        "--pure-v3",
        dest="dual_compat",
        action="store_false",
        help="Désactiver le mode bi-compatible (migration directe vers Airflow 3 pur, comportement par défaut)",
    )

    # Command: apply (apply fixes)
    apply_parser = subparsers.add_parser("apply", help="Appliquer les modifications automatiques au code")
    apply_parser.add_argument("path", nargs="?", default=".", help="Chemin du projet à modifier (défaut: .)")
    apply_parser.add_argument("--no-backup", action="store_true", help="Ne pas créer de sauvegarde avant modification")
    apply_parser.add_argument("--interactive", action="store_true", help="Demander confirmation avant d'appliquer")
    apply_parser.add_argument(
        "--dual-compat",
        dest="dual_compat",
        action="store_true",
        default=False,
        help="Appliquer en mode bi-compatible Airflow 2 et Airflow 3",
    )
    apply_parser.add_argument(
        "--no-dual-compat",
        "--pure-v3",
        dest="dual_compat",
        action="store_false",
        help="Désactiver le mode bi-compatible (migration directe vers Airflow 3 pur, comportement par défaut)",
    )
    apply_parser.add_argument(
        "--create-v2",
        action="store_true",
        default=False,
        help="Dupliquer les répertoires 'v1' du dossier 'dags' vers 'v2' (en renommant les fichiers v1 -> v2) puis migrer uniquement les nouveaux répertoires 'v2'",
    )
    apply_parser.add_argument(
        "--force-v2",
        action="store_true",
        default=False,
        help="Écraser un répertoire 'v2' existant lors de l'utilisation de --create-v2",
    )
    apply_parser.add_argument(
        "--v1-only",
        "--only-v1",
        dest="v1_only",
        action="store_true",
        default=False,
        help="Appliquer les modifications uniquement sur les répertoires 'v1' dans 'dags' sans toucher à 'v2'",
    )
    apply_parser.add_argument(
        "--v2-only",
        "--only-v2",
        dest="v2_only",
        action="store_true",
        default=False,
        help="Appliquer les modifications uniquement sur les répertoires 'v2' existants dans 'dags' sans toucher à 'v1'",
    )
    apply_parser.add_argument(
        "--exclude-v1",
        action="store_true",
        default=False,
        help="Appliquer sur tout le projet (v2 + fichiers hors v1/v2) en ignorant uniquement les répertoires 'v1' dans 'dags'",
    )
    apply_parser.add_argument(
        "--exclude-v2",
        action="store_true",
        default=False,
        help="Appliquer sur tout le projet (v1 + fichiers hors v1/v2) en ignorant uniquement les répertoires 'v2' dans 'dags'",
    )
    apply_parser.add_argument(
        "--clean-compat",
        action="store_true",
        default=False,
        help="Supprimer également les blocs de rétrocompatibilité Airflow 2/3 (AIRFLOW_V_3_0_PLUS) après application",
    )

    # Command: clean-compat (strip Airflow 2/3 dual-compat code -> pure Airflow 3)
    clean_parser = subparsers.add_parser(
        "clean-compat",
        help="Supprimer le code de rétrocompatibilité Airflow 2/3 (AIRFLOW_V_3_0_PLUS) pour ne garder que du code pur Airflow 3",
    )
    clean_parser.add_argument("path", nargs="?", default=".", help="Chemin du projet (défaut: .)")
    clean_parser.add_argument("--dry-run", action="store_true", help="Simuler sans modifier les fichiers")
    clean_parser.add_argument("--no-backup", action="store_true", help="Ne pas créer de sauvegarde avant nettoyage")
    clean_parser.add_argument(
        "--exclude-v1",
        action="store_true",
        default=False,
        help="Ignorer les répertoires 'v1' dans 'dags'",
    )
    clean_parser.add_argument(
        "--exclude-v2",
        action="store_true",
        default=False,
        help="Ignorer les répertoires 'v2' dans 'dags'",
    )

    # Command: create-v2 (duplicate dags/**/v1 -> dags/**/v2 and rename files)
    create_v2_parser = subparsers.add_parser(
        "create-v2",
        help="Dupliquer les répertoires 'v1' dans 'dags' vers 'v2' et renommer les fichiers (v1 -> v2)",
    )
    create_v2_parser.add_argument("path", nargs="?", default=".", help="Chemin du projet ou du répertoire dags (défaut: .)")
    create_v2_parser.add_argument("--dry-run", action="store_true", help="Simuler sans créer ni renommer de fichiers")
    create_v2_parser.add_argument("--force", action="store_true", help="Écraser les répertoires 'v2' existants")
    create_v2_parser.add_argument("--no-backup", action="store_true", help="Ne pas créer de sauvegarde pour le rollback")

    # Command: rollback (restore previous backup)
    rollback_parser = subparsers.add_parser("rollback", help="Restaurer la dernière sauvegarde de sécurité")
    rollback_parser.add_argument("path", nargs="?", default=".", help="Chemin du projet (défaut: .)")
    rollback_parser.add_argument(
        "--v2-only",
        "--only-v2",
        dest="only_v2",
        action="store_true",
        default=False,
        help="Annuler uniquement la création des répertoires v2 (conserve les sauvegardes d'apply)",
    )

    # Command: check (CI/CD mode)
    check_parser = subparsers.add_parser("check", help="Vérifier la conformité Airflow 3 (code retour > 0 si anomalie)")
    check_parser.add_argument("path", nargs="?", default=".", help="Chemin du projet (défaut: .)")
    check_parser.add_argument(
        "--dual-compat",
        dest="dual_compat",
        action="store_true",
        default=False,
        help="Vérifier en mode bi-compatible Airflow 2 et Airflow 3",
    )
    check_parser.add_argument(
        "--no-dual-compat",
        "--pure-v3",
        dest="dual_compat",
        action="store_false",
        help="Vérifier en mode Airflow 3 pur (comportement par défaut)",
    )

    # Command: gui (local web interface)
    gui_parser = subparsers.add_parser(
        "gui",
        help="Lancer l'interface graphique web locale pour sélectionner les options et exécuter les actions",
    )
    gui_parser.add_argument("path", nargs="?", default=".", help="Chemin initial du projet (défaut: .)")
    gui_parser.add_argument("--port", type=int, default=8765, help="Port HTTP local (défaut: 8765)")
    gui_parser.add_argument("--no-browser", action="store_true", help="Ne pas ouvrir automatiquement le navigateur")

    return parser


def handle_scan(args: argparse.Namespace) -> int:
    dual_compat = getattr(args, "dual_compat", False)
    engine = MigrationEngine(args.path, dual_compat=dual_compat)
    summary = engine.analyze()
    reporter = MigrationReporter(summary)
    reporter.print_console_summary(show_diffs=not args.no_diff, use_color=not args.no_color)
    return 0


def handle_report(args: argparse.Namespace) -> int:
    dual_compat = getattr(args, "dual_compat", False)
    engine = MigrationEngine(args.path, dual_compat=dual_compat)
    summary = engine.analyze()
    reporter = MigrationReporter(summary)
    out_dir = Path(args.output_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)


    generated = []

    if args.format in ("html", "all"):
        html_file = out_dir / "migration_report.html"
        with open(html_file, "w", encoding="utf-8") as f:
            f.write(reporter.generate_html())
        generated.append(str(html_file))

    if args.format in ("md", "all"):
        md_file = out_dir / "migration_report.md"
        with open(md_file, "w", encoding="utf-8") as f:
            f.write(reporter.generate_markdown())
        generated.append(str(md_file))

    if args.format in ("json", "all"):
        json_file = out_dir / "migration_report.json"
        with open(json_file, "w", encoding="utf-8") as f:
            f.write(reporter.generate_json())
        generated.append(str(json_file))

    # Also display brief summary in console
    reporter.print_console_summary(show_diffs=False)

    print("\n📄 Rapports générés avec succès :")
    for p in generated:
        print(f"  • {p}")
    print()
    return 0


def _print_v2_result(result: V2CreationResult, dry_run: bool = False) -> None:
    prefix = "[DRY-RUN] " if dry_run else ""
    if not result.dags_dirs_scanned:
        print(f"⚠️  {prefix}Aucun répertoire 'dags' trouvé.")
        return

    if not result.created_dirs and not result.skipped_dirs:
        print(f"ℹ️  {prefix}Aucun répertoire 'v1' trouvé dans : {', '.join(str(d) for d in result.dags_dirs_scanned)}")
        return

    for src, dst in result.created_dirs:
        print(f"📁 {prefix}Duplication : {src} ➔ {dst}")

    for old_f, new_f in result.renamed_files:
        print(f"   ✏️  {prefix}Renommage : {old_f.name} ➔ {new_f.name}")

    for src, dst in result.skipped_dirs:
        print(f"⏭️  {prefix}Ignoré (existe déjà, utilisez --force pour écraser) : {dst}")

    print(
        f"\n✅ {prefix}{len(result.created_dirs)} répertoire(s) v2 créé(s), "
        f"{len(result.renamed_files)} fichier(s) renommé(s)."
    )
    if not dry_run and result.backup_path:
        print(f"📦 Sauvegarde créée dans : {result.backup_path}")
        print("   (Pour annuler à tout moment : python migrate.py rollback)")


def _print_clean_compat_result(result: CleanCompatResult, dry_run: bool = False) -> None:
    prefix = "[DRY-RUN] " if dry_run else ""
    if not result.files_modified:
        print(f"✓ {prefix}Aucun code de rétrocompatibilité Airflow 2/3 à nettoyer ({result.files_scanned} fichier(s) scanné(s)).")
        return

    for fpath in result.files_modified:
        print(f"🧹 {prefix}Nettoyé : {fpath}")

    print(
        f"\n✅ {prefix}{len(result.files_modified)} fichier(s) nettoyé(s) "
        f"({result.total_changes} bloc(s)/expression(s) de rétrocompatibilité supprimé(s))."
    )
    if not dry_run and result.backup_path:
        print(f"📦 Sauvegarde créée dans : {result.backup_path}")
        print("   (Pour annuler à tout moment : python migrate.py rollback)")


def handle_clean_compat(args: argparse.Namespace) -> int:
    exclude_paths = set()
    if getattr(args, "exclude_v1", False):
        exclude_paths.update(find_v1_dirs(args.path))
    if getattr(args, "exclude_v2", False):
        exclude_paths.update(find_v2_dirs(args.path))

    result = clean_dual_compat_project(
        args.path,
        dry_run=getattr(args, "dry_run", False),
        create_backup=not getattr(args, "no_backup", False),
        exclude_paths=exclude_paths or None,
    )
    _print_clean_compat_result(result, dry_run=getattr(args, "dry_run", False))
    return 0


def handle_create_v2(args: argparse.Namespace) -> int:
    result = create_v2_from_v1(
        args.path,
        dry_run=args.dry_run,
        force=args.force,
        create_backup=not getattr(args, "no_backup", False),
    )
    _print_v2_result(result, dry_run=args.dry_run)
    return 0


def handle_apply(args: argparse.Namespace) -> int:
    dual_compat = getattr(args, "dual_compat", False)
    using_create_v2 = getattr(args, "create_v2", False)
    using_v1_only = getattr(args, "v1_only", False)
    using_v2_only = getattr(args, "v2_only", False)
    using_exclude_v1 = getattr(args, "exclude_v1", False)
    using_exclude_v2 = getattr(args, "exclude_v2", False)

    # Mode: create-v2 + exclude-v1 -> create v2 from v1, then migrate v2 AND all non-v1 files
    if using_create_v2 and using_exclude_v1:
        v2_result = create_v2_from_v1(
            args.path,
            dry_run=False,
            force=getattr(args, "force_v2", False),
            create_backup=not args.no_backup,
        )
        _print_v2_result(v2_result, dry_run=False)
        exclude_paths = set(find_v1_dirs(args.path))
        engine = MigrationEngine(args.path, dual_compat=dual_compat, exclude_paths=exclude_paths)
        summary = engine.analyze()
        files_to_modify = [p for p in summary.plans if p.has_changes]
        if not files_to_modify:
            print("✓ Aucune modification automatique requise ou applicable hors v1.")
            return 0

        reporter = MigrationReporter(summary)
        reporter.print_console_summary(show_diffs=True)

        if args.interactive:
            confirm = input(
                f"\n❓ Souhaitez-vous appliquer ces modifications à {len(files_to_modify)} fichier(s) ? [O/n] : "
            )
            if confirm.strip().lower() not in ("o", "oui", "y", "yes", ""):
                print("Modification annulée par l'utilisateur.")
                return 0

        apply_summary = engine.apply(create_backup=not args.no_backup)
        print(f"\n✅ {apply_summary.files_modified} fichier(s) mis à jour avec succès (v2 + hors v1) pour Airflow 3 !")
        if apply_summary.backup_path:
            print(f"📦 Sauvegarde créée dans : {apply_summary.backup_path}")
            print("   (Pour annuler à tout moment : python migrate.py rollback)")
        print()
        return 0

    # Mode: exclude-v1 and/or exclude-v2 on the whole project
    if (using_exclude_v1 or using_exclude_v2) and not using_create_v2:
        exclude_paths = set()
        if using_exclude_v1:
            exclude_paths.update(find_v1_dirs(args.path))
        if using_exclude_v2:
            exclude_paths.update(find_v2_dirs(args.path))

        engine = MigrationEngine(args.path, dual_compat=dual_compat, exclude_paths=exclude_paths)
        summary = engine.analyze()
        files_to_modify = [p for p in summary.plans if p.has_changes]
        if not files_to_modify:
            print("✓ Aucune modification automatique requise ou applicable.")
            return 0

        reporter = MigrationReporter(summary)
        reporter.print_console_summary(show_diffs=True)

        if args.interactive:
            confirm = input(
                f"\n❓ Souhaitez-vous appliquer ces modifications à {len(files_to_modify)} fichier(s) ? [O/n] : "
            )
            if confirm.strip().lower() not in ("o", "oui", "y", "yes", ""):
                print("Modification annulée par l'utilisateur.")
                return 0

        apply_summary = engine.apply(create_backup=not args.no_backup)
        print(f"\n✅ {apply_summary.files_modified} fichier(s) mis à jour avec succès pour Airflow 3 !")
        if apply_summary.backup_path:
            print(f"📦 Sauvegarde créée dans : {apply_summary.backup_path}")
            print("   (Pour annuler à tout moment : python migrate.py rollback)")
        print()
        return 0

    if using_create_v2:
        v2_result = create_v2_from_v1(
            args.path,
            dry_run=False,
            force=getattr(args, "force_v2", False),
            create_backup=not args.no_backup,
        )
        _print_v2_result(v2_result, dry_run=False)
        target_paths = [str(dst) for _, dst in v2_result.created_dirs]
        if not target_paths:
            print("ℹ️  Aucun nouveau répertoire v2 à migrer.")
            return 0
    elif using_v1_only and using_v2_only:
        combined_dirs = find_v1_dirs(args.path) + find_v2_dirs(args.path)
        if not combined_dirs:
            print("ℹ️  Aucun répertoire 'v1' ou 'v2' trouvé dans 'dags'.")
            return 0
        target_paths = [str(d) for d in combined_dirs]
    elif using_v1_only:
        v1_dirs = find_v1_dirs(args.path)
        if not v1_dirs:
            print("ℹ️  Aucun répertoire 'v1' trouvé dans 'dags'.")
            return 0
        target_paths = [str(d) for d in v1_dirs]
    elif using_v2_only:
        v2_dirs = find_v2_dirs(args.path)
        if not v2_dirs:
            print("ℹ️  Aucun répertoire 'v2' trouvé dans 'dags'. Utilisez --create-v2 ou 'create-v2' pour les créer.")
            return 0
        target_paths = [str(d) for d in v2_dirs]
    else:
        target_paths = [args.path]

    if (using_v1_only or using_v2_only) and not using_create_v2:
        engines_to_apply = []
        all_files_to_backup = []
        if using_v1_only and using_v2_only:
            version_label = "v1 et v2"
        elif using_v1_only:
            version_label = "v1"
        else:
            version_label = "v2"

        for target_path in target_paths:
            engine = MigrationEngine(target_path, dual_compat=dual_compat)
            summary = engine.analyze()
            files_to_modify = [p for p in summary.plans if p.has_changes]

            if not files_to_modify:
                print(f"✓ Aucune modification automatique requise ou applicable pour {target_path}.")
                continue

            reporter = MigrationReporter(summary)
            reporter.print_console_summary(show_diffs=True)

            if args.interactive:
                confirm = input(
                    f"\n❓ Souhaitez-vous appliquer ces modifications à {len(files_to_modify)} fichier(s) ? [O/n] : "
                )
                if confirm.strip().lower() not in ("o", "oui", "y", "yes", ""):
                    print("Modification annulée par l'utilisateur.")
                    continue

            engines_to_apply.append(engine)
            all_files_to_backup.extend(p.file_path for p in files_to_modify)

        if not engines_to_apply:
            return 0

        backup_path = None
        if not args.no_backup and all_files_to_backup:
            backup_path = BackupManager(args.path).create_backup(all_files_to_backup, backup_type="apply")

        total_modified = 0
        for engine in engines_to_apply:
            apply_summary = engine.apply(create_backup=False)
            total_modified += apply_summary.files_modified

        print(f"\n✅ {total_modified} fichier(s) mis à jour avec succès dans {version_label} pour Airflow 3 !")
        if backup_path:
            print(f"📦 Sauvegarde créée dans : {backup_path}")
            print("   (Pour annuler à tout moment : python migrate.py rollback)")
        print()
        return 0

    total_modified = 0
    for target_path in target_paths:
        engine = MigrationEngine(target_path, dual_compat=dual_compat)

        # First analyze to show what will be changed
        summary = engine.analyze()
        files_to_modify = [p for p in summary.plans if p.has_changes]

        if not files_to_modify:
            print(f"✓ Aucune modification automatique requise ou applicable pour {target_path}.")
            continue

        reporter = MigrationReporter(summary)
        reporter.print_console_summary(show_diffs=True)

        if args.interactive:
            confirm = input(
                f"\n❓ Souhaitez-vous appliquer ces modifications à {len(files_to_modify)} fichier(s) ? [O/n] : "
            )
            if confirm.strip().lower() not in ("o", "oui", "y", "yes", ""):
                print("Modification annulée par l'utilisateur.")
                continue

        # When --create-v2 is active, the root backup already tracks the created v2 dirs
        apply_summary = engine.apply(create_backup=(not args.no_backup and not using_create_v2))
        total_modified += apply_summary.files_modified
        print(f"\n✅ {apply_summary.files_modified} fichier(s) mis à jour avec succès pour Airflow 3 !")
        if apply_summary.backup_path:
            print(f"📦 Sauvegarde créée dans : {apply_summary.backup_path}")
            print("   (Pour annuler à tout moment : python migrate.py rollback)")
        print()

    return 0


def handle_rollback(args: argparse.Namespace) -> int:
    only_v2 = getattr(args, "only_v2", False)
    engine = MigrationEngine(args.path)
    restored = engine.rollback(only_v2=only_v2)
    if restored is None:
        if only_v2:
            print("❌ Aucune sauvegarde de création v2 trouvée à annuler.")
        else:
            print("❌ Aucune sauvegarde trouvée à restaurer.")
        return 1
    if only_v2:
        print(f"✅ Rollback v2 effectué avec succès : {restored} élément(s) v2 annulé(s) et sauvegarde v2 supprimée.")
    else:
        print(f"✅ Restauration effectuée avec succès : {restored} fichier(s) restaurés et sauvegarde supprimée.")
    return 0


def handle_check(args: argparse.Namespace) -> int:
    dual_compat = getattr(args, "dual_compat", False)
    engine = MigrationEngine(args.path, dual_compat=dual_compat)

    summary = engine.analyze()
    reporter = MigrationReporter(summary)
    reporter.print_console_summary(show_diffs=False)


    if summary.critical_issues > 0 or summary.warning_issues > 0:
        print(f"❌ Échec de la vérification : {summary.total_issues} anomalie(s) détectée(s).")
        return 1

    print("✅ Vérification réussie : Projet 100% compatible Airflow 3 !")
    return 0


def main(argv=None) -> int:
    parser = create_parser()
    args = parser.parse_args(argv)

    if not args.command:
        parser.print_help()
        return 0

    if args.command == "scan":
        return handle_scan(args)
    elif args.command == "report":
        return handle_report(args)
    elif args.command == "apply":
        rc = handle_apply(args)
        if rc == 0 and getattr(args, "clean_compat", False):
            return handle_clean_compat(args)
        return rc
    elif args.command == "clean-compat":
        return handle_clean_compat(args)
    elif args.command == "create-v2":
        return handle_create_v2(args)
    elif args.command == "rollback":
        return handle_rollback(args)
    elif args.command == "check":
        return handle_check(args)
    elif args.command == "gui":
        return launch_gui(initial_path=args.path, port=args.port, open_browser=not args.no_browser)

    return 0


if __name__ == "__main__":
    sys.exit(main())
