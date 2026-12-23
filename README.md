# 🚀 Airflow 2 ➔ Airflow 3 Migrator

> 🇬🇧 [English](#-english) | 🇫🇷 [Français](#-français)

---

## 🇬🇧 English

A comprehensive Python tool designed to scan an entire Apache Airflow project, detect all **Airflow 3** incompatibilities, generate detailed reports (Console, interactive HTML, Markdown, JSON), and **automatically apply code migrations with safe backups and instant rollback**.

### 📋 Table of Contents (English)
1. [Key Features](#-key-features)
2. [Supported Migration Rules](#-supported-migration-rules)
3. [Installation](#-installation)
4. [Usage Guide](#-usage-guide)
   - [1. Scan a Project (Dry-run)](#1-scan-a-project-dry-run)
   - [2. Generate Reports (HTML, MD, JSON)](#2-generate-reports)
   - [3. Apply Modifications & v1/v2 Management](#3-apply-modifications)
   - [4. Clean Dual-Compatibility Code (Pure Airflow 3)](#4-clean-dual-compatibility-code-pure-airflow-3)
   - [5. Restore a Backup (Rollback)](#5-restore-a-backup-rollback)
   - [6. CI/CD Integration (Check)](#6-cicd-integration-check)
   - [7. Local Web GUI](#7-local-web-gui)
5. [Project Structure](#-project-structure)
6. [Tests & Validation](#-tests--validation)

---

### 🌟 Key Features

- **Smart Recursive Scan**: Detects DAGs, Python modules, configuration files (`airflow.cfg`), environment files (`.env`, `docker-compose.yml`), and dependencies (`requirements.txt`, `pyproject.toml`).
- **AST + Contextual Regex Analysis**: Preserves comments, formatting, indentation, and docstrings without corrupting code.
- **Live Unified Diff**: Instant colorized before/after (`+`/`-`) diff preview in the terminal.
- **Multi-Format Reports**:
  - **ANSI Console**: Immediate summary with visual indicators and severity counters.
  - **Interactive HTML**: Modern dashboard with metric cards, collapsible tables, and syntax diffs.
  - **Markdown & JSON**: Ideal for GitHub/GitLab pull requests and automation.
- **Safety & Rollback**: Automatically creates timestamped snapshots in your home directory (`~/.airflow_migration_backups/`) before writing to disk—never polluting your project's Git repository. One-command rollback with automatic backup cleanup.
- **Zero Required Dependencies**: Built entirely on the Python 3.9+ standard library (runs immediately on any machine or container without installing external packages).

---

### 🧩 Supported Migration Rules

| Rule ID | Category | Description & Airflow 3 Behavior | Auto-fix |
| :--- | :--- | :--- | :---: |
| **`AIR302`** | Imports & Providers | Redirects standard operators (`BashOperator`, `PythonOperator`, etc.) to `apache-airflow-providers-standard`. | ✅ Yes |
| **`AIR301_DUMMY`** | Operators | Replaces `DummyOperator` with `EmptyOperator`. | ✅ Yes |
| **`AIR301_PROVIDE_CTX`** | Operators | Removes the deprecated `provide_context=True` argument in `PythonOperator`. | ✅ Yes |
| **`AIR304`** | DAGs | Replaces `schedule_interval=` with `schedule=` in `DAG(...)` and `@dag(...)`. | ✅ Yes |
| **`AIR305`** | Variables / Jinja | Replaces `execution_date` with `logical_date` and `next/prev_execution_date` with `data_interval_end/start` (Python + Jinja `{{ ... }}`). | ✅ Yes |
| **`AIR306`** | Datasets / Assets | Migrates `Dataset(...)` to `Asset(...)` (`airflow.sdk`). | ✅ Yes |
| **`AIR308_CFG`** | Configuration | Replaces `SequentialExecutor` with `LocalExecutor`, safely removes `enable_xcom_pickling`. | ✅ Yes |
| **`AIR309`** | Dependencies | Upgrades `apache-airflow~=3.1.0` and adds `apache-airflow-providers-standard>=1.0.0` in `requirements.txt`. | ✅ Yes |
| **`AIR310_PRODUCT_ACTION`** | Decorator | Migrates `@product_action` with dynamic `action_id` (`Path(__file__).stem`) and adds required imports. | ✅ Yes |
| **`SQLA20`** | SQLAlchemy 2.0 | Migrates to SQLAlchemy 2.0 (`execute(text(...))`, `from sqlalchemy.orm import declarative_base`, flags `Engine.execute()`). | ✅ Yes |
| **`AIR301_SUBDAG`** | Architecture | Flags `SubDagOperator` (removed in Airflow 3) with a migration guide to `TaskGroup`. | 🛠️ Manual |
| **`AIR307`** | Task Execution API | Flags direct access to Airflow's internal metadata DB (`provide_session`, `session.query(DagRun)`). Private/business DB access remains allowed. | 🛠️ Manual |

---

### 📥 Installation

```bash
# Clone or enter the project directory
cd migration_airflow3

# Option 1: Direct usage (no package installation required)
python3 migrate.py --help

# Option 2: Install into your Python environment
pip install .
```

---

### 💡 Usage Guide

#### 1. Scan a Project (Dry-run)
Analyzes your files without modifying anything and displays issues and diffs in the terminal:
```bash
python3 migrate.py scan /path/to/your/project
```

Useful options:
- `--dual-compat`: Preview in Airflow 2 & 3 dual-compatibility mode.
- `--no-diff`: Show only the issue list without diff blocks.
- `--no-color`: Disable ANSI colors for raw logs.

---

#### 2. Generate Reports
Generates detailed audit reports in the output directory of your choice:
```bash
# Generate the interactive HTML report
python3 migrate.py report /path/to/your/project --format html --output-dir ./reports

# Generate all formats (HTML, Markdown, JSON)
python3 migrate.py report /path/to/your/project --format all --output-dir ./reports
```

Open `reports/migration_report.html` directly in your browser for a full interactive audit.

---

#### 3. Apply Modifications
Automatically applies code fixes across your project with an automatic safety backup:
```bash
python3 migrate.py apply /path/to/your/project
```

Useful options:
- `--dual-compat`: **Enables Airflow 2 & 3 dual-compatibility mode**. Generates `if AIRFLOW_V_3_0_PLUS:` import blocks and adapts `schedule` and `execution_date`/`logical_date` to run on both versions simultaneously.
- `--create-v2`: Scans `dags/`, duplicates each `v1` directory into a sibling `v2` directory (including its full tree), renames files containing `v1` to `v2` inside `v2`, and applies the migration only on the new `v2` directories (leaving `v1` untouched). Use `--force-v2` to overwrite existing `v2` directories.
- `--exclude-v1`: Applies modifications across the whole project (including `v2` and files outside `v1`/`v2`) while ignoring only `v1` directories. Combinable with `--create-v2` (`python3 migrate.py apply <project> --create-v2 --exclude-v1`) to create `v2` and migrate `v2` + the rest of the project without touching `v1`.
- `--exclude-v2`: Applies modifications across the whole project while ignoring only `v2` directories.
- `--v1-only` / `--v2-only`: Applies modifications only on existing `v1` or `v2` directories under `dags/`.
- `--clean-compat`: Also strips dual-compatibility blocks after applying.
- `--interactive`: Prompts for confirmation before applying changes.
- `--no-backup`: Disables automatic backup creation.

You can also create `v2` directories without migrating code:
```bash
python3 migrate.py create-v2 /path/to/your/project           # Duplicate v1 -> v2
python3 migrate.py create-v2 /path/to/your/project --dry-run # Dry-run preview
python3 migrate.py create-v2 /path/to/your/project --force   # Overwrite existing v2
```

#### 🌟 Dual-Compatibility Mode (`--dual-compat`)

For projects in transition that must **run simultaneously on both Airflow 2 and Airflow 3 clusters**:

```bash
python3 migrate.py scan /path/to/project --dual-compat
python3 migrate.py apply /path/to/project --dual-compat
```

What `--dual-compat` generates in your DAGs:
1. **Unified conditional import block at the top of the file**:
```python
try:
    from bp2i_airflow_library.version_compat import AIRFLOW_V_3_0_PLUS
except ImportError:
    from airflow.version import version
    AIRFLOW_V_3_0_PLUS = version.startswith("3")

if AIRFLOW_V_3_0_PLUS:
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.providers.standard.operators.empty import EmptyOperator, EmptyOperator as DummyOperator
    from airflow.sdk import Asset, Asset as Dataset, get_current_context
    from sqlalchemy.orm import declarative_base
else:
    from airflow.operators.bash_operator import BashOperator
    from airflow.operators.python_operator import PythonOperator
    from airflow.operators.dummy_operator import DummyOperator, DummyOperator as EmptyOperator
    from airflow.datasets import Dataset, Dataset as Asset
    from airflow.operators.python import get_current_context
    from sqlalchemy.ext.declarative import declarative_base
```

2. **Dynamic runtime handling**:
- **`schedule` / `schedule_interval`**: `**({"schedule": "0 2 * * *"} if AIRFLOW_V_3_0_PLUS else {"schedule_interval": "0 2 * * *"})`
- **Context variables**: `exec_dt = (kwargs["logical_date"] if AIRFLOW_V_3_0_PLUS else kwargs["execution_date"])`
- **`@product_action`**: `Path(__file__).stem.replace(".v1.", ".v2") if AIRFLOW_V_3_0_PLUS and not ENVIRONMENT.endswith("prod") else Path(__file__).stem`
- **Bidirectional aliases**: `EmptyOperator`/`DummyOperator` and `Asset`/`Dataset` are declared in both branches to prevent `NameError`.

---

#### 4. Clean Dual-Compatibility Code (Pure Airflow 3)
Once your migration to Airflow 3 is complete, strip `if AIRFLOW_V_3_0_PLUS:` blocks, `try/except ImportError` headers, unused bidirectional aliases (`EmptyOperator as DummyOperator`, `Asset as Dataset`), and ternary expressions to leave clean, pure Airflow 3 code (with automatic rollback backup):
```bash
python3 migrate.py clean-compat /path/to/your/project
python3 migrate.py clean-compat /path/to/your/project --dry-run
python3 migrate.py clean-compat /path/to/your/project --exclude-v1
```

---

#### 5. Restore a Backup (Rollback)
Undo applied migrations (and any created `v2` directories):
```bash
# Undo all backed-up operations (apply + create-v2)
python3 migrate.py rollback /path/to/your/project

# Undo only v2 directory creation (preserves apply changes and apply backup)
python3 migrate.py rollback /path/to/your/project --v2-only
```
All modified files are restored to their original state and the backup is cleaned up automatically.

---

#### 6. CI/CD Integration (Check)
Validate Airflow 3 compliance automatically in GitHub Actions, GitLab CI, or pre-commit:
```bash
# Standard pure Airflow 3 check
python3 migrate.py check /path/to/your/project

# Check allowing dual-compatibility code
python3 migrate.py check /path/to/your/project --dual-compat
```
- Exits with **`0`** if the project is compliant.
- Exits with **`1`** if incompatibilities are detected.

---

#### 7. Local Web GUI
Launch a lightweight local web interface in your browser (zero external dependencies) to select your project directory, generate & open HTML reports in a new tab, choose your apply options (retro-compatibility, `v2` creation, target `v1`/`v2`/other files), clean dual-compat code, and run rollbacks:
```bash
python3 migrate.py gui /path/to/your/project
# Options: --port 8765  --no-browser
```

---

### 📂 Project Structure

```
migration_airflow3/
├── airflow3_migrator/
│   ├── __init__.py
│   ├── cli.py                  # Command-Line Interface (CLI)
│   ├── gui.py                  # Local Web GUI (stdlib http.server)
│   ├── scanner.py              # File explorer & DAG detection
│   ├── engine.py               # Analysis engine & diff orchestration
│   ├── reporter.py             # Report generator (Terminal, HTML, MD, JSON)
│   ├── backup.py               # Snapshot & rollback manager (~/.airflow_migration_backups)
│   ├── v2_creator.py           # v1 -> v2 duplication & file renaming
│   ├── compat_cleaner.py       # Dual-compatibility cleaner (pure Airflow 3)
│   └── rules/                  # Modular migration rules
│       ├── __init__.py
│       ├── base.py             # Base class & shared AST helpers
│       ├── imports.py          # Standard provider & Task SDK imports
│       ├── operators.py        # DummyOperator -> EmptyOperator, provide_context
│       ├── dag_params.py       # schedule_interval -> schedule, SLA
│       ├── context_vars.py     # execution_date -> logical_date (Code & Jinja)
│       ├── datasets.py         # Dataset -> Asset (Airflow 3 Task SDK)
│       ├── db_access.py        # Task Execution API isolation checks
│       ├── config_rules.py     # airflow.cfg, executors, XCom pickling
│       ├── dependencies.py     # requirements.txt, pyproject.toml
│       ├── product_action.py   # @product_action dynamic action_id migration
│       └── sqlalchemy_rules.py # SQLAlchemy 1.4 -> 2.0 compatibility
├── tests/                      # Unit and integration test suite
│   ├── fixtures/               # Sample Airflow 2 DAGs, configs & requirements
│   ├── test_rules.py
│   ├── test_engine.py
│   ├── test_reporter.py
│   ├── test_v2_creator.py
│   ├── test_compat_cleaner.py
│   └── test_gui.py
├── migrate.py                  # Executable entry point
├── pyproject.toml
└── README.md
```

---

### 🧪 Tests & Validation

Run the full test suite:
```bash
python3 -m unittest discover tests
```
Result: **51 unit and integration tests passing (100%)**.

---

## 🇫🇷 Français

Un outil complet en Python conçu pour scanner un projet Apache Airflow complet, détecter toutes les incompatibilités avec **Airflow 3**, générer des rapports détaillés (Console, HTML interactif, Markdown, JSON) et **appliquer automatiquement les modifications au code avec sauvegarde et rollback instantané**.

### 📋 Table des matières (Français)
1. [Fonctionnalités principales](#-fonctionnalités-principales)
2. [Règles de migration prises en charge](#-règles-de-migration-prises-en-charge)
3. [Installation](#-installation-fr)
4. [Guide d'utilisation](#-guide-dutilisation)
   - [1. Analyser un projet (Dry-run)](#1-analyser-un-projet-dry-run)
   - [2. Générer des rapports (HTML, MD, JSON)](#2-générer-des-rapports)
   - [3. Appliquer les modifications](#3-appliquer-les-modifications)
   - [4. Nettoyer la rétrocompatibilité (Airflow 3 pur)](#4-nettoyer-la-rétrocompatibilité-airflow-3-pur)
   - [5. Restaurer une sauvegarde (Rollback)](#5-restaurer-une-sauvegarde-rollback)
   - [6. Intégration CI/CD (Check)](#6-intégration-cicd-check)
   - [7. Interface graphique (Web locale)](#7-interface-graphique-web-locale)
5. [Structure du projet](#-structure-du-projet)
6. [Tests et validation](#-tests-et-validation)

---

### 🌟 Fonctionnalités principales

- **Scan récursif intelligent** : Détecte les DAGs, modules Python, configurations (`airflow.cfg`), fichiers de variables (`.env`, `docker-compose.yml`) et dépendances (`requirements.txt`, `pyproject.toml`).
- **Analyse syntaxique (AST + Regex Contextuelle)** : Préserve les commentaires, le formatage, l'indentation et les docstrings sans corruption de code.
- **Diff unifié en direct** : Visualisation colorée instantanée dans le terminal des lignes modifiées avant/après (`+`/`-`).
- **Rapports multi-formats** :
  - **Console ANSI** : Synthèse immédiate avec indicateurs visuels et compteurs de sévérité.
  - **HTML interactif** : Tableau de bord moderne avec cartes de métriques, tableaux dépliables et diffs syntaxiques.
  - **Markdown & JSON** : Idéal pour les pull requests GitHub/GitLab et l'automatisation.
- **Sécurité et Rollback** : Création automatique d'un snapshot horodaté dans le répertoire home (`~/.airflow_migration_backups/`) avant toute écriture sur le disque, sans polluer le dépôt Git du projet. Possibilité de revenir en arrière en une commande (avec suppression automatique de la sauvegarde).
- **Zéro dépendance obligatoire** : Développé entièrement avec la bibliothèque standard Python 3.9+ (fonctionne immédiatement sur n'importe quel conteneur ou machine sans installer 50 paquets).

---

### 🧩 Règles de migration prises en charge

| ID Règle | Catégorie | Description & Comportement Airflow 3 | Auto-fix |
| :--- | :--- | :--- | :---: |
| **`AIR302`** | Imports & Providers | Redirection des opérateurs standards (`BashOperator`, `PythonOperator`, etc.) vers `apache-airflow-providers-standard`. | ✅ Oui |
| **`AIR301_DUMMY`** | Opérateurs | Remplacement obligatoire de `DummyOperator` par `EmptyOperator`. | ✅ Oui |
| **`AIR301_PROVIDE_CTX`** | Opérateurs | Suppression du paramètre obsolète `provide_context=True` dans `PythonOperator`. | ✅ Oui |
| **`AIR304`** | DAGs | Remplacement de `schedule_interval=` par `schedule=` dans `DAG(...)` et `@dag(...)`. | ✅ Oui |
| **`AIR305`** | Variables / Jinja | Remplacement de `execution_date` par `logical_date` et `next/prev_execution_date` par `data_interval_end/start` (Python + templates Jinja `{{ ... }}`). | ✅ Oui |
| **`AIR306`** | Datasets / Assets | Migration de `Dataset(...)` vers `Asset(...)` (`airflow.sdk`). | ✅ Oui |
| **`AIR308_CFG`** | Configuration | Remplacement de `SequentialExecutor` par `LocalExecutor`, suppression sécurisée de `enable_xcom_pickling`. | ✅ Oui |
| **`AIR309`** | Dépendances | Mise à jour de `apache-airflow~=3.1.0` et ajout de `apache-airflow-providers-standard>=1.0.0` dans `requirements.txt`. | ✅ Oui |
| **`AIR310_PRODUCT_ACTION`** | Décorateur | Migration de `@product_action` avec calcul dynamique de `action_id` (`Path(__file__).stem`) et ajout des imports `bp2i_airflow_library`. | ✅ Oui |
| **`SQLA20`** | SQLAlchemy 2.0 | Migration vers SQLAlchemy 2.0 (`execute(text(...))`, `from sqlalchemy.orm import declarative_base`, suppression `Engine.execute()`). | ✅ Oui |
| **`AIR301_SUBDAG`** | Architecture | Détection critique de `SubDagOperator` (supprimé dans Airflow 3) avec guide de migration vers `TaskGroup`. | 🛠️ Manuel |
| **`AIR307`** | Task Execution API | Détection d'accès direct à la base de métadonnées interne Airflow (`provide_session`, `session.query(DagRun)`). Les accès aux bases privées/métier restent autorisés. | 🛠️ Manuel |

---

### 📥 Installation (FR)

```bash
# Cloner ou se placer dans le projet
cd migration_airflow3

# Option 1 : Utilisation directe (aucun paquet requis)
python3 migrate.py --help

# Option 2 : Installation dans l'environnement Python
pip install .
```

---

### 💡 Guide d'utilisation

#### 1. Analyser un projet (Dry-run)
Analyse vos fichiers sans rien modifier et affiche les anomalies ainsi que les diffs dans le terminal :
```bash
python3 migrate.py scan /chemin/vers/votre/projet
```

Options utiles :
- `--dual-compat` : Prévisualise en mode bi-compatible Airflow 2 & 3.
- `--no-diff` : Affiche uniquement la liste des anomalies sans les blocs diff.
- `--no-color` : Désactive les couleurs ANSI pour les logs bruts.

---

#### 2. Générer des rapports
Génère des rapports détaillés dans le répertoire de votre choix :
```bash
# Générer le rapport HTML interactif
python3 migrate.py report /chemin/vers/votre/projet --format html --output-dir ./reports

# Générer tous les formats (HTML, Markdown, JSON)
python3 migrate.py report /chemin/vers/votre/projet --format all --output-dir ./reports
```

Le fichier `reports/migration_report.html` peut être ouvert directement dans votre navigateur web pour présenter un audit complet.

---

#### 3. Appliquer les modifications
Applique automatiquement les correctifs de code sur l'ensemble de votre projet avec création automatique d'une sauvegarde de sécurité :
```bash
python3 migrate.py apply /chemin/vers/votre/projet
```

Options utiles :
- `--dual-compat` : **Active le mode bi-compatible (Airflow 2 & 3)**. Génère des blocs `if AIRFLOW_V_3_0_PLUS:` pour les imports et adapte le code (`schedule`, `execution_date`/`logical_date`) pour s'exécuter sur les deux versions simultanément.
- `--create-v2` : Scanne le répertoire `dags`, duplique chaque dossier `v1` en `v2` (avec toute son arborescence), renomme les fichiers contenant `v1` en `v2` dans le nouveau répertoire `v2`, puis applique la migration uniquement sur les répertoires `v2` (laissant `v1` intact). Utiliser `--force-v2` pour écraser un répertoire `v2` existant.
- `--exclude-v1` : Applique les modifications sur tout le projet (y compris `v2` et les fichiers hors `v1`/`v2`) en ignorant uniquement les répertoires `v1`. Combinable avec `--create-v2` (`python3 migrate.py apply <projet> --create-v2 --exclude-v1`) pour créer `v2` et migrer `v2` + le reste du projet sans toucher à `v1`.
- `--exclude-v2` : Applique les modifications sur tout le projet en ignorant uniquement les répertoires `v2`.
- `--v1-only` / `--v2-only` : Applique les modifications uniquement sur les répertoires `v1` ou `v2` existants dans `dags`.
- `--clean-compat` : Nettoie également les blocs de rétrocompatibilité après application.
- `--interactive` : Demande confirmation avant d'appliquer.
- `--no-backup` : Désactive la sauvegarde automatique.

Il est également possible de créer uniquement les répertoires `v2` sans migrer le code :
```bash
python3 migrate.py create-v2 /chemin/vers/votre/projet           # Duplication v1 -> v2
python3 migrate.py create-v2 /chemin/vers/votre/projet --dry-run # Simulation sans écriture
python3 migrate.py create-v2 /chemin/vers/votre/projet --force   # Écrase les v2 existants
```

#### 🌟 Mode Bi-Compatible Airflow 2 & Airflow 3 (`--dual-compat`)

Pour les projets en cours de transition devant **s'exécuter à la fois sur un cluster Airflow 2 et un cluster Airflow 3**, utilisez le flag `--dual-compat` :

```bash
# Analyse en mode bi-compatible
python3 migrate.py scan /chemin/vers/projet --dual-compat

# Application des modifications bi-compatibles
python3 migrate.py apply /chemin/vers/projet --dual-compat
```

Ce que le mode `--dual-compat` génère dans vos DAGs :
1. **Bloc d'imports conditionnel unifié en tête de fichier** :
```python
try:
    from bp2i_airflow_library.version_compat import AIRFLOW_V_3_0_PLUS
except ImportError:
    from airflow.version import version
    AIRFLOW_V_3_0_PLUS = version.startswith("3")

if AIRFLOW_V_3_0_PLUS:
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.providers.standard.operators.empty import EmptyOperator, EmptyOperator as DummyOperator
    from airflow.sdk import Asset, Asset as Dataset, get_current_context
    from sqlalchemy.orm import declarative_base
else:
    from airflow.operators.bash_operator import BashOperator
    from airflow.operators.python_operator import PythonOperator
    from airflow.operators.dummy_operator import DummyOperator, DummyOperator as EmptyOperator
    from airflow.datasets import Dataset, Dataset as Asset
    from airflow.operators.python import get_current_context
    from sqlalchemy.ext.declarative import declarative_base
```

2. **Différences dans le code gérées dynamiquement** :
- **Paramètre `schedule` / `schedule_interval`** : `**({"schedule": "0 2 * * *"} if AIRFLOW_V_3_0_PLUS else {"schedule_interval": "0 2 * * *"})`
- **Variables de contexte `execution_date` / `logical_date`** : `exec_dt = (kwargs["logical_date"] if AIRFLOW_V_3_0_PLUS else kwargs["execution_date"])`
- **Décorateur `@product_action`** : `Path(__file__).stem.replace(".v1.", ".v2") if AIRFLOW_V_3_0_PLUS and not ENVIRONMENT.endswith("prod") else Path(__file__).stem`
- **Alias bidirectionnels** : `EmptyOperator` et `DummyOperator`, `Asset` et `Dataset` sont déclarés dans les deux branches pour éviter tout `NameError`.

---

#### 4. Nettoyer la rétrocompatibilité (Airflow 3 pur)
Une fois la migration vers Airflow 3 terminée, supprimez les blocs `if AIRFLOW_V_3_0_PLUS:`, les en-têtes `try/except ImportError`, les alias bidirectionnels inutilisés (`EmptyOperator as DummyOperator`, `Asset as Dataset`) et les expressions ternaires pour ne garder que du code pur Airflow 3 (avec sauvegarde automatique pour rollback) :
```bash
python3 migrate.py clean-compat /chemin/vers/votre/projet
python3 migrate.py clean-compat /chemin/vers/votre/projet --dry-run
python3 migrate.py clean-compat /chemin/vers/votre/projet --exclude-v1
```

---

#### 5. Restaurer une sauvegarde (Rollback)
Si vous souhaitez annuler la migration appliquée (et les répertoires `v2` éventuellement créés) :
```bash
# Annule toutes les opérations sauvegardées (apply + create-v2)
python3 migrate.py rollback /chemin/vers/votre/projet

# Annule uniquement la création des répertoires v2 (conserve les modifications et la sauvegarde d'apply)
python3 migrate.py rollback /chemin/vers/votre/projet --v2-only
```
Tous les fichiers modifiés sont instantanément restaurés à leur état d'origine et la sauvegarde est nettoyée.

---

#### 6. Intégration CI/CD (Check)
Pour valider automatiquement dans votre pipeline GitHub Actions, GitLab CI ou pre-commit qu'un projet est compatible Airflow 3 :
```bash
# Vérification Airflow 3 standard
python3 migrate.py check /chemin/vers/votre/projet

# Vérification avec tolérance pour le code bi-compatible
python3 migrate.py check /chemin/vers/votre/projet --dual-compat
```
- Renvoie **`0`** si le projet est conforme.
- Renvoie **`1`** si des incompatibilités sont détectées.

---

#### 7. Interface graphique (Web locale)
Lancez une interface graphique locale dans votre navigateur (zéro dépendance externe) permettant de choisir le répertoire du projet, générer et ouvrir les rapports HTML dans un nouvel onglet, sélectionner les options d'apply (rétrocompatibilité, création `v2`, ciblage `v1`/`v2`/autres fichiers), nettoyer la rétrocompatibilité et lancer les rollbacks :
```bash
python3 migrate.py gui /chemin/vers/votre/projet
# Options : --port 8765  --no-browser
```

---

### 📂 Structure du projet

```
migration_airflow3/
├── airflow3_migrator/
│   ├── __init__.py
│   ├── cli.py                  # Interface en ligne de commande (CLI)
│   ├── gui.py                  # Interface graphique web locale (stdlib http.server)
│   ├── scanner.py              # Explorateur de fichiers & détection des DAGs
│   ├── engine.py               # Moteur d'analyse & orchestration des diffs
│   ├── reporter.py             # Générateur de rapports (Terminal, HTML, MD, JSON)
│   ├── backup.py               # Gestionnaire de snapshots & rollback (~/.airflow_migration_backups)
│   ├── v2_creator.py           # Duplication v1 -> v2 & renommage des fichiers
│   ├── compat_cleaner.py       # Nettoyage rétrocompatibilité (Airflow 3 pur)
│   └── rules/                  # Règles modulaires de migration
│       ├── __init__.py
│       ├── base.py             # Classe abstraite & helpers AST partagés
│       ├── imports.py          # Redirection imports standard & providers
│       ├── operators.py        # DummyOperator -> EmptyOperator, provide_context
│       ├── dag_params.py       # schedule_interval -> schedule, SLA
│       ├── context_vars.py     # execution_date -> logical_date (Code & Jinja)
│       ├── datasets.py         # Dataset -> Asset (Airflow 3 Task SDK)
│       ├── db_access.py        # Détection isolation Task Execution API
│       ├── config_rules.py     # airflow.cfg, exécuteurs, pickling XCom
│       ├── dependencies.py     # requirements.txt, pyproject.toml
│       ├── product_action.py   # Migration @product_action (action_id dynamique)
│       └── sqlalchemy_rules.py # Compatibilité SQLAlchemy 1.4 -> 2.0
├── tests/                      # Suite de tests unitaires et d'intégration
│   ├── fixtures/               # Exemples de DAGs Airflow 2, configs et requirements
│   ├── test_rules.py
│   ├── test_engine.py
│   ├── test_reporter.py
│   ├── test_v2_creator.py
│   ├── test_compat_cleaner.py
│   └── test_gui.py
├── migrate.py                  # Point d'entrée script exécutable
├── pyproject.toml
└── README.md
```

---

### 🧪 Tests et validation

Pour exécuter l'ensemble de la suite de tests :
```bash
python3 -m unittest discover tests
```
Résultat : **51 tests unitaires et d'intégration réussis (100% passants)**.
