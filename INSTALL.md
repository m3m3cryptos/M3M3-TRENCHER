# Installation and Local Operation

This guide covers the current canonical package, tests, read-only dashboard, and safe discovery of shadow commands. It does not enable trading or transaction signing.

[Guided setup and Android API](START.md) · [Guía en español](START.es.md)

## Requirements

- Python 3.12.x for both installers and preflight. Package metadata also permits 3.11 for manual development.
- Git. Campaigns read the current commit, so a ZIP download needs a [local commit](START.md#1-prepare-the-computer) first.
- PowerShell 7+ on Windows, or a POSIX-compatible shell on Linux
- Optional provider access:
  - a Solana RPC URL for live Solana evidence;
  - a Robinhood/EVM RPC URL for Robinhood chain evidence;
  - a GMGN API key for optional read-only enrichment;
  - Node.js, npm, and `gmgn-cli` only for commands that explicitly use CLI-backed GMGN acquisition.

No database server is required for the default local workflows; the current stores use SQLite.

## Quick start: Windows

```powershell
git clone --branch main --single-branch https://github.com/m3m3cryptos/M3M3-TRENCHER.git
Set-Location M3M3-TRENCHER
.\install.ps1
```

Pass `-Dev` to install the test extra. The installer selects Python 3.12
explicitly, creates or reuses `.venv`, preserves an existing `.env` and
`data/trenches.db`, calls the canonical bootstrap and runs installation
preflight. If Python 3.12 is absent it uses the official
`Python.Python.3.12` winget package when winget is available.

## Quick start: Linux

```bash
git clone --branch main --single-branch https://github.com/m3m3cryptos/M3M3-TRENCHER.git
cd M3M3-TRENCHER
chmod +x install.sh
./install.sh
```

Pass `--dev` to install the test extra. The installer accepts only Python
3.12. On supported apt/dnf distributions it can install the distribution's
Python 3.12 package; it never downloads an arbitrary binary installer. Other
distributions fail safely with manual package-manager guidance.

Both installers remain shadow-only and finish by printing this safe local
startup command (they do not start a campaign):

```text
python -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765
```

## Create the environment

From the repository root on PowerShell:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[test]"
```

On Bash:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
```

The editable install exposes the canonical `m3m3` package from `src/m3m3/` and installs the `m3m3-dashboard` console command.
Package metadata enforces the supported Python range, so Python 3.13 and 3.14 are not treated as supported runtimes.

## Bootstrap the canonical local database

Every fresh checkout must initialize the persistent local acquisition database
before running live/shadow acquisition:

```powershell
python -m m3m3.bootstrap
```

The equivalent installed command is `m3m3-bootstrap`. The command creates
`data/trenches.db` only when it is absent, initializes the complete canonical
schema from `m3m3.storage.schema`, validates `quick_check` and
`integrity_check`, and exits with no WAL/SHM sidecars. It is idempotent and
does not fabricate historical observations.

An existing database is never replaced. A current database is validated and
preserved. A recognized legacy schema fails closed and requires the explicit
`--migrate-legacy` option, which first creates a timestamped backup. Any other
incompatible schema fails without destructive recovery. Use `--database` only
when intentionally bootstrapping a non-default local path.

## Local configuration

Copy the template and edit only the values needed by the command you intend to run:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

```bash
[ -f .env ] || cp .env.example .env
```

The `m3m3` package automatically loads exactly `<repository-root>/.env` through the canonical configuration boundary. Values already present in the process environment take priority (`override=False`). The loader does not search parent folders, load arbitrary files, or print values. A `.env` file is optional for fixture-mode tests and the fixture dashboard.

Supported core variables include:

| Variable | Purpose | Required |
|---|---|---|
| `SOLANA_RPC_URL` | Read-only Solana evidence | Only for live Solana commands that do not use the public fallback |
| `ROBINHOOD_RPC_URL` | Read-only Robinhood/EVM evidence | Only for Robinhood/EVM acquisition |
| `GMGN_API_KEY` | Optional GMGN enrichment | No; GMGN can be disabled/unavailable |
| `GMGN_CLI` | Path/name of the optional GMGN CLI | Only for legacy/canonical CLI-backed GMGN flows |
| `M3M3_DB_PATH` | Override for the legacy local SQLite database | No |
| `M3M3_ML_N_JOBS` | Optional ML worker limit | No |

Never put private keys, seed phrases, signer material, or production credentials in the repository. `.env` is ignored; `.env.example` contains only empty secret fields and non-secret local defaults.

## Optional GMGN tooling

`python -m pip install -e ".[test]"` installs neither Node.js nor npm nor `gmgn-cli`.

- **GMGN API read-only enrichment:** set `GMGN_API_KEY`. It does not require Node.js or the CLI, and it fails soft when unavailable.
- **CLI-backed GMGN flows:** install a Node.js LTS/current release supported by the chosen `gmgn-cli` distribution, ensure npm is available, then install `gmgn-cli` separately according to that distribution's documentation. Set `GMGN_CLI` to the executable name or an explicit trusted local path.

Verify an optional CLI installation before using a CLI-backed command:

```powershell
node --version
npm --version
gmgn-cli.cmd --version
```

On Bash, the final command is normally `gmgn-cli --version`, and `.env` should set `GMGN_CLI=gmgn-cli`. Signed transactions, swaps, and order placement are not installation requirements and remain outside this project's shadow/read-only scope.

### Dependency classification

| Dependency | Class | Installation behavior |
|---|---|---|
| Python 3.12 and packages in `pyproject.toml` | A — core required | Installed/validated; failure stops setup |
| Node.js and npm | B — optional enrichment | Needed only for CLI-backed GMGN workflows |
| `gmgn-cli` | B — optional enrichment | Reported when absent; core install continues |
| Ollama and local models | B — optional enrichment | Optional local-model research only |
| pytest | C — development/test | Installed only with `-Dev` / `--dev` |

Provider URLs and API keys are also optional enrichment configuration. The
installer copies `.env.example` only when `.env` is absent and never generates
secrets.

## Clean-install verification

The following flow starts from a new checkout and exercises packaging, the canonical import, focused configuration tests, and the deterministic dashboard fixture.

On Windows PowerShell:

```powershell
git clone --branch main --single-branch https://github.com/m3m3cryptos/M3M3-TRENCHER.git
Set-Location M3M3-TRENCHER
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[test]"
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
python -m m3m3.bootstrap
python -c "import m3m3; print(m3m3.__file__)"
python -m pytest -q tests/unit/test_config_boundary.py
python -m unittest discover -s tests/unit -p "test_config_boundary.py"
python -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765
```

While the last command is running, use a second PowerShell window to verify `http://127.0.0.1:8765/api/v1/status`:

```powershell
Invoke-RestMethod http://127.0.0.1:8765/api/v1/status
```

Stop the fixture server with `Ctrl+C`.

Equivalent Bash flow:

```bash
git clone --branch main --single-branch https://github.com/m3m3cryptos/M3M3-TRENCHER.git
cd M3M3-TRENCHER
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
[ -f .env ] || cp .env.example .env
python -m m3m3.bootstrap
python -c 'import m3m3; print(m3m3.__file__)'
python -m pytest -q tests/unit/test_config_boundary.py
python -m unittest discover -s tests/unit -p 'test_config_boundary.py'
python -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765 &
dashboard_pid=$!
sleep 1
curl --fail http://127.0.0.1:8765/api/v1/status
kill "$dashboard_pid"
```

For the complete deterministic suites after the smoke test:

```powershell
python -m unittest discover -s tests/unit -p "test_*.py"
python -m unittest discover -s tests/integration -p "test_*.py"
python -m pytest -q
```

## Run the local dashboard

The fixture mode is deterministic and does not require runtime databases or provider access:

```powershell
python -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765
```

Equivalent installed command:

```powershell
m3m3-dashboard --mode fixture --host 127.0.0.1 --port 8765
```

Open `http://127.0.0.1:8765`.

To read existing local run artifacts:

```powershell
python -m m3m3.dashboard.server --mode real --repository-root . --host 127.0.0.1 --port 8765
```

Add `--run-id <run-id>` to select one run. Keep the dashboard on loopback. For phone access use the separate authenticated [mobile API](START.md).

## Android API

Use the [mobile setup guide](START.md) for account creation, USB forwarding and the native build. Check the API with `python -m m3m3.mobile_api.cli serve --help`. Routes, limits and security notes are in the [API reference](docs/architecture/MOBILE_API_V1.md). The app uses port 8766. The local browser dashboard uses 8765.

For campaigns, the dashboard and the Android mobile API always run together on the same root and run. Start both with `python -m m3m3.mobile_api.launcher_v1 --repository-root <root> --run-id <run-id> --state-dir <absolute dir> --api-host <host>` (see `docs/architecture/MOBILE_API_V1.md`).

## Shadow and calibration commands

The current CLIs are self-documenting. Confirm their arguments from the checked-out revision before starting a run:

```powershell
python -m m3m3.campaign.shadow_v1 --help
python -m m3m3.campaign.wallet_rpc_shadow_v1 --help
python -m m3m3.campaign.prospective_evidence_capture_v1 --help
python -m m3m3.campaign.calibration_dataset_builder_v1 --help
python -m m3m3.campaign.calibration_readiness_reassessment_v2 --help
```

Portable Shadow V1 status and stop commands are:

```powershell
python -m m3m3.campaign.shadow_v1 status --db data/shadow/m3m3_shadow_v1.db --json
python -m m3m3.campaign.shadow_v1 stop --db data/shadow/m3m3_shadow_v1.db
```

Use the fixture dashboard for a first run. Review campaign options with `python -m m3m3.campaign.prospective_calibration_campaign_v1 --help` before using live data.

Operational capture commands require explicit paths, finite bounds, and the safety gates documented in the matching architecture file. Use these runbooks instead of copying an old V3 command:

- [`V6_8_13_PROSPECTIVE_CALIBRATION_CAMPAIGN.md`](docs/architecture/V6_8_13_PROSPECTIVE_CALIBRATION_CAMPAIGN.md)
- [`V6_8_3A_PROSPECTIVE_EVIDENCE_CAPTURE.md`](docs/architecture/V6_8_3A_PROSPECTIVE_EVIDENCE_CAPTURE.md)
- [`V6_8_3_CALIBRATION_DATASET.md`](docs/architecture/V6_8_3_CALIBRATION_DATASET.md)
- [`WALLET_RPC_LIVE_SHADOW_V6_6_2.md`](docs/architecture/WALLET_RPC_LIVE_SHADOW_V6_6_2.md)
- [`DASHBOARD.md`](docs/architecture/DASHBOARD.md)

Calibration campaigns use the V6.8.13 orchestrator (`python -m m3m3.campaign.prospective_calibration_campaign_v1`). Its CLI, lifecycle and close checklist are in [`V6_8_13_PROSPECTIVE_CALIBRATION_CAMPAIGN.md`](docs/architecture/V6_8_13_PROSPECTIVE_CALIBRATION_CAMPAIGN.md).

## Historical entry points

Commands such as `orchestrator_v3_3.py`, `run_gmgn_batch.py`, `outcome_validator_v1_9.py`, `run_training_pipeline_v3.py`, and modules under `scanner/` remain for compatibility. They are not the starting point for new integrations. See [`LEGACY_COMPATIBILITY.md`](LEGACY_COMPATIBILITY.md).

## Runtime data

Keep runtime data under ignored `data/` paths or outside the repository. Do not add SQLite databases, WAL/SHM files, provider dumps, logs, generated datasets, model artifacts, or backups to Git.

## Troubleshooting

- If a campaign fails with `git rev-parse HEAD` returning 128, the folder is not a Git checkout. Clone the repository or create a [local commit](START.md#1-prepare-the-computer).
- If `import m3m3` fails, reactivate the virtual environment and rerun `python -m pip install -e ".[test]"`.
- If database bootstrap reports a legacy or incompatible schema, do not delete
  or replace it. Preserve it, review the diagnostic, and use
  `--migrate-legacy` only for the explicitly supported legacy shape.
- If an installer finds an existing `.venv` created by another Python version,
  it stops instead of replacing it. Preserve or remove that environment
  explicitly, install Python 3.12, and rerun.
- On Linux distributions without a packaged `python3.12`, install Python 3.12
  and its `venv` module from an official distribution repository. The installer
  intentionally refuses unofficial binary download scripts.
- Python 3.13 and 3.14 are outside the supported range. If Windows App Control blocks a pandas DLL in a Python 3.14 environment, remove that environment and recreate it with Python 3.12; that is an unsupported interpreter/environment-policy combination, not a reason to change project dependencies.
- If a live provider command fails, verify only the relevant environment variable and use the command's `--help`; do not print secrets into logs.
- If the real dashboard shows no runs, start with fixture mode and confirm that `--repository-root` points to this checkout.
- If compatibility imports fail, run `python scripts/audit/compatibility_imports.py` before changing legacy paths.
