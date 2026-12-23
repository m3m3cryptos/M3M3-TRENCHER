"""Cross-platform first-install dependency and safety preflight."""
from __future__ import annotations

import argparse
from dataclasses import asdict
import importlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys

from m3m3.bootstrap import BootstrapError, inspect_database
from m3m3.core.config import DB_PATH, GMGN_CLI


CORE_IMPORTS = (
    "m3m3", "dotenv", "joblib", "lightgbm", "numpy", "pandas", "psutil",
    "sklearn",
)


def _executable(name: str) -> dict[str, object]:
    resolved = shutil.which(name)
    return {"command": name, "available": resolved is not None, "path": resolved}


def run_preflight(database: str | Path = DB_PATH) -> dict[str, object]:
    imports: dict[str, dict[str, object]] = {}
    failures: list[str] = []
    python_ok = sys.version_info[:2] == (3, 12)
    if not python_ok:
        failures.append(
            f"unsupported Python {sys.version_info.major}.{sys.version_info.minor}; required 3.12")
    for module in CORE_IMPORTS:
        try:
            imported = importlib.import_module(module)
        except Exception as exc:  # pragma: no cover - platform loader detail
            imports[module] = {
                "status": "FAIL", "error": f"{type(exc).__name__}: {exc}"}
            failures.append(f"required import failed:{module}")
        else:
            imports[module] = {
                "status": "PASS",
                "version": getattr(imported, "__version__", None),
            }
    try:
        inspection = inspect_database(database)
        database_report = asdict(inspection)
        if (inspection.status != "CURRENT" or
                inspection.quick_check != "ok" or
                inspection.integrity_check != "ok"):
            failures.append(f"canonical database preflight:{inspection.status}")
    except BootstrapError as exc:
        database_report = {"path": str(Path(database)), "status": "FAIL",
                           "error": str(exc)}
        failures.append("canonical database is not readable")
    optional = {
        "node": {**_executable("node"), "classification": "B_OPTIONAL_ENRICHMENT",
                 "purpose": "CLI-backed GMGN flows only"},
        "npm": {**_executable("npm"), "classification": "B_OPTIONAL_ENRICHMENT",
                "purpose": "install/manage optional gmgn-cli"},
        "gmgn_cli": {**_executable(GMGN_CLI),
                     "classification": "B_OPTIONAL_ENRICHMENT",
                     "purpose": "legacy/canonical CLI-backed GMGN acquisition"},
        "ollama": {**_executable("ollama"), "classification": "B_OPTIONAL_ENRICHMENT",
                   "purpose": "optional local-model research flows"},
        "pytest": {"available": importlib.util.find_spec("pytest") is not None,
                   "classification": "C_DEVELOPMENT_TEST_ONLY"},
        "git": {**_executable("git"), "classification": "C_DEVELOPMENT_SETUP",
                "purpose": "checkout and source-development workflow"},
    }
    return {
        "status": "PASS" if not failures else "FAIL",
        "python": {"executable": sys.executable, "version": sys.version,
                   "required": "3.12", "status": "PASS" if python_ok else "FAIL"},
        "core_dependencies": imports,
        "database": database_report,
        "optional_dependencies": optional,
        "provider_configuration": {
            "SOLANA_RPC_URL": bool(os.getenv("SOLANA_RPC_URL", "").strip()),
            "ROBINHOOD_RPC_URL": bool(os.getenv("ROBINHOOD_RPC_URL", "").strip()),
            "GMGN_API_KEY": bool(os.getenv("GMGN_API_KEY", "").strip()),
            "classification": "B_OPTIONAL_ENRICHMENT",
        },
        "safety": {
            "shadow_only_default": True,
            "execution_enabled_by_installer": False,
            "signing_enabled_by_installer": False,
        },
        "failures": failures,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DB_PATH)
    args = parser.parse_args(argv)
    report = run_preflight(args.database)
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
