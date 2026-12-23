#!/usr/bin/env python3
"""Audit compatibility-module importability and local-import boundaries.

This is an explicit operational audit.  It intentionally uses subprocesses to
isolate imports and must not be collected or run as a test-module import.
"""
from __future__ import annotations

import ast
import os
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SOURCE_ROOT = PROJECT_ROOT / "src"
SCANNER_ROOT = PROJECT_ROOT / "scanner"
FORBIDDEN_ABSOLUTE_IMPORTS = {
    "database",
    "config",
    "normalizer",
    "tracker",
    "ml_predictor",
    "ml_predictor_v3",
    "dev_reputation",
}
COMPATIBILITY_MODULES = (
    "scanner.gmgn_scanner",
    "scanner.ingest_gmgn_snapshots",
    "scanner.dataset_builder",
    "scanner.label_builder",
    "scanner.ml_predictor_v3",
    "scanner.run_ml_batch_v3",
    "run_training_pipeline_v3",
)


def _environment() -> dict[str, str]:
    environment = os.environ.copy()
    paths = [str(SOURCE_ROOT), str(PROJECT_ROOT)]
    existing = environment.get("PYTHONPATH")
    if existing:
        paths.append(existing)
    environment["PYTHONPATH"] = os.pathsep.join(paths)
    return environment


def audit_structure() -> list[str]:
    failures: list[str] = []
    if not (SCANNER_ROOT / "__init__.py").is_file():
        failures.append("scanner package marker is missing")
        return failures
    for path in sorted(SCANNER_ROOT.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module in FORBIDDEN_ABSOLUTE_IMPORTS:
                failures.append(f"absolute local import in {path.relative_to(PROJECT_ROOT)}:{node.lineno}: {node.module}")
    return failures


def audit_imports() -> list[str]:
    failures: list[str] = []
    for module in COMPATIBILITY_MODULES:
        result = subprocess.run(
            [sys.executable, "-c", f"import {module}"],
            cwd=PROJECT_ROOT,
            env=_environment(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        if result.returncode:
            detail = (result.stdout + "\n" + result.stderr).strip()
            failures.append(f"import failed for {module}: {detail[-1200:]}")
    return failures


def main() -> int:
    failures = [*audit_structure(), *audit_imports()]
    print("M3M3 TRENCHER - COMPATIBILITY IMPORT AUDIT")
    print("=" * 72)
    if failures:
        for failure in failures:
            print(f"[FAIL] {failure}")
        return 1
    print(f"[PASS] {len(COMPATIBILITY_MODULES)} compatibility modules import cleanly")
    print("[PASS] scanner modules contain no forbidden absolute local imports")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
