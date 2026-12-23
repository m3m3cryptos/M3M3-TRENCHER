"""First-install preflight and wrapper contract tests."""
from __future__ import annotations

from pathlib import Path
import sys

from m3m3.bootstrap import bootstrap_database
from m3m3.install_preflight import run_preflight


ROOT = Path(__file__).resolve().parents[2]
CANONICAL_PYTHON = sys.version_info[:2] == (3, 12)


def test_preflight_passes_core_with_optional_tools_absent(tmp_path, monkeypatch):
    database = tmp_path / "data" / "trenches.db"
    bootstrap_database(database)
    monkeypatch.setattr("m3m3.install_preflight.shutil.which", lambda _name: None)
    report = run_preflight(database)
    # The installer preflight requires canonical Python 3.12; on another
    # supported interpreter (3.11) the only expected failure is that check.
    if CANONICAL_PYTHON:
        assert report["status"] == "PASS"
        assert report["python"]["status"] == "PASS"
        assert report["failures"] == []
    else:
        assert report["status"] == "FAIL"
        assert report["python"]["status"] == "FAIL"
        assert len(report["failures"]) == 1
        assert report["failures"][0].startswith("unsupported Python")
    assert report["database"]["status"] == "CURRENT"
    assert all(not value["available"] for key, value in
               report["optional_dependencies"].items() if key != "pytest")
    assert report["safety"]["execution_enabled_by_installer"] is False
    assert report["safety"]["signing_enabled_by_installer"] is False


def test_preflight_fails_when_database_is_missing(tmp_path):
    report = run_preflight(tmp_path / "data" / "trenches.db")
    assert report["status"] == "FAIL"
    assert report["database"]["status"] == "MISSING"


def test_wrappers_delegate_to_shared_bootstrap_and_preflight():
    powershell = (ROOT / "install.ps1").read_text(encoding="utf-8")
    shell = (ROOT / "install.sh").read_text(encoding="utf-8")
    for content in (powershell, shell):
        assert "m3m3.bootstrap" in content
        assert "m3m3.install_preflight" in content
        assert "CREATE TABLE" not in content
        assert "3.12" in content
    assert "Python.Python.3.12" in powershell
    assert "apt-get" in shell and "dnf" in shell
    assert "--mode fixture" in powershell
    assert "--mode fixture" in shell
