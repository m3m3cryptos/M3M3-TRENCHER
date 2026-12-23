"""Operator-editable local settings: campaign defaults and provider secrets.

Settings only seed the *next* campaign start.  A running campaign keeps the
policy frozen in its contract, so nothing here can patch a live run.  Secrets
are write-only: callers learn whether a value is configured and where it comes
from, never the value itself.  Execution, signing and live funds are not
settings and cannot be enabled from here.
"""
from __future__ import annotations

from m3m3.core.atomic_replace_v1 import replace_with_retry

from dataclasses import fields
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import re
import tempfile
from threading import Lock
from typing import Any

from dotenv import dotenv_values

from .prospective_calibration_campaign_v1 import (
    CampaignPolicyV1,
    MAX_CAPTURE_OBSERVATIONS_PER_CYCLE,
    MAX_CAPTURE_SCHEDULED_PENDING,
    MIN_CAPTURE_SCHEDULED_PENDING,
)
from m3m3.decision.shadow_decision_runtime_contract_v1 import (
    MAX_RUNTIME_QUEUED_TRIGGERS, MAX_SIGNAL_VALIDITY_SECONDS,
)
from m3m3.ingestion.gmgn.evidence_provider_v1 import MAX_GMGN_REQUESTS_PER_MINUTE


SETTINGS_SCHEMA_V1 = "m3m3-local-settings/v1"
SETTINGS_RELATIVE = Path("config/local/settings.json")
AUDIT_RELATIVE = Path("config/local/settings-audit.jsonl")
ENV_RELATIVE = Path(".env")
GIB = 1024 * 1024 * 1024

# name -> (label, kind, scale to policy units, minimum, maximum, unit)
CAMPAIGN_FIELDS: dict[str, tuple[str, str, int, float, float, str]] = {
    "cycle_interval_seconds": ("Cycle interval", "float", 1, 5, 3600, "s"),
    "checkpoint_interval_seconds": ("Checkpoint interval", "float", 1, 60, 86400, "s"),
    "max_candidates_per_cycle": ("Candidates per cycle", "int", 1, 1, 64, "tokens"),
    "max_concurrency": ("Acquisition concurrency", "int", 1, 1, 8, "workers"),
    "rpc_max_requests_per_minute": ("Solana RPC budget", "int", 1, 1, 600, "req/min"),
    "gmgn_max_requests_per_minute": ("GMGN budget", "int", 1, 1, MAX_GMGN_REQUESTS_PER_MINUTE, "req/min"),
    "gmgn_mode": ("GMGN enrichment", "choice", 1, 0, 0, ""),
    "max_disk_bytes": ("Campaign disk budget", "int", GIB, 1, 4000, "GiB"),
    "minimum_free_disk_bytes": ("Minimum free disk", "int", GIB, 1, 500, "GiB"),
    "dataset_build_interval_seconds": ("Dataset build interval", "float", 1, 60, 2592000, "s"),
    "max_observations_per_cycle": (
        "Capture attempts per cycle per chain", "int", 1, 1, MAX_CAPTURE_OBSERVATIONS_PER_CYCLE, "attempts",
    ),
    "max_scheduled_pending": (
        "Capture discovery pending threshold per chain", "int", 1,
        MIN_CAPTURE_SCHEDULED_PENDING, MAX_CAPTURE_SCHEDULED_PENDING, "tasks",
    ),
}
GMGN_MODES = ("auto", "enabled", "disabled")
# File-only policy input. The Settings UI continues to render its existing fields.
_FILE_ONLY_CAMPAIGN_FIELDS = {
    "max_runtime_queued_triggers": ("Pending decisions per chain", "int", 1, 1, MAX_RUNTIME_QUEUED_TRIGGERS, ""),
    "signal_validity_seconds": ("Signal validity", "int", 1, 1, MAX_SIGNAL_VALIDITY_SECONDS, "s"),
}
_CAMPAIGN_FIELDS = CAMPAIGN_FIELDS | _FILE_ONLY_CAMPAIGN_FIELDS
SECRET_FIELDS: dict[str, tuple[str, str]] = {
    "GMGN_API_KEY": ("GMGN API key", "token"),
    "COINGECKO_DEMO_API_KEY": ("CoinGecko Demo API key", "token"),
    "SOLANA_RPC_URL": ("Solana RPC endpoint", "url"),
    "ROBINHOOD_RPC_URL": ("Robinhood RPC endpoint", "url"),
}
_TOKEN = re.compile(r"^[A-Za-z0-9._~+/=-]{8,512}$")


class LocalSettingsErrorV1(ValueError):
    """Rejected settings change; the message never contains secret values."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(text)
        replace_with_retry(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


class LocalSettingsStoreV1:
    def __init__(self, repository_root: str | Path) -> None:
        self.root = Path(repository_root).resolve()
        self.settings_path = self.root / SETTINGS_RELATIVE
        self.audit_path = self.root / AUDIT_RELATIVE
        self.env_path = self.root / ENV_RELATIVE
        self._secrets_lock = Lock()

    # -- campaign defaults ------------------------------------------------
    def stored_campaign_values(self) -> dict[str, Any]:
        try:
            payload = json.loads(self.settings_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        except (OSError, ValueError) as error:
            raise LocalSettingsErrorV1("local settings file is unreadable") from error
        values = payload.get("campaign") if isinstance(payload, dict) else None
        if not isinstance(values, dict):
            raise LocalSettingsErrorV1("local settings file has no campaign section")
        return {name: value for name, value in values.items() if name in _CAMPAIGN_FIELDS}

    def campaign_policy_overrides(self) -> dict[str, Any]:
        """Policy keyword arguments for the next campaign start (validated)."""
        values = self.stored_campaign_values()
        CampaignPolicyV1(**values)
        return values

    def _coerce(self, name: str, raw: Any) -> Any:
        label, kind, scale, minimum, maximum, _ = _CAMPAIGN_FIELDS[name]
        if kind == "choice":
            if raw not in GMGN_MODES:
                raise LocalSettingsErrorV1(f"{label} must be one of {', '.join(GMGN_MODES)}")
            return raw
        if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
            raise LocalSettingsErrorV1(f"{label} must be a number")
        try:
            number = Decimal(str(raw))
        except (ValueError, InvalidOperation) as error:
            raise LocalSettingsErrorV1(f"{label} must be a number") from error
        if not number.is_finite() or not minimum <= number <= maximum:
            raise LocalSettingsErrorV1(f"{label} must be between {minimum:g} and {maximum:g}")
        if kind == "int":
            whole = int(number)
            if number != whole:
                raise LocalSettingsErrorV1(f"{label} must be a whole number")
            return whole * scale
        return float(number) * scale

    def update_campaign(self, changes: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(changes, dict) or not changes:
            raise LocalSettingsErrorV1("no campaign settings supplied")
        unknown = sorted(set(changes) - set(_CAMPAIGN_FIELDS))
        if unknown:
            raise LocalSettingsErrorV1(f"unknown campaign settings: {', '.join(unknown)}")
        values = self.stored_campaign_values()
        for name, raw in changes.items():
            if raw is None:
                values.pop(name, None)
            else:
                values[name] = self._coerce(name, raw)
        try:
            CampaignPolicyV1(**values)
        except ValueError as error:
            raise LocalSettingsErrorV1(f"campaign policy rejected: {error}") from error
        _atomic_write(self.settings_path, json.dumps({
            "schema_version": SETTINGS_SCHEMA_V1, "updated_at_utc": _now(),
            "campaign": dict(sorted(values.items())),
        }, indent=2, sort_keys=True) + "\n")
        self._audit("campaign", sorted(changes))
        return values

    # -- secrets ----------------------------------------------------------
    def _env_file_values(self) -> dict[str, str]:
        if not self.env_path.exists():
            return {}
        return {key: value for key, value in dotenv_values(self.env_path).items() if value}

    def secret_status(self) -> list[dict[str, Any]]:
        file_values = self._env_file_values()
        rows = []
        for name, (label, kind) in SECRET_FIELDS.items():
            in_file = bool(file_values.get(name))
            in_process = bool(os.environ.get(name)) and os.environ.get(name) != file_values.get(name)
            rows.append({
                "name": name, "label": label, "kind": kind,
                "configured": in_file or in_process,
                "source": "process_environment" if in_process else ("env_file" if in_file else None),
                # Process environment wins over .env at campaign start.
                "env_file_overridden": in_file and in_process,
            })
        return rows

    @staticmethod
    def _validate_secret(name: str, value: str) -> str:
        label, kind = SECRET_FIELDS[name]
        value = value.strip()
        if any(character in value for character in "\r\n\0\"'` "):
            raise LocalSettingsErrorV1(f"{label} contains forbidden characters")
        if kind == "url":
            if not value.startswith(("https://", "wss://")) or len(value) > 2048:
                raise LocalSettingsErrorV1(f"{label} must be an https:// or wss:// URL")
        elif not _TOKEN.fullmatch(value):
            raise LocalSettingsErrorV1(f"{label} has an invalid format")
        return value

    def update_secrets(self, changes: dict[str, Any]) -> list[str]:
        if not isinstance(changes, dict) or not changes:
            raise LocalSettingsErrorV1("no secrets supplied")
        unknown = sorted(set(changes) - set(SECRET_FIELDS))
        if unknown:
            raise LocalSettingsErrorV1(f"unknown secrets: {', '.join(unknown)}")
        updates: dict[str, str | None] = {}
        for name, raw in changes.items():
            if raw is None or raw == "":
                updates[name] = None
            elif not isinstance(raw, str):
                raise LocalSettingsErrorV1(f"{SECRET_FIELDS[name][0]} must be text")
            else:
                updates[name] = self._validate_secret(name, raw)
        with self._secrets_lock:
            lines = self.env_path.read_text(encoding="utf-8").splitlines() if self.env_path.exists() else []
            written: set[str] = set()
            result: list[str] = []
            for line in lines:
                key = line.split("=", 1)[0].strip() if "=" in line and not line.lstrip().startswith("#") else None
                if key in updates:
                    if updates[key] is not None and key not in written:
                        result.append(f"{key}={updates[key]}")
                        written.add(key)
                    continue
                result.append(line)
            for key, value in updates.items():
                if value is not None and key not in written:
                    result.append(f"{key}={value}")
            _atomic_write(self.env_path, "\n".join(result) + "\n")
            self._audit("secret", sorted(updates))
        return sorted(updates)

    # -- audit ------------------------------------------------------------
    def _audit(self, kind: str, names: list[str]) -> None:
        self.audit_path.parent.mkdir(parents=True, exist_ok=True)
        with self.audit_path.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps({
                "at_utc": _now(), "actor": "dashboard", "kind": kind, "fields": names,
            }, sort_keys=True) + "\n")

    def recent_changes(self, limit: int = 20) -> list[dict[str, Any]]:
        try:
            lines = self.audit_path.read_text(encoding="utf-8").splitlines()
        except FileNotFoundError:
            return []
        rows = []
        for line in reversed(lines[-limit:]):
            try:
                rows.append(json.loads(line))
            except ValueError:
                continue
        return rows

    # -- read payload -----------------------------------------------------
    def payload(self) -> dict[str, Any]:
        defaults = {item.name: item.default for item in fields(CampaignPolicyV1)}
        try:
            stored = self.stored_campaign_values()
            error = None
        except LocalSettingsErrorV1 as problem:
            stored, error = {}, str(problem)
        campaign = []
        for name, (label, kind, scale, minimum, maximum, unit) in CAMPAIGN_FIELDS.items():
            value = stored.get(name, defaults[name])
            campaign.append({
                "name": name, "label": label, "kind": kind, "unit": unit,
                "minimum": minimum, "maximum": maximum,
                "choices": list(GMGN_MODES) if kind == "choice" else None,
                "value": value / scale if kind != "choice" and scale != 1 else value,
                "default": defaults[name] / scale if kind != "choice" and scale != 1 else defaults[name],
                "source": "local_settings" if name in stored else "built_in_default",
            })
        return {
            "schema_version": SETTINGS_SCHEMA_V1,
            "applies_to": "NEXT_CAMPAIGN_START",
            "settings_error": error,
            "campaign": campaign,
            "secrets": self.secret_status(),
            "recent_changes": self.recent_changes(),
            "safety": {
                "execution_enabled": False, "signing_enabled": False,
                "live_funds": False, "editable": False,
            },
        }


__all__ = [
    "CAMPAIGN_FIELDS", "LocalSettingsErrorV1", "LocalSettingsStoreV1",
    "SECRET_FIELDS", "SETTINGS_SCHEMA_V1",
]
