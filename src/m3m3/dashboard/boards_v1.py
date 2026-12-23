"""Operator-defined dashboard boards (named widget layouts).

Boards only arrange read-only views of existing API data: every widget type
maps to an endpoint the dashboard already serves, so a board can never show a
metric the runtime does not persist.  The store validates the whole document
before an atomic replace and never accepts unknown types or settings.
"""
from __future__ import annotations

from m3m3.core.atomic_replace_v1 import replace_with_retry

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any

from .read_model_v1 import ACTIVITY_FILTERS, InvalidRunIdError, validate_run_id_v1


BOARDS_SCHEMA_V1 = "m3m3-dashboard-boards/v1"
BOARDS_RELATIVE = Path("config/local/dashboards.json")
MAX_BOARDS = 20
MAX_WIDGETS = 40
_ID = re.compile(r"^[a-z0-9][a-z0-9-]{0,39}$")
_SERVICE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_ADDRESS = re.compile(r"^(0x[0-9a-fA-F]{40}|[1-9A-HJ-NP-Za-km-z]{32,48})$")

KPI_METRICS = (
    "candidates_per_minute", "decisions_per_minute", "decisions", "pending", "failed",
    "ledger_status", "replay_status", "readiness_verdict", "blocker_count",
)
SERIES = ("candidates", "decisions", "evidence", "errors")
LOG_LEVELS = ("ALL", "ERROR", "WARN", "INFO")
CHAINS = ("ALL", "SOLANA", "ROBINHOOD")
DECISIONS = ("ALL", "ENTER", "WATCH", "DEFER", "REJECT", "BLOCK", "ALLOW")

# type -> {setting: (kind, choices or (min, max), default)}
WIDGET_TYPES: dict[str, dict[str, tuple[str, Any, Any]]] = {
    "kpi": {"metric": ("choice", KPI_METRICS, "decisions_per_minute")},
    "sparkline": {"series": ("choice", SERIES, "decisions"), "points": ("int", (5, 500), 60)},
    "logs": {"service": ("service", None, ""), "lines": ("int", (10, 500), 120), "level": ("choice", LOG_LEVELS, "ALL")},
    "providers": {},
    "token": {"address": ("address", None, "")},
    "distribution": {},
    "activity": {"category": ("choice", tuple(ACTIVITY_FILTERS), "ALL"), "limit": ("int", (5, 200), 30)},
    "tokens": {"chain": ("choice", CHAINS, "ALL"), "decision": ("choice", DECISIONS, "ALL"), "limit": ("int", (3, 50), 10)},
}


class BoardsErrorV1(ValueError):
    """Rejected boards document."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _text(value: Any, label: str, limit: int, *, required: bool) -> str:
    if value is None and not required:
        return ""
    if not isinstance(value, str) or any(ord(character) < 32 for character in value):
        raise BoardsErrorV1(f"{label} must be plain text")
    value = value.strip()
    if required and not value:
        raise BoardsErrorV1(f"{label} is required")
    if len(value) > limit:
        raise BoardsErrorV1(f"{label} is longer than {limit} characters")
    return value


def _setting(widget_type: str, name: str, raw: Any) -> Any:
    kind, rule, default = WIDGET_TYPES[widget_type][name]
    label = f"{widget_type}.{name}"
    if raw is None or raw == "":
        return default
    if kind == "choice":
        if raw not in rule:
            raise BoardsErrorV1(f"{label} must be one of {', '.join(rule)}")
        return raw
    if kind == "int":
        if isinstance(raw, bool) or not isinstance(raw, int) or not rule[0] <= raw <= rule[1]:
            raise BoardsErrorV1(f"{label} must be a whole number between {rule[0]} and {rule[1]}")
        return raw
    pattern = _SERVICE if kind == "service" else _ADDRESS
    if not isinstance(raw, str) or not pattern.fullmatch(raw):
        raise BoardsErrorV1(f"{label} has an invalid format")
    return raw


def validate_widget_v1(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise BoardsErrorV1("widget must be an object")
    widget_type = raw.get("type")
    if widget_type not in WIDGET_TYPES:
        raise BoardsErrorV1(f"unknown widget type: {widget_type!r}")
    widget_id = raw.get("id")
    if not isinstance(widget_id, str) or not _ID.fullmatch(widget_id):
        raise BoardsErrorV1("widget id has an invalid format")
    span, height = raw.get("span", 4), raw.get("height")
    if isinstance(span, bool) or not isinstance(span, int) or not 2 <= span <= 12:
        raise BoardsErrorV1("widget span must be between 2 and 12")
    if height is not None and (isinstance(height, bool) or not isinstance(height, int) or not 120 <= height <= 2400):
        raise BoardsErrorV1("widget height must be between 120 and 2400")
    config = raw.get("config") or {}
    if not isinstance(config, dict):
        raise BoardsErrorV1("widget config must be an object")
    allowed = set(WIDGET_TYPES[widget_type]) | {"run_id", "title"}
    unknown = sorted(set(config) - allowed)
    if unknown:
        raise BoardsErrorV1(f"unknown {widget_type} settings: {', '.join(unknown)}")
    clean: dict[str, Any] = {
        name: _setting(widget_type, name, config.get(name)) for name in WIDGET_TYPES[widget_type]
    }
    run_id = config.get("run_id")
    if run_id:
        try:
            clean["run_id"] = validate_run_id_v1(run_id)
        except InvalidRunIdError as error:
            raise BoardsErrorV1("widget run_id is invalid") from error
    title = _text(config.get("title"), "widget title", 60, required=False)
    if title:
        clean["title"] = title
    return {"id": widget_id, "type": widget_type, "span": span, "height": height, "config": clean}


def validate_boards_v1(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict) or not isinstance(raw.get("boards"), list):
        raise BoardsErrorV1("document must contain a boards list")
    if len(raw["boards"]) > MAX_BOARDS:
        raise BoardsErrorV1(f"at most {MAX_BOARDS} boards")
    boards, seen = [], set()
    for board in raw["boards"]:
        if not isinstance(board, dict):
            raise BoardsErrorV1("board must be an object")
        board_id = board.get("id")
        if not isinstance(board_id, str) or not _ID.fullmatch(board_id) or board_id in seen:
            raise BoardsErrorV1("board ids must be unique short slugs")
        seen.add(board_id)
        widgets = board.get("widgets") or []
        if not isinstance(widgets, list) or len(widgets) > MAX_WIDGETS:
            raise BoardsErrorV1(f"a board holds at most {MAX_WIDGETS} widgets")
        clean_widgets = [validate_widget_v1(widget) for widget in widgets]
        if len({widget["id"] for widget in clean_widgets}) != len(clean_widgets):
            raise BoardsErrorV1("widget ids must be unique within a board")
        boards.append({
            "id": board_id, "name": _text(board.get("name"), "board name", 40, required=True),
            "widgets": clean_widgets,
        })
    return {"schema_version": BOARDS_SCHEMA_V1, "boards": boards}


class BoardStoreV1:
    def __init__(self, repository_root: str | Path) -> None:
        self.path = Path(repository_root).resolve() / BOARDS_RELATIVE

    def load(self) -> dict[str, Any]:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {"schema_version": BOARDS_SCHEMA_V1, "boards": []}
        except (OSError, ValueError) as error:
            raise BoardsErrorV1("boards file is unreadable") from error
        return validate_boards_v1(raw)

    def save(self, raw: Any) -> dict[str, Any]:
        document = validate_boards_v1(raw)
        stored = {**document, "updated_at_utc": _now()}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(dir=self.path.parent, prefix=".dashboards.", suffix=".tmp")
        try:
            with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as stream:
                stream.write(json.dumps(stored, indent=2, sort_keys=True) + "\n")
            replace_with_retry(temporary, self.path)
        except BaseException:
            Path(temporary).unlink(missing_ok=True)
            raise
        return document

    def payload(self) -> dict[str, Any]:
        try:
            document, error = self.load(), None
        except BoardsErrorV1 as problem:
            document, error = {"schema_version": BOARDS_SCHEMA_V1, "boards": []}, str(problem)
        catalog = {
            name: {setting: {"kind": kind, "rule": list(rule) if isinstance(rule, tuple) else rule, "default": default}
                   for setting, (kind, rule, default) in spec.items()}
            for name, spec in WIDGET_TYPES.items()
        }
        return {**document, "boards_error": error, "widget_types": catalog,
                "limits": {"boards": MAX_BOARDS, "widgets": MAX_WIDGETS}}


__all__ = ["BOARDS_SCHEMA_V1", "BoardStoreV1", "BoardsErrorV1", "WIDGET_TYPES", "validate_boards_v1"]
