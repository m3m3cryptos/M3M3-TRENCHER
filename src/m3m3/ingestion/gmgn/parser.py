"""Pure GMGN response parsing utilities.

No network calls, database writes or scoring happen here. Keeping this layer
pure makes raw fixtures easy to replay and regression-test.
"""
from __future__ import annotations

import json
from typing import Any


def parse_json_payload(payload: str | bytes | dict[str, Any]) -> dict[str, Any]:
    """Decode a JSON payload and require an object at the boundary."""
    if isinstance(payload, dict):
        return payload
    if isinstance(payload, bytes):
        payload = payload.decode("utf-8-sig")
    if not isinstance(payload, str):
        raise TypeError("GMGN payload must be JSON text, bytes or dict")
    value = json.loads(payload.lstrip("\ufeff"))
    if not isinstance(value, dict):
        raise ValueError("GMGN top-level JSON value must be an object")
    return value


def unwrap_data(payload: dict[str, Any]) -> dict[str, Any]:
    """Return the useful data object without assuming a single API envelope.

    Some acquisition paths return ``data`` directly while others already expose
    the token object. We only unwrap when ``data`` is itself a dictionary.
    """
    data = payload.get("data")
    return data if isinstance(data, dict) else payload


def extract_error(payload: dict[str, Any]) -> str | None:
    """Extract an explicit provider error without interpreting business data."""
    for key in ("error", "error_message", "message"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None
