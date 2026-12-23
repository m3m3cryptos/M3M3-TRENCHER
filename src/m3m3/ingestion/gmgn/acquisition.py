"""Canonical GMGN discovery + initial acquisition boundary."""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from m3m3.core.config import RAW_DIR
from m3m3.normalization.discovery import normalize_discovery_token
from m3m3.storage import connection_with_schema
from m3m3.storage.repositories import save_snapshot, save_snapshot_evidence

from .discovery import CHAINS, discover_chain
from .tracking import TrackingResult, register_tracked_token

Normalizer = Callable[[dict[str, Any], str], dict[str, Any]]


@dataclass(frozen=True)
class AcquisitionResult:
    """Result of one chain acquisition pass."""

    chain: str
    discovered: int
    normalized: int
    persisted: int
    duplicate: int
    invalid: int
    tracking: tuple[TrackingResult, ...]
    raw: Any
    raw_file: Path | None = None


def save_discovery_raw(chain: str, payload: Any, *, raw_dir: str | Path | None = None) -> Path:
    """Persist the provider discovery payload before downstream processing."""
    directory = Path(raw_dir) if raw_dir is not None else RAW_DIR
    directory.mkdir(parents=True, exist_ok=True)
    from datetime import datetime
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    path = directory / f"{chain}_trenches_{timestamp}.json"
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    return path


def acquire_chain(
    chain: str,
    *,
    normalizer: Normalizer = normalize_discovery_token,
    db_path: str | Path | None = None,
    limit: int = 20,
    client=None,
    raw_dir: str | Path | None = None,
) -> AcquisitionResult:
    """Discover, normalize, persist, retain evidence and apply tracking."""
    raw, tokens = discover_chain(chain, client=client, limit=limit)
    raw_file = save_discovery_raw(chain, raw, raw_dir=raw_dir)
    connection = connection_with_schema(db_path)
    tracking: list[TrackingResult] = []
    normalized_count = persisted_count = duplicate_count = invalid_count = 0
    try:
        for raw_token in tokens:
            try:
                normalized = normalizer(raw_token, chain)
            except Exception:
                invalid_count += 1
                continue
            if not isinstance(normalized, dict) or not normalized.get("address"):
                invalid_count += 1
                continue
            normalized_count += 1
            snapshot_id = save_snapshot(connection, normalized)
            if snapshot_id is None:
                duplicate_count += 1
            else:
                persisted_count += 1
                save_snapshot_evidence(connection, snapshot_id, "gmgn_discovery", raw_token)
            tracking.append(register_tracked_token(connection, normalized))
        connection.commit()
    finally:
        connection.close()

    return AcquisitionResult(
        chain=chain,
        discovered=len(tokens),
        normalized=normalized_count,
        persisted=persisted_count,
        duplicate=duplicate_count,
        invalid=invalid_count,
        tracking=tuple(tracking),
        raw=raw,
        raw_file=raw_file,
    )


def acquire_all(
    *,
    normalizer: Normalizer = normalize_discovery_token,
    chains: tuple[str, ...] = CHAINS,
    db_path: str | Path | None = None,
    limit: int = 20,
    client=None,
    raw_dir: str | Path | None = None,
) -> dict[str, AcquisitionResult]:
    """Run the canonical acquisition boundary for each requested chain."""
    results: dict[str, AcquisitionResult] = {}
    for chain in chains:
        results[chain] = acquire_chain(
            chain,
            normalizer=normalizer,
            db_path=db_path,
            limit=limit,
            client=client,
            raw_dir=raw_dir,
        )
    return results


__all__ = ["AcquisitionResult", "acquire_chain", "acquire_all", "save_discovery_raw"]
