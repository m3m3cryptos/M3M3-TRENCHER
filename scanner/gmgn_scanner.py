"""Compatibility facade for the canonical GMGN acquisition boundary.

The historical module path remains stable for existing orchestrator/users while
provider discovery, normalization, persistence and tracking execute through
``m3m3.ingestion.gmgn``.
"""
from __future__ import annotations

from m3m3.ingestion.gmgn.acquisition import AcquisitionResult, acquire_all, acquire_chain, save_discovery_raw
from m3m3.ingestion.gmgn.client import GMGNClient
from m3m3.ingestion.gmgn.discovery import CHAINS, discover_all, discover_chain, extract_tokens
from m3m3.ingestion.gmgn.tracking import (
    classify_market_cap,
    market_cap_value,
    register_tracked_token as _register_tracked_token,
)
from m3m3.normalization.discovery import normalize_discovery_token


def get_trenches(chain):
    """Historical helper returning the canonical discovery payload."""
    raw, _tokens = discover_chain(chain)
    return raw


def register_tracked_token(normalized):
    """Historical boolean tracking helper."""
    from .database import get_connection
    connection = get_connection()
    try:
        return _register_tracked_token(connection, normalized).tracked
    finally:
        connection.close()


def process_normalized_token(normalized):
    """Historical helper retained for imports; use canonical acquisition."""
    if not isinstance(normalized, dict) or not normalized.get("address"):
        return False, False
    from .database import save_snapshot
    saved = save_snapshot(normalized)
    return saved is not None, register_tracked_token(normalized)


def run_gmgn_command(command):
    """Historical command helper routed through the canonical client."""
    if not command:
        raise ValueError("GMGN command cannot be empty")
    response = GMGNClient(executable=str(command[0])).run(command[1:])
    if response.returncode != 0:
        raise RuntimeError("GMGN error:\n" + response.stderr)
    return response.payload


def get_token_id(chain, address):
    from .database import get_connection
    connection = get_connection()
    try:
        row = connection.execute(
            "SELECT id FROM tokens WHERE chain = ? AND address = ?", (chain, address)
        ).fetchone()
        return row["id"] if row else None
    finally:
        connection.close()


def scan_chain(chain):
    """Historical scan entrypoint backed entirely by canonical acquisition."""
    result = acquire_chain(chain)
    print(f"\n[{chain.upper()}] Consultando GMGN...")
    print(f"RAW guardado: {result.raw_file}")
    print(f"Tokens recibidos: {result.discovered}")
    print(f"Normalizados: {result.normalized}")
    print(f"Guardados en SQLite: {result.persisted}")
    print(f"Duplicados: {result.duplicate}")
    print(f"Inválidos: {result.invalid}")
    return result.persisted


def main():
    print("=" * 65)
    print("M3M3 TRENCHER - GMGN SCANNER (CANONICAL ACQUISITION)")
    print("=" * 65)
    total = 0
    for chain in CHAINS:
        try:
            total += scan_chain(chain)
        except Exception as error:
            print(f"\n[{chain.upper()}] ERROR:")
            print(error)
    print("\n" + "=" * 65)
    print("SCAN COMPLETADO")
    print("=" * 65)
    print(f"Snapshots iniciales guardados: {total}")
    return 0


__all__ = [
    "AcquisitionResult", "GMGNClient", "acquire_all", "acquire_chain", "classify_market_cap",
    "discover_all", "discover_chain", "extract_tokens", "get_token_id", "get_trenches",
    "main", "market_cap_value", "normalize_discovery_token", "process_normalized_token",
    "register_tracked_token", "run_gmgn_command", "save_discovery_raw", "scan_chain",
]


if __name__ == "__main__":
    raise SystemExit(main())
