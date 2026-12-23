"""GMGN acquisition boundary.

Transport, discovery, tracking, parsing, extraction, derivation and
canonicalization are intentionally separate so the legacy scanner can be
retired incrementally.

Heavy executable modules are exposed lazily to keep ``python -m`` execution
free of runpy pre-import warnings while preserving the historical package API.
"""
from __future__ import annotations

from .adapter import GMGNAdapter, normalize_gmgn
from .client import GMGNClient, GMGNResponse
from .derived import build_derived
from .discovery import CHAINS, discover_all, discover_chain, extract_tokens
from .extractors import extract_all
from .parser import parse_json_payload
from .quality import audit_raw, build_data_quality
from .tracking import TrackingResult, classify_market_cap, market_cap_value, register_tracked_token
from .acquisition import AcquisitionResult, acquire_all, acquire_chain

_LAZY_BATCH = {"CSV_FIELDS", "clean_ca", "load_cas", "validate_one", "write_outputs"}
_LAZY_INGEST = {"flatten", "ingest_file", "integer", "ingest_main", "num", "parse_ts"}


def __getattr__(name: str):
    if name in _LAZY_BATCH:
        from . import batch
        return getattr(batch, name)
    if name in _LAZY_INGEST:
        from . import ingest
        return getattr(ingest, "main" if name == "ingest_main" else name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "GMGNAdapter", "normalize_gmgn", "CSV_FIELDS", "clean_ca", "load_cas", "validate_one", "write_outputs",
    "GMGNClient", "GMGNResponse", "CHAINS", "discover_all", "discover_chain", "extract_tokens",
    "parse_json_payload", "extract_all", "build_derived", "build_data_quality", "audit_raw",
    "TrackingResult", "classify_market_cap", "market_cap_value", "register_tracked_token",
    "AcquisitionResult", "acquire_chain", "acquire_all", "flatten", "ingest_file", "integer", "ingest_main", "num", "parse_ts",
]
