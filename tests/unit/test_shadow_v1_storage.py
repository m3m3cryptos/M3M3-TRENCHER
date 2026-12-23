from __future__ import annotations

import json
from pathlib import Path
import sqlite3

import pytest

from m3m3.ingestion.gmgn.v1 import normalize_gmgn_payload_v1
from m3m3.storage.shadow_v1 import (
    append_shadow_observation,
    open_shadow_v1,
    read_shadow_observation,
    summarize_shadow_campaign,
)


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def _candidate():
    payload = json.loads((FIXTURES / "gmgn_v1_sol_adapter.json").read_text(encoding="utf-8"))
    return normalize_gmgn_payload_v1(
        payload,
        captured_at_utc="2026-01-01T00:00:00Z",
        ingested_at_utc="2026-01-01T00:00:01Z",
        raw_reference="fixtures/gmgn_v1_sol_adapter.json",
    )


def test_shadow_storage_is_append_only_and_preserves_traceability(tmp_path):
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    candidate = _candidate()
    try:
        append_shadow_observation(connection, candidate)
        connection.commit()
        restored = read_shadow_observation(connection, candidate.observation.identity.observation_id)
        assert restored is not None
        assert restored["raw_hash"] == candidate.raw_hash
        assert restored["raw_reference"] == "fixtures/gmgn_v1_sol_adapter.json"
        assert restored["normalized"]["provenance"]["feature_contract_hash"]
        assert restored["quality"]["state"] == "ACCEPT"
        with pytest.raises(sqlite3.IntegrityError):
            append_shadow_observation(connection, candidate)
    finally:
        connection.close()


def test_shadow_summary_reports_quality_and_feature_coverage(tmp_path):
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    candidate = _candidate()
    try:
        append_shadow_observation(connection, candidate)
        connection.commit()
        summary = summarize_shadow_campaign(connection)
    finally:
        connection.close()
    assert summary["total_observations"] == 1
    assert summary["quality_state_counts"]["ACCEPT"] == 1
    assert summary["by_chain"]["sol"]["ACCEPT"] == 1
    assert summary["feature_coverage"]["liquidity_usd"]["coverage_ratio"] == 1.0
    assert summary["price_coverage"]["coverage_ratio"] == 1.0
    assert summary["market_cap_coverage"]["coverage_ratio"] == 0.0
