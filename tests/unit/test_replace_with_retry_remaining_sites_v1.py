"""Remaining atomic publications use ``replace_with_retry`` (WinError 5 retry).

Covers ``ProspectiveCampaignStateStoreV1.save``, ``wallet_rpc_endurance_v1``
``_write_json`` and ``WalletRpcShadowRuntimeV1._write_telemetry``.  The
transient sharing violation is simulated by patching ``os.replace``; the
helper's own behaviour is covered by ``test_atomic_replace_v1.py``.
"""
from __future__ import annotations

import json
import os
from types import SimpleNamespace

import pytest

from m3m3.campaign import wallet_rpc_endurance_v1
from m3m3.campaign.wallet_rpc_shadow_v1 import WalletRpcShadowRuntimeV1
from m3m3.storage.prospective_campaign_v1 import ProspectiveCampaignStateStoreV1

STATE = {"started_at_utc": "2026-01-01T00:00:00Z", "stopped_at_utc": None,
         "cycle_count": 3, "last_successful_cycle_at_utc": None,
         "error_count": 0}


def _violation(code: int = 5) -> PermissionError:
    error = PermissionError(13, "Access denied")
    error.winerror = code
    return error


def _state_site(tmp_path):
    path = tmp_path / "state.json"
    store = ProspectiveCampaignStateStoreV1(path, tmp_path / "events.jsonl")
    return path, lambda: store.save(STATE), lambda: json.loads(path.read_text("utf-8"))


def _endurance_site(tmp_path):
    path = tmp_path / "out" / "start.json"
    return (path, lambda: wallet_rpc_endurance_v1._write_json(path, {"a": 1}),
            lambda: json.loads(path.read_text("utf-8")))


def _shadow_site(tmp_path):
    path = tmp_path / "out" / "telemetry.json"
    owner = SimpleNamespace(paths=SimpleNamespace(telemetry=path))
    return (path, lambda: WalletRpcShadowRuntimeV1._write_telemetry(owner, {"a": 1}),
            lambda: json.loads(path.read_text("utf-8")))


SITES = pytest.mark.parametrize(
    "site", [_state_site, _endurance_site, _shadow_site],
    ids=["campaign_state_store", "wallet_rpc_endurance", "wallet_rpc_shadow"])


@SITES
def test_transient_sharing_violation_is_retried_then_published(
        tmp_path, monkeypatch, site):
    path, publish, load = site(tmp_path)
    real, calls = os.replace, {"n": 0}

    def flaky(a, b):
        calls["n"] += 1
        if calls["n"] < 3:
            raise _violation(5)
        real(a, b)

    monkeypatch.setattr(os, "replace", flaky)
    monkeypatch.setattr("time.sleep", lambda s: None)
    publish()
    assert calls["n"] == 3
    assert load()
    assert [p.name for p in path.parent.iterdir() if p.suffix == ".tmp"] == []


@SITES
def test_exhaustion_reraises_original_error_and_keeps_old_content(
        tmp_path, monkeypatch, site):
    path, publish, load = site(tmp_path)
    publish()
    before = path.read_bytes()
    original = _violation(5)

    def always(a, b):
        raise original

    clock = {"t": 0.0}

    def sleep(seconds):
        clock["t"] += seconds

    monkeypatch.setattr(os, "replace", always)
    monkeypatch.setattr("time.sleep", sleep)
    monkeypatch.setattr("time.monotonic", lambda: clock["t"])
    with pytest.raises(PermissionError) as raised:
        publish()
    assert raised.value is original
    assert path.read_bytes() == before


@SITES
def test_non_sharing_permission_error_is_not_retried(tmp_path, monkeypatch, site):
    _, publish, _ = site(tmp_path)
    calls = {"n": 0}

    def boom(a, b):
        calls["n"] += 1
        raise PermissionError(13, "plain permission error")

    monkeypatch.setattr(os, "replace", boom)
    with pytest.raises(PermissionError):
        publish()
    assert calls["n"] == 1
