from __future__ import annotations

import json
from pathlib import Path
import sqlite3

from m3m3.dashboard import read_model_v1
from m3m3.dashboard.read_model_v1 import chain_aliases_v1, token_identity_index_v1

SOL = "A6KNewzKZ2QhVxNkwReyZuaRNWgKJenah1PWUz9pump"
EVM = "0xA8B2C3D4E5F60718293A4B5C6D7E8F9012345678"


def _market(tmp_path: Path) -> Path:
    path = tmp_path / "shadow.sqlite3"
    with sqlite3.connect(path) as connection:
        for table in ("shadow_v1_raw_evidence", "gecko_shadow_v1_raw_evidence"):
            connection.execute(f"CREATE TABLE {table}(raw_hash TEXT, canonical_raw_json TEXT)")
        connection.execute("INSERT INTO shadow_v1_raw_evidence VALUES('a', ?)", (json.dumps({"data": {"pump": [{
            "address": SOL, "name": "Free Runner", "symbol": "PUMPFUN",
            "logo": "https://gmgn.ai/external-res/abc.webp", "website": "", "telegram": "https://t.me/run",
            "twitter": "@runner_x",
        }]}}),))
        connection.execute("INSERT INTO gecko_shadow_v1_raw_evidence VALUES('b', ?)", (json.dumps({"included": [{
            "id": f"robinhood_{EVM}", "type": "token", "attributes": {
                "address": EVM, "name": "Robin", "symbol": "RBN",
                "image_url": "https://tracker.example/pixel.png",
            },
        }]}),))
    return path


def _query(path, sql, parameters=()):
    with sqlite3.connect(path) as connection:
        return connection.execute(sql, tuple(parameters)).fetchall()


def test_identity_index_reads_provider_evidence_and_filters_logo_hosts(tmp_path, monkeypatch):
    monkeypatch.setattr(read_model_v1, "_IDENTITY_CACHE", {})
    path = _market(tmp_path)
    index = token_identity_index_v1(path, _query)
    assert index[SOL] == {
        "name": "Free Runner", "symbol": "PUMPFUN",
        "logo_url": "https://gmgn.ai/external-res/abc.webp",
        "telegram_url": "https://t.me/run", "twitter_username": "runner_x",
    }
    # EVM keys are case-insensitive; logos from unknown hosts are dropped.
    assert index[EVM.lower()] == {"name": "Robin", "symbol": "RBN"}


def test_identity_index_is_incremental(tmp_path, monkeypatch):
    monkeypatch.setattr(read_model_v1, "_IDENTITY_CACHE", {})
    path = _market(tmp_path)
    calls = []

    def counting(path_, sql, parameters=()):
        calls.append(parameters[0])
        return _query(path_, sql, parameters)

    token_identity_index_v1(path, counting)
    token_identity_index_v1(path, counting)
    assert calls == [0, 0, 1, 1]


def test_solana_chain_aliases_match_gecko_storage():
    assert chain_aliases_v1("solana") == ("solana", "sol")
    assert chain_aliases_v1("Robinhood") == ("robinhood",)
