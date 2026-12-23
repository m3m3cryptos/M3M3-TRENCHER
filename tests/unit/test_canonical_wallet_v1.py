from dataclasses import replace
from decimal import Decimal, localcontext
import ast
import hashlib
from pathlib import Path
import sqlite3

import pytest

from m3m3.events import CanonicalWalletEventV1, WalletEventAdapterV1
from m3m3.events.wallet_v1 import evidence_hash
from m3m3.storage.wallet_events_v1 import WalletEventStoreV1
from m3m3.wallet_intelligence.activity import activity_timeline, wallet_activity
from m3m3.capital_migration import detect_canonical_migrations, detect_migrations
from m3m3.dev_reputation.activity import developer_activity
from m3m3.wallet_graph.activity import FUTURE_RELATION_TYPES_V1, graph_activity

RAW = b'{"fixture":"wallet-activity"}'


def event(**changes):
    values = dict(chain="sol", tx_hash="tx", event_index=0, wallet_address="w1",
                  token_address="A", block_timestamp_utc="2026-09-01T00:00:00Z",
                  observed_at_utc="2026-09-01T00:00:01Z", event_type="BUY",
                  token_amount=Decimal("12.123456789012345678"), token_decimals=18,
                  source_identifier="fixture:v1", source_event_id="source-0",
                  raw_evidence_hash=evidence_hash(RAW))
    return CanonicalWalletEventV1(**(values | changes))


def test_identity_is_provider_independent_and_versioned():
    original = event()
    identity = '["canonical-wallet-event/v1","sol","tx",0,"w1","A","BUY"]'
    assert original.event_id == hashlib.sha256(identity.encode()).hexdigest()
    assert replace(original, source_identifier="other", source_event_id="other-id",
                   observed_at_utc="2026-09-02T00:00:00Z", usd_value=Decimal(10)).event_id == original.event_id
    variants = [original, event(chain="eth"), event(event_index=1), event(wallet_address="w2"),
                event(token_address="B"), event(event_type="SELL"), event(tx_hash="tx2")]
    assert len({e.event_id for e in variants}) == len(variants)


@pytest.mark.parametrize("kind", ["BUY", "SELL", "TRANSFER_IN", "TRANSFER_OUT"])
def test_round_trip_all_event_types(kind):
    original = event(event_type=kind, native_amount=Decimal("0"), usd_value=None,
                     liquidity_usd=Decimal("1.234"), counterparty_address="w2")
    restored = CanonicalWalletEventV1.from_dict(original.to_dict())
    assert restored == original
    assert restored.native_amount == 0 and restored.usd_value is None
    assert restored.token_amount == Decimal("12.123456789012345678")


@pytest.mark.parametrize("changes", [
    {"event_index": -1}, {"event_index": True}, {"token_decimals": -1},
    {"block_number": 1.5}, {"chain": "SOL"}, {"wallet_address": " "},
    {"token_amount": 0.1}, {"token_amount": Decimal("NaN")},
    {"usd_value": Decimal("Infinity")}, {"native_amount": Decimal(-1)},
    {"event_type": "FUNDING"}, {"schema_version": "v2"},
    {"block_timestamp_utc": "2026-09-01T00:00:00"}, {"raw_evidence_hash": "invalid"},
    {"source_event_id": ""}, {"counterparty_address": ""},
])
def test_validation(changes):
    with pytest.raises(ValueError):
        event(**changes)


def test_normalizes_timezone_and_preserves_unknown_amounts():
    e = event(block_timestamp_utc="2026-09-01T02:00:00+02:00", token_amount=None, token_decimals=None)
    assert e.block_timestamp_utc == "2026-09-01T00:00:00.000000Z"
    assert e.token_amount is None and e.token_decimals is None


def test_storage_reload_queries_and_evidence(tmp_path):
    path = tmp_path / "wallets.sqlite"
    rows = [event(), event(event_index=1, event_type="SELL", usd_value=Decimal(0)),
            event(chain="eth", wallet_address="w2", token_address="B",
                  block_timestamp_utc="2026-09-01T00:01:00Z")]
    with WalletEventStoreV1(path) as store:
        for row in rows:
            store.append(row, RAW)
        with pytest.raises(sqlite3.IntegrityError):
            store.append(rows[0], RAW)
        with pytest.raises(sqlite3.IntegrityError):
            store.append(replace(rows[0], usd_value=Decimal(100)), RAW)
        with pytest.raises(ValueError):
            store.append(event(tx_hash="bad"), b"wrong evidence")
    with WalletEventStoreV1(path) as store:
        assert set(store.query()) == set(rows)
        assert store.raw_evidence(rows[0].raw_evidence_hash) == RAW
        assert store.raw_evidence("missing") is None
        assert set(store.query(wallet="w1", token="A")) == set(rows[:2])
        assert store.query(chain="eth") == [rows[2]]
        assert store.query(token="B") == [rows[2]]
        assert store.query(wallet="w2") == [rows[2]]
        assert len(store.query(tx_hash="tx")) == 3
        assert store.query(tx_hash="absent") == []
        assert set(store.query(start="2026-09-01T02:00:00+02:00", end="2026-09-01T00:01:00Z")) == set(rows[:2])
        assert store.query(start="2026-09-01T00:01:00Z") == [rows[2]]


@pytest.mark.parametrize("table", ["wallet_event_v1_events", "wallet_event_v1_evidence"])
@pytest.mark.parametrize("operation", ["UPDATE", "DELETE"])
def test_sql_append_only(tmp_path, table, operation):
    path = tmp_path / "events.db"
    with WalletEventStoreV1(path) as store:
        store.append(event(), RAW)
    with sqlite3.connect(path) as connection:
        sql = f"DELETE FROM {table}" if operation == "DELETE" else f"UPDATE {table} SET raw_hash=raw_hash"
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute(sql)


def test_failed_append_rolls_back_new_evidence(tmp_path):
    with WalletEventStoreV1(tmp_path / "events.db") as store:
        store.append(event(), RAW)
        other_raw = b"new observation"
        with pytest.raises(sqlite3.IntegrityError):
            store.append(event(raw_evidence_hash=evidence_hash(other_raw)), other_raw)
        assert store.raw_evidence(evidence_hash(other_raw)) is None


def test_replace_cannot_bypass_append_only_guards(tmp_path):
    path = tmp_path / "events.db"
    with WalletEventStoreV1(path) as store:
        store.append(event(), RAW)
    with sqlite3.connect(path) as connection:
        with pytest.raises(sqlite3.IntegrityError, match="duplicate"):
            connection.execute("INSERT OR REPLACE INTO wallet_event_v1_events SELECT * FROM wallet_event_v1_events")
        with pytest.raises(sqlite3.IntegrityError, match="conflicting"):
            connection.execute("INSERT OR REPLACE INTO wallet_event_v1_evidence VALUES (?,?)", (evidence_hash(RAW), b"changed"))
    with WalletEventStoreV1(path) as store:
        assert store.query() == [event()]
        assert store.raw_evidence(evidence_hash(RAW)) == RAW


def test_fixture_adapter_boundary_can_emit_multiple_legs(tmp_path):
    class FixtureAdapter:
        def normalize(self, raw: bytes, *, observed_at_utc: str):
            return [event(event_index=index, event_type=kind, observed_at_utc=observed_at_utc,
                          source_event_id=f"fixture-{index}", raw_evidence_hash=evidence_hash(raw))
                    for index, kind in enumerate(("TRANSFER_IN", "TRANSFER_OUT"))]

    adapter: WalletEventAdapterV1 = FixtureAdapter()
    rows = list(adapter.normalize(RAW, observed_at_utc="2026-09-01T00:00:01Z"))
    with WalletEventStoreV1(tmp_path / "fixture.db") as store:
        for row in rows:
            store.append(row, RAW)
        assert set(store.query()) == set(rows)


def test_refuses_existing_application_db_without_mutation(tmp_path):
    path = tmp_path / "protected.db"
    with sqlite3.connect(path) as connection:
        connection.executescript("CREATE TABLE shadow_v1_observations(id TEXT); INSERT INTO shadow_v1_observations VALUES ('s');"
                                 "CREATE TABLE fused_v1_snapshots(id TEXT); INSERT INTO fused_v1_snapshots VALUES ('f');")
    before = path.read_bytes()
    with pytest.raises(ValueError, match="dedicated"):
        WalletEventStoreV1(path)
    assert path.read_bytes() == before
    with WalletEventStoreV1(tmp_path / "separate.db") as store:
        store.append(event(), RAW)
    assert path.read_bytes() == before


def test_deterministic_flow_transfers_and_timeline():
    rows = [event(usd_value=Decimal(20), token_amount=Decimal(10)),
            event(event_index=1, event_type="SELL", usd_value=Decimal(8), token_amount=Decimal(4)),
            event(event_index=2, event_type="TRANSFER_IN", token_amount=Decimal(3)),
            event(event_index=3, event_type="TRANSFER_OUT", token_amount=Decimal(2),
                  block_timestamp_utc="2026-09-01T00:01:00Z")]
    expected = wallet_activity(rows, chain="sol", wallet="w1", token="A")
    assert expected == wallet_activity(list(reversed(rows)) + [rows[0]], chain="sol", wallet="w1", token="A")
    assert (expected.buy_volume_usd, expected.sell_volume_usd, expected.net_flow_usd) == (20, 8, 12)
    assert expected.net_token_flow == 7
    assert expected.activity_count == 4 and expected.unique_tokens == ("A",)
    assert expected.first_seen == rows[0].block_timestamp_utc
    assert expected.last_seen == rows[-1].block_timestamp_utc
    assert wallet_activity(rows, chain="sol", wallet="w1").net_token_flow is None
    assert wallet_activity(rows, chain="eth", wallet="w1").activity_count == 0


def test_unknown_flow_is_not_zero_and_tokens_are_not_added_across_assets():
    rows = [event(), event(event_index=1, token_address="B", usd_value=Decimal(0), token_amount=None)]
    result = wallet_activity(rows, chain="sol", wallet="w1")
    assert result.buy_volume_usd is None and result.net_flow_usd is None
    assert result.sell_volume_usd == 0 and result.net_token_flow is None
    assert result.unique_tokens == ("A", "B")
    assert wallet_activity(rows, chain="sol", wallet="w1", token="B").net_token_flow is None
    empty = wallet_activity([], chain="sol", wallet="w1")
    assert empty.first_seen is None and empty.last_seen is None and empty.activity_count == 0
    with pytest.raises(ValueError, match="conflicting"):
        activity_timeline([rows[0], replace(rows[0], usd_value=Decimal(1))])


def test_flow_decimal_precision_is_independent_of_global_context():
    rows = [event(usd_value=Decimal("12345678901234567890.123456789")),
            event(event_index=1, event_type="SELL", usd_value=Decimal("12345678901234567890"))]
    with localcontext() as context:
        context.prec = 3
        assert wallet_activity(rows, chain="sol", wallet="w1").net_flow_usd == Decimal("0.123456789")


def test_cme_canonical_parity_and_event_references():
    rows = [event(event_type="SELL", usd_value=Decimal(100)),
            event(event_index=1, token_address="B", usd_value=Decimal(90),
                  block_timestamp_utc="2026-09-01T00:01:00Z")]
    legacy = [{"chain": e.chain, "wallet": e.wallet_address, "token": e.token_address,
               "timestamp": e.block_timestamp_utc, "event_type": e.event_type,
               "amount_usd": float(e.usd_value), "tx_hash": e.tx_hash} for e in rows]
    result = detect_canonical_migrations(rows, min_wallets=1)
    baseline = detect_migrations(legacy, min_wallets=1)
    assert {k: v for k, v in result[0].items() if k != "evidence"} == {k: v for k, v in baseline[0].items() if k != "evidence"}
    transition = result[0]["evidence"]["transitions"][0]
    assert transition["sell_event_id"] == rows[0].event_id
    assert transition["buy_event_id"] == rows[1].event_id
    assert transition["sell_raw_evidence_hash"] == evidence_hash(RAW)
    assert transition["sell_tx"] == "tx"
    assert detect_canonical_migrations(rows, window_seconds=59, min_wallets=1) == []
    assert detect_canonical_migrations([rows[0], replace(rows[1], chain="eth")], min_wallets=1) == []
    assert detect_canonical_migrations([rows[0], replace(rows[1], wallet_address="w2")], min_wallets=1) == []
    assert detect_canonical_migrations([event(event_type="TRANSFER_IN")]) == []
    with pytest.raises(ValueError, match="known usd_value"):
        detect_canonical_migrations([event()])


def test_cme_explicit_zero_retains_legacy_policy_and_thresholds():
    rows = [event(event_type="SELL", usd_value=Decimal(0)),
            event(event_index=1, token_address="B", usd_value=Decimal(0))]
    result = detect_canonical_migrations(rows, min_wallets=1)
    assert result[0]["capital_usd"] == 0
    assert detect_canonical_migrations(rows, min_wallets=1, min_capital_usd=1) == []
    assert detect_canonical_migrations(rows, min_wallets=2) == []


def test_module_integration_does_not_infer_roles_or_relations():
    e = event(event_type="TRANSFER_OUT", counterparty_address="w2")
    assert graph_activity([e])[0].event is e
    assert len(FUTURE_RELATION_TYPES_V1) == 6
    result = developer_activity([e], chain="sol", developer_address="w1")
    assert result.activity_count == 1
    assert developer_activity([e], chain="sol", developer_address="unknown").activity_count == 0


def test_new_core_has_no_provider_or_live_imports():
    root = Path(__file__).resolve().parents[2] / "src" / "m3m3"
    files = ["events/wallet_v1.py", "storage/wallet_events_v1.py", "wallet_intelligence/activity.py",
             "capital_migration/canonical.py", "dev_reputation/activity.py", "wallet_graph/activity.py"]
    forbidden = {"helius", "solana", "robinhood", "gmgn", "requests", "httpx", "scanner", "campaign", "fusion"}
    for relative in files:
        tree = ast.parse((root / relative).read_text())
        for node in ast.walk(tree):
            names = [alias.name for alias in node.names] if isinstance(node, ast.Import) else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            assert all(not (set(name.lower().split(".")) & forbidden) for name in names)
