from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from time import perf_counter

from m3m3.data_contract import Availability
from m3m3.decision.evidence_provenance_contract_v1 import EVIDENCE_PROVENANCE_VERSION_V1
from m3m3.fusion.materializer_v1 import FUSION_SQLITE_BUSY_SECONDS, FusionCycleCursor, materialize_cycle
from m3m3.ingestion.gmgn.shadow_enrichment_v1 import run_enrichment_cycle, run_forever
from m3m3.ingestion.gmgn.v1 import normalize_gmgn_payload_v1
from m3m3.storage.fused_v1 import open_fused_v1
from m3m3.storage.shadow_v1 import append_shadow_observation, open_shadow_v1


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
AUDIT_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "audit" / "shadow_v1_sources.py"


class TokenInfoClient:
    def __init__(self, payloads):
        self.payloads = payloads
        self.calls = []

    def run(self, args):
        chain = args[args.index("--chain") + 1]
        address = args[args.index("--address") + 1]
        self.calls.append((chain, address))
        return type("Response", (), {"returncode": 0, "stderr": "", "payload": self.payloads[(chain, address)]})()


class FailingSolTokenInfoClient(TokenInfoClient):
    def run(self, args):
        chain = args[args.index("--chain") + 1]
        address = args[args.index("--address") + 1]
        self.calls.append((chain, address))
        if chain == "sol":
            return type("Response", (), {"returncode": 429, "stderr": "rate limit (~22s remaining)", "payload": {}})()
        return type("Response", (), {"returncode": 0, "stderr": "", "payload": self.payloads[(chain, address)]})()


def _payload(name: str):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def _audit_module():
    spec = importlib.util.spec_from_file_location("shadow_v1_sources", AUDIT_SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _append_trench_candidates(connection):
    sol = _payload("gmgn_v1_sol_discovery.json")
    robinhood = {
        "chain": "robinhood",
        "address": "0x1111111111111111111111111111111111111111",
        "liquidity": 0,
        "holder_count": 0,
        "volume_24h": 0,
        "buys_24h": 0,
        "sells_24h": 0,
        "swaps_24h": 0,
        "price": 0,
        "market_cap": 0,
    }
    for payload, chain in ((sol, "sol"), (robinhood, "robinhood")):
        append_shadow_observation(connection, normalize_gmgn_payload_v1(
            payload,
            chain=chain,
            captured_at_utc="2026-01-01T00:00:00Z",
            ingested_at_utc="2026-01-01T00:00:01Z",
            endpoint="GMGN:market/trenches",
        ))
    connection.commit()


def test_enrichment_keeps_token_info_separate_and_extracts_volume_1h(tmp_path):
    sol_info = _payload("gmgn_v1_sol_token_info.json")
    rh_info = _payload("gmgn_v1_robinhood_token_info.json")
    client = TokenInfoClient({
        ("sol", sol_info["address"]): sol_info,
        ("robinhood", rh_info["address"]): rh_info,
    })
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        _append_trench_candidates(connection)
        result = run_enrichment_cycle(connection, client=client, tokens_per_chain=1, request_delay_seconds=0)
        rows = connection.execute(
            "SELECT source_identifier, COUNT(*) AS count FROM shadow_v1_observations GROUP BY source_identifier"
        ).fetchall()
        sol_volume = connection.execute(
            """
            SELECT f.value_json, f.availability FROM shadow_v1_feature_values f
            JOIN shadow_v1_observations o ON o.observation_id=f.observation_id
            WHERE o.chain='sol' AND o.source_identifier='GMGN:token/info' AND f.canonical_name='volume_1h_usd'
            """
        ).fetchone()
        rh_zero = connection.execute(
            """
            SELECT f.availability FROM shadow_v1_feature_values f
            JOIN shadow_v1_observations o ON o.observation_id=f.observation_id
            WHERE o.chain='robinhood' AND o.source_identifier='GMGN:token/info' AND f.canonical_name='price_usd'
            """
        ).fetchone()
    finally:
        connection.close()
    assert result.selected == result.persisted == 2
    assert result.errors == 0
    assert client.calls == [("sol", sol_info["address"]), ("robinhood", rh_info["address"])]
    assert {row["source_identifier"]: row["count"] for row in rows} == {
        "GMGN:market/trenches": 2,
        "GMGN:token/info": 2,
    }
    assert sol_volume["availability"] == Availability.VALUE.value
    assert json.loads(sol_volume["value_json"]) == 80.0
    assert rh_zero["availability"] == Availability.INVALID.value


def test_multi_source_audit_pairs_same_token_and_preserves_zero_evidence(tmp_path):
    sol_info = _payload("gmgn_v1_sol_token_info.json")
    rh_info = _payload("gmgn_v1_robinhood_token_info.json")
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        _append_trench_candidates(connection)
        run_enrichment_cycle(
            connection,
            client=TokenInfoClient({
                ("sol", sol_info["address"]): sol_info,
                ("robinhood", rh_info["address"]): rh_info,
            }),
            tokens_per_chain=1,
            request_delay_seconds=0,
        )
        report = _audit_module().summarize_sources(connection)
    finally:
        connection.close()
    assert report["paired_observations"]["paired_tokens"] == 2
    assert report["volume_1h_coverage_by_source"]["GMGN:market/trenches"]["coverage_ratio"] == 0.0
    assert report["volume_1h_coverage_by_source"]["GMGN:token/info"]["coverage_ratio"] == 1.0
    assert report["zero_comparisons"]["price_usd"]["trenches_zero"] == 1
    assert report["zero_comparisons"]["price_usd"]["token_info_zero"] == 1
    assert report["zero_comparisons"]["market_cap_usd"]["token_info_unknown"] == 1


def test_sol_token_info_failure_does_not_prevent_robinhood_enrichment(tmp_path):
    sol_info = _payload("gmgn_v1_sol_token_info.json")
    rh_info = _payload("gmgn_v1_robinhood_token_info.json")
    connection = open_shadow_v1(tmp_path / "shadow.sqlite")
    try:
        _append_trench_candidates(connection)
        result = run_enrichment_cycle(
            connection,
            client=FailingSolTokenInfoClient({
                ("sol", sol_info["address"]): sol_info,
                ("robinhood", rh_info["address"]): rh_info,
            }),
            tokens_per_chain=1,
            request_delay_seconds=0,
        )
        robinhood_count = connection.execute(
            "SELECT COUNT(*) FROM shadow_v1_observations WHERE chain='robinhood' AND source_identifier='GMGN:token/info'"
        ).fetchone()[0]
    finally:
        connection.close()
    assert result.errors == 1
    assert result.rate_limited
    assert result.persisted == 1
    assert robinhood_count == 1


def test_enrichment_runner_honors_cooperative_stop_file_before_a_new_cycle(tmp_path):
    stop_file = tmp_path / "stop.signal"
    stop_file.write_text("stop\n", encoding="utf-8")
    assert run_forever(
        db_path=tmp_path / "shadow.sqlite",
        log_file=tmp_path / "enrichment.log",
        stop_file=stop_file,
    ) == 0


def test_fusion_can_write_while_the_next_token_info_request_is_in_flight(tmp_path):
    path = tmp_path / "shadow.sqlite3"
    trench = _payload("gmgn_v1_sol_discovery.json")
    info = _payload("gmgn_v1_sol_token_info.json")
    addresses = (trench["address"], "2NKSnoNPoysEdBop4xpYZtkXTWXhPJYaVaRmKuRapump")
    with closing(open_shadow_v1(path)) as db, db:
        append_shadow_observation(db, normalize_gmgn_payload_v1(
            info, chain="sol", captured_at_utc="2026-01-01T00:00:30Z",
            ingested_at_utc="2026-01-01T00:00:30Z", endpoint="GMGN:token/info",
        ))
        for address in addresses:
            append_shadow_observation(db, normalize_gmgn_payload_v1(
                {**trench, "address": address}, chain="sol", captured_at_utc="2026-01-01T00:00:00Z",
                ingested_at_utc="2026-01-01T00:00:01Z", endpoint="GMGN:market/trenches",
            ))
    in_flight, release = Event(), Event()

    class BlockingClient(TokenInfoClient):
        def run(self, args):
            if self.calls:
                in_flight.set()
                assert release.wait(5)
            return super().run(args)

    def enrich():
        with closing(open_shadow_v1(path)) as db:
            return run_enrichment_cycle(
                db, client=BlockingClient({("sol", a): {**info, "address": a} for a in addresses}),
                chains=("sol",), tokens_per_chain=2, sleep=lambda _: None,
            )

    with closing(open_fused_v1(path, timeout=FUSION_SQLITE_BUSY_SECONDS)) as fusion:
        assert fusion.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert fusion.execute("PRAGMA busy_timeout").fetchone()[0] == 100
        cursor = FusionCycleCursor()

        def cycle():
            return materialize_cycle(fusion, cursor=cursor,
                                     evidence_provenance_version=EVIDENCE_PROVENANCE_VERSION_V1)

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(enrich)
            try:
                assert in_flight.wait(5)
                start = perf_counter()
                try:
                    during = cycle().persisted
                finally:
                    print(f"fusion cycle during provider call elapsed_ms={(perf_counter() - start) * 1000:.1f}")
                assert fusion.execute("SELECT COUNT(*) FROM shadow_v1_observations "
                                      "WHERE source_identifier='GMGN:token/info'").fetchone()[0] == 2
            finally:
                release.set()
            result = future.result(timeout=5)
        assert (result.persisted, result.errors) == (2, 0)
        after = cycle().persisted
        assert during > 0 and after > 0
        assert cycle().persisted == 0
        print(f"fusion snapshots persisted during provider call={during}, after={after}")
