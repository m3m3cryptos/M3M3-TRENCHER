from contextlib import closing, contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
from threading import Thread
from time import perf_counter

from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPathsV1
from m3m3.dashboard.read_model_v1 import DashboardReadModelV1
from m3m3.dashboard.server import create_handler
from m3m3.storage.feature_evidence_v1 import SCHEMA_SQL as EVIDENCE_SCHEMA
from m3m3.storage.fused_v1 import FUSED_SCHEMA_SQL
from m3m3.storage.gecko_shadow_v1 import SCHEMA_SQL as GECKO_SCHEMA_SQL
from m3m3.storage.outcome_observation_v1 import SCHEMA_SQL as OUTCOME_SCHEMA
from m3m3.storage.shadow_decision_ledger_v1 import SCHEMA_SQL as LEDGER_SCHEMA
from m3m3.storage.shadow_v1 import SHADOW_SCHEMA_SQL


RUN = "calibration-24h-synthetic"
T0 = "2026-11-24T12:00:00.000000Z"


@contextmanager
def store(path, schema):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(schema)
        yield db


def campaign(root):
    paths = CampaignPathsV1(RUN, root)
    paths.root.mkdir(parents=True)
    (paths.root / "contract.json").write_text(json.dumps({
        "chains": ["solana", "robinhood"],
        "policy": {"cycle_interval_seconds": 60, "gmgn_max_requests_per_minute": 60,
                   "admitted_token_watch": {"provider": "coingecko-demo"}},
    }), encoding="utf-8")
    (paths.root / "lifecycle.json").write_text('{"state":"RUNNING"}', encoding="utf-8")
    return paths


def ledger(paths, chain):
    return paths.runtime_root(chain) / "ledger/shadow-decisions.sqlite3"


def insert_ledger(db, chain, values):
    db.executemany("""
        INSERT INTO shadow_decision_ledger_v1 VALUES
        (?, ?, ?, 'mainnet', ?, ?, ?, ?, 'ALLOW', '{}', ?, '', ?, 'm3m3-shadow-decision-ledger-entry/v1', 1)
    """, [(seq, f"{chain}-{seq}", chain, address, f"e{seq}", stamp, decision, stamp, str(seq))
          for seq, address, stamp, decision in values])


def test_campaign_feed_filters_and_details_cover_both_ledgers(tmp_path):
    paths = campaign(tmp_path)
    with store(ledger(paths, "solana"), LEDGER_SCHEMA) as db:
        insert_ledger(db, "solana", [
            (1, "Same", "2026-11-24T11:00:00Z", "WATCH"),
            (2, "same", "2026-11-24T11:30:00Z", "WATCH"),
            (3, "Same", "2026-11-24T13:00:00Z", "SKIP"),
        ])
    with store(ledger(paths, "robinhood"), LEDGER_SCHEMA) as db:
        insert_ledger(db, "robinhood", [(1, "Same", "2026-11-24T11:45:00Z", "BUY")])
    model = DashboardReadModelV1(tmp_path, RUN)
    feed = model.tokens(limit=1)
    assert feed["filters"] == {"chains": ["robinhood", "solana"], "decisions": ["BUY", "SKIP", "WATCH"]}
    latest, = feed["tokens"]
    assert (latest["analytical_decision"], latest["evaluation_count"], latest["chain"]) == ("SKIP", 2, "solana")
    robin, = model.tokens(chain="ROBINHOOD", decision="BUY")["tokens"]
    assert robin["id"] != latest["id"]
    assert model.token(robin["id"])["chain"] == "robinhood"
    watch, = model.tokens(decision="WATCH")["tokens"]
    assert watch["address"] == "same"
    assert model.status()["counts"]["decisions"] == 4
    assert model.analytics()["distributions"]["decision"] == {"BUY": 1, "SKIP": 1, "WATCH": 2}
    assert model.decisions()["reason_sample_size"] == 4


def test_campaign_outcomes_preserve_missing_and_follow_latest_task(tmp_path):
    paths = campaign(tmp_path)
    for chain, status in (("solana", "COMPLETE"), ("robinhood", "MISSING_INPUT")):
        outcome = paths.prospective_root(chain) / "outcomes/state/outcomes.sqlite3"
        with store(outcome, OUTCOME_SCHEMA) as db:
            db.execute("""INSERT INTO outcome_observation_task_v1 VALUES
                ('task','l','e',?,'mainnet','a',300,?,'policy','RECORDED',2,'current',NULL,?,?,'v1')""",
                       (chain, T0, T0, T0))
            for index, observation, state in ((1, "initial", "MISSING_INPUT"), (2, "current", status)):
                db.execute("""INSERT INTO outcome_observation_v1 VALUES
                    (?,?,'l','e',?,'mainnet','a',300,'WATCH','ALLOW',?,NULL,NULL,?,?,'hash','{}',
                     'm3m3-outcome-observation/v1')""", (index, observation, chain, state, T0, T0))
    model = DashboardReadModelV1(tmp_path, RUN)
    horizons = model.outcomes()["horizons"]
    assert horizons["300"]["counts"] == {"COMPLETE": 1, "MISSING_INPUT": 1}
    assert horizons["300"]["chains"]["robinhood"]["status"] == "MISSING"
    assert horizons["300"]["coverage_ratio"] == 0.5
    assert horizons["600"]["status"] == "MISSING" and horizons["600"]["count"] is None
    outcome.unlink()
    partial = model.outcomes()["horizons"]["300"]
    assert partial["status"] == "PARTIAL" and partial["count"] is None
    assert partial["chains"]["robinhood"]["count"] is None


def test_campaign_watch_provider_combines_report_and_durable_requests(tmp_path):
    paths = campaign(tmp_path)
    paths.admitted_watch_report.parent.mkdir()
    paths.admitted_watch_report.write_text(json.dumps({
        "provider": "coingecko-demo", "as_of_utc": T0, "last_request": {"status": "RATE_LIMITED"},
        "covered_horizons_60s": 4, "covered_horizons_120s": 8, "requests_reserved_total": 4,
        "last_observation": {"source_observed_at_utc": T0},
    }), encoding="utf-8")
    with store(paths.feature_root / "feature-evidence.sqlite3", EVIDENCE_SCHEMA) as db:
        db.execute("CREATE TABLE admitted_watch_request_v1(status TEXT, finished_at TEXT)")
        db.executemany("INSERT INTO admitted_watch_request_v1 VALUES(?,?)", [
            (status, T0) for status in ("RECEIVED", "FAILED", "RATE_LIMITED", "INTERRUPTED")
        ])
    providers = {row["provider_name"]: row for row in DashboardReadModelV1(tmp_path, RUN).providers()["providers"]}
    watch = providers["coingecko-demo"]
    assert (watch["status"], watch["requests"], watch["rate_limits"]) == ("DEGRADED", 3, 1)
    assert (watch["covered_horizons_60s"], watch["covered_horizons_120s"]) == (4, 8)
    assert watch["last_observation_at_utc"] == T0
    assert providers["gmgn"]["campaign_requests_per_minute"] == 60


def test_feed_cache_reuses_same_version_and_invalidates_both_ledgers(tmp_path, monkeypatch):
    paths = campaign(tmp_path)
    for chain in ("solana", "robinhood"):
        with store(ledger(paths, chain), LEDGER_SCHEMA) as db:
            insert_ledger(db, chain, [(1, "token-1", T0, "WATCH")])
    with store(paths.market_db, FUSED_SCHEMA_SQL + GECKO_SCHEMA_SQL + SHADOW_SCHEMA_SQL):
        pass
    with store(paths.feature_root / "feature-evidence.sqlite3", EVIDENCE_SCHEMA):
        pass
    loads = []
    compute = DashboardReadModelV1._tokens_uncached

    def counted(model, *args):
        loads.append(1)
        return compute(model, *args)

    monkeypatch.setattr(DashboardReadModelV1, "_tokens_uncached", counted)
    model = DashboardReadModelV1(tmp_path, RUN)
    assert model.tokens()["count"] == 2
    assert model.select_run(RUN).tokens()["count"] == 2
    assert len(loads) == 1
    with store(ledger(paths, "robinhood"), LEDGER_SCHEMA) as db:
        insert_ledger(db, "robinhood", [(2, "token-2", T0, "WATCH")])
    assert model.tokens()["count"] == 3
    assert len(loads) == 2
    for direction in ("asc", "desc"):
        assert model.tokens(sort="fdv", direction=direction)["count"] == 3
        assert model.select_run(RUN).tokens(sort="fdv", direction=direction)["count"] == 3
    assert len(loads) == 4
    with store(ledger(paths, "solana"), LEDGER_SCHEMA) as db:
        insert_ledger(db, "solana", [(2, "token-2", T0, "WATCH")])
    assert model.tokens(sort="fdv", direction="asc")["count"] == 4
    assert len(loads) == 5


def test_live_campaign_reads_writer_wal_without_creating_sidecars(tmp_path):
    paths = campaign(tmp_path)
    db_path = ledger(paths, "robinhood")
    with store(db_path, LEDGER_SCHEMA) as db:
        db.execute("PRAGMA journal_mode=WAL")
        insert_ledger(db, "robinhood", [(1, "token-1", T0, "WATCH")])
        db.commit()
        model = DashboardReadModelV1(tmp_path, RUN)
        assert model.tokens()["count"] == 1
        assert model.tokens(sort="score", direction="asc")["count"] == 1
        assert model.token("robinhood:mainnet:token-1") is not None
        # The model and its caches remain alive across both requests.
        assert db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() == (0, 0, 0)
    files_before = {path.name for path in db_path.parent.iterdir()}
    assert files_before == {db_path.name}
    assert model.tokens()["status"] == "UNAVAILABLE"
    assert model.tokens(sort="score", direction="asc")["status"] == "UNAVAILABLE"
    assert {path.name for path in db_path.parent.iterdir()} == files_before


def large_campaign(root: Path) -> None:
    paths = campaign(root)
    numbers = "WITH RECURSIVE series(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM series WHERE n<?)"
    stamp = "strftime('%Y-%m-%dT%H:%M:%S',1795450000+"
    snapshot = '{"features":{"price_usd":{"availability":"VALUE","value":1.23}}}'
    with store(paths.market_db, FUSED_SCHEMA_SQL + GECKO_SCHEMA_SQL + SHADOW_SCHEMA_SQL) as db:
        db.execute(f"""
            INSERT INTO fused_v1_snapshots {numbers}
            SELECT n, CASE WHEN n%2=0 THEN 'solana' ELSE 'robinhood' END,
                   printf('Token%040d',(n/2)%2000), {stamp}n/3,'unixepoch')||'.000000Z',
                   'v1','v1','policy',120,'contract','PARTIAL',0.5,0.5,0.5,'{{}}','[]',?,'v1'
            FROM series
        """, (240000, snapshot))
        db.execute(f"""
            INSERT INTO gecko_shadow_v1_observations(
                observation_id,raw_hash,chain,network,view,pool_id,pool_address,base_token_address,
                base_token_symbol,base_token_name,observed_at_utc,provider_source,freshness,raw_reference,schema_version)
            {numbers}
            SELECT n,'raw',CASE WHEN n%2=0 THEN 'sol' ELSE 'robinhood' END,'mainnet','trending','pool',n,
                   printf('Token%040d',(n/2)%2000),'TKN','Synthetic', {stamp}n/3,'unixepoch')||'.000000Z',
                   'gecko','LIVE','raw','v1' FROM series
        """, (240000,))
    with store(paths.feature_root / "feature-evidence.sqlite3", EVIDENCE_SCHEMA) as db:
        db.execute(f"""
            INSERT INTO feature_evidence_snapshot_v1 {numbers}
            SELECT n,n,'holder',CASE WHEN n%2=0 THEN 'solana' ELSE 'robinhood' END,'mainnet',
                   printf('Token%040d',(n/2)%2000), {stamp}n/3,'unixepoch')||'.000000Z',
                   ?,?,?,'fixture','gmgn',n,'PARTIAL',0.5,
                   '{{"component_name":"holder","availability":"PARTIAL","normalized_feature_values":{{"holder_count":4}}}}',
                   'v1' FROM series
        """, (240000, T0, T0, T0))
    for chain in ("solana", "robinhood"):
        with store(ledger(paths, chain), LEDGER_SCHEMA) as db:
            db.execute(f"""
                INSERT INTO shadow_decision_ledger_v1 {numbers}
                SELECT n,n,?,'mainnet',printf('Token%040d',n%2000),n,
                       {stamp}n,'unixepoch')||'.000000Z','WATCH','ALLOW','{{}}',?, '', n,
                       'm3m3-shadow-decision-ledger-entry/v1',1 FROM series
            """, (43200, chain, T0))


def time_feed(model, *, timeout=10):
    with ThreadingHTTPServer(("127.0.0.1", 0), create_handler(model)) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        try:
            with closing(HTTPConnection("127.0.0.1", server.server_port, timeout=timeout)) as connection:
                start = perf_counter()
                connection.request("GET", f"/api/v1/tokens?limit=50&run_id={RUN}")
                response = connection.getresponse()
                body = response.read()
                elapsed = perf_counter() - start
                assert response.status == 200, body
                return elapsed, json.loads(body)
        finally:
            server.shutdown()
            thread.join(timeout=2)


def test_large_campaign_cold_tokens_http_under_two_seconds(tmp_path):
    large_campaign(tmp_path)
    elapsed, payload = time_feed(DashboardReadModelV1(tmp_path, RUN))
    print(f"cold tokens endpoint: {elapsed:.3f}s")
    assert elapsed < 2.0
    tokens = payload["tokens"]
    assert len({token["id"] for token in tokens}) == 50
    assert {token["chain"] for token in tokens} == {"solana", "robinhood"}
    assert all(token["market"]["price_usd"] == 1.23 and token["symbol"] == "TKN" for token in tokens)
    assert all(token["insights"]["holder_count"] == 4 and token["evaluation_count"] > 1 for token in tokens)
