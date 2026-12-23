from __future__ import annotations

from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3

from m3m3.dashboard.fixture_v1 import FixtureReadModelV1
from m3m3.dashboard.read_model_v1 import (
    ACTIVITY_FILTERS, DashboardReadModelV1, ENGINE_DEPENDENCIES,
    validate_dashboard_payload_v1,
)
from m3m3.dashboard.server import API_ROUTES, STATIC_ROOT


def _evidence_model(tmp_path: Path) -> DashboardReadModelV1:
    run_id = "command-center-run"
    root = tmp_path / "data/shadow/feature_evidence/v6_8_9" / run_id
    root.mkdir(parents=True)
    connection = sqlite3.connect(root / "feature-evidence.sqlite3")
    connection.executescript("""
        CREATE TABLE feature_evidence_acquisition_plan_v1(
          acquisition_id TEXT PRIMARY KEY,created_at_utc TEXT,trigger_reason TEXT,
          queue_ordinal INTEGER,policy_digest TEXT,plan_json TEXT,plan_digest TEXT);
        CREATE TABLE feature_evidence_snapshot_v1(
          snapshot_id TEXT PRIMARY KEY,acquisition_id TEXT,component_name TEXT,
          chain TEXT,network TEXT,token_address TEXT,evaluated_at_utc TEXT,
          observed_at_utc TEXT,materialized_at_utc TEXT,source_cutoff_utc TEXT,
          source TEXT,provider TEXT,source_identity TEXT,availability TEXT,
          quality REAL,payload_json TEXT,schema_version TEXT);
        CREATE TABLE feature_evidence_provider_health_v1(
          sequence INTEGER PRIMARY KEY,provider_name TEXT,observed_at_utc TEXT,
          status_json TEXT,status_digest TEXT);
    """)
    candidate = {
        "chain": "solana", "network": "mainnet",
        "token_address": "So11111111111111111111111111111111111111112",
    }
    connection.execute(
        "INSERT INTO feature_evidence_acquisition_plan_v1 VALUES(?,?,?,?,?,?,?)",
        ("acq-1", "2026-10-23T12:00:00Z", "MARKET_ACTIVITY_CANDIDATE", 1,
         "policy", json.dumps({"candidate": candidate}), "plan"),
    )
    snapshot = {
        "snapshot_id": "snap-1", "acquisition_id": "acq-1",
        "component_name": "security", "chain": "solana", "network": "mainnet",
        "token_address": candidate["token_address"],
        "evaluated_at_utc": "2026-10-23T12:00:03Z",
        "observed_at_utc": "2026-10-23T12:00:02Z",
        "materialized_at_utc": "2026-10-23T12:00:03Z",
        "source_cutoff_utc": "2026-10-23T12:00:02Z",
        "source": "solana_rpc_mint_account", "provider": "solana_rpc",
        "availability": "AVAILABLE", "quality": .9,
        "normalized_feature_values": {"mint_authority_disabled": True},
        "reason_codes": ["SOLANA_MINT_ACCOUNT_CHECKS"],
    }
    connection.execute(
        "INSERT INTO feature_evidence_snapshot_v1 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        ("snap-1", "acq-1", "security", "solana", "mainnet",
         candidate["token_address"], "2026-10-23T12:00:03Z",
         "2026-10-23T12:00:02Z", "2026-10-23T12:00:03Z",
         "2026-10-23T12:00:02Z", "solana_rpc_mint_account", "solana_rpc",
         "acq-1:security:final", "AVAILABLE", .9, json.dumps(snapshot),
         "m3m3-feature-evidence-snapshot/v1"),
    )
    connection.execute(
        "INSERT INTO feature_evidence_provider_health_v1 VALUES(?,?,?,?,?)",
        (1, "solana_rpc", "2026-10-23T12:00:04Z",
         json.dumps({"status": "DEGRADED", "health": {"consecutive_failures": 1}}),
         "health-1"),
    )
    connection.commit(); connection.close()
    return DashboardReadModelV1(tmp_path, run_id)


def test_fixture_exposes_command_center_contracts():
    model = FixtureReadModelV1()
    for endpoint in ("activity", "analytics", "engines"):
        payload = getattr(model, endpoint)()
        validate_dashboard_payload_v1(endpoint, payload)
        assert payload["status"] == "AVAILABLE"


def test_fixture_is_explicitly_synthetic_and_demonstrates_transitions():
    model = FixtureReadModelV1()
    assert model.activity()["fixture_synthetic"] is True
    assert model.analytics()["fixture_synthetic"] is True
    types = {event["type"] for event in model.activity()["events"]}
    assert {"TOKEN_DISCOVERED", "GMGN_ENRICHMENT", "PROVIDER_DEGRADED",
            "PROVIDER_RECOVERED", "DECISION"} <= types
    assert model.tokens()["tokens"][0]["fixture_synthetic"] is True


def test_activity_is_deterministic_bounded_and_filterable(tmp_path):
    model = _evidence_model(tmp_path)
    first = model.activity(limit=2)
    second = model.activity(limit=2)
    assert first == second
    assert first["count"] == 2
    assert tuple(first["filters"]) == ACTIVITY_FILTERS
    assert {event["category"] for event in model.activity()["events"]} <= set(ACTIVITY_FILTERS)
    assert all(event["run_id"] == "command-center-run" for event in first["events"])


def test_evidence_only_feed_and_detail_do_not_invent_decisions(tmp_path, monkeypatch):
    model = _evidence_model(tmp_path)
    feed = model.tokens()
    assert feed["status"] == "AVAILABLE" and feed["count"] == 1
    token = feed["tokens"][0]
    assert token["analytical_decision"] == "UNAVAILABLE"
    assert token["risk_verdict"] == "UNAVAILABLE"
    assert token["aggregate_score"] is None
    assert token["component_statuses"]["security"] == "AVAILABLE"
    detail = model.token(token["id"])
    assert detail is not None
    assert detail["component_panels"]["migration"]["status"] == "MISSING"
    assert detail["component_panels"]["security"]["source_cutoff"] <= detail["timestamp"]
    monkeypatch.setattr("m3m3.dashboard.read_model_v1._TOKEN_FEED_BATCH_SIZE", 1)
    with closing(sqlite3.connect(model._feature_evidence_path)) as db, db:
        db.execute("""
            INSERT INTO feature_evidence_acquisition_plan_v1 VALUES
              ('acq-2','2026-10-23T12:01:00Z','MARKET_ACTIVITY_CANDIDATE',2,'policy',?,'plan-2')
        """, (json.dumps({"candidate": {"chain": "solana", "network": "mainnet",
                                       "token_address": "NewerCandidate"}}),))
    assert model.tokens(limit=1)["tokens"][0]["address"] == "NewerCandidate"
    match, = model.tokens(limit=1, sort="fdv", direction="asc", search=token["address"])["tokens"]
    assert match["id"] == token["id"]
    assert match["market"]["fdv_usd"] is None


def test_analytics_and_engines_are_real_projections(tmp_path):
    model = _evidence_model(tmp_path)
    analytics = model.analytics()
    assert analytics["rates"]["candidates_per_minute"] is not None
    assert analytics["coverage"]["security"]["coverage_ratio"] == 1.0
    engines = model.engines()
    assert len(engines["engines"]) == len(ENGINE_DEPENDENCIES)
    assert next(item for item in engines["engines"] if item["engine_id"] == "rpc")["state"] == "DEGRADED"
    assert engines["migration_evidence"]["message"] == "NO MIGRATION EVIDENCE"


def test_empty_optional_stores_fail_softly(tmp_path):
    model = DashboardReadModelV1(tmp_path, "empty")
    assert model.activity()["status"] == "UNAVAILABLE"
    assert model.analytics()["status"] == "UNAVAILABLE"
    assert model.engines()["status"] == "UNAVAILABLE"


def test_command_center_frontend_contract_and_accessibility():
    html = (STATIC_ROOT / "index.html").read_text(encoding="utf-8")
    css = (STATIC_ROOT / "styles.css").read_text(encoding="utf-8")
    script = (STATIC_ROOT / "app.js").read_text(encoding="utf-8")
    for marker in ("SYSTEM PULSE", "LIVE TRENCH FEED", "DECISION CORE / WHY ENGINE",
                   "SYSTEM ACTIVITY", "INTELLIGENCE", "ENGINE MAP"):
        assert marker in html
    assert "aria-pressed" in html and "aria-live" in html and "Skip to command center" in html
    # The OS preference is honoured by default; the user may override it.
    assert "prefers-reduced-motion: reduce" in script and 'data-value="system"' in html
    assert 'html[data-motion="off"]' in css
    assert "@media(max-width:820px)" in css
    assert "grid-template-columns:repeat(2,minmax(0,1fr))" in css
    assert "MAX_ACTIVITY_DOM = 200" in script
    # Page switching must only toggle page sections, never <body>.
    assert '$$("main > [data-page]")' in script and "body.dataset.page" not in script
    # Every overview panel is a layout widget the user can move, resize or hide.
    widgets = set(re.findall(r'data-widget="([a-z]+)"', html))
    order = re.search(r'order:\[([^\]]*)\]', script).group(1)
    assert widgets == set(re.findall(r'"([a-z]+)"', order)) and len(widgets) == 9
    assert 'const LAYOUT_KEY="m3m3-layout-v1"' in script and "layout-reset" in html
    # Boards only render widget types the backend validates; sizes go through the CSSOM (CSP forbids inline style).
    assert 'data-page="boards"' in html and "widget-dialog" in html
    assert "style=\"--widget-span" not in script
    assert 'selectedRunStatus === "LIVE"' in script
    assert 'data-decision-mode="token"' in html
    assert 'data-decision-mode="system"' in html
    assert "explicitTokenEdges" in script and "signal_components" in script


def test_frontend_escapes_dynamic_content_and_has_no_secrets():
    sources = "\n".join(path.read_text(encoding="utf-8") for path in (
        STATIC_ROOT / "index.html", STATIC_ROOT / "styles.css", STATIC_ROOT / "app.js",
    ))
    assert "const esc =" in sources
    assert "Content-Security-Policy" not in sources  # supplied by the HTTP transport
    assert "GMGN_API_KEY" not in sources
    assert "Authorization" not in sources
    assert "GMGN_PRIVATE_KEY" not in sources


def test_external_identity_links_are_https_only_and_hardened():
    html = (STATIC_ROOT / "index.html").read_text(encoding="utf-8")
    script = (STATIC_ROOT / "app.js").read_text(encoding="utf-8")
    assert 'url.protocol==="https:"' in script
    assert 'rel="noopener noreferrer"' in script
    assert "function gmgnDeepLink" in script
    assert "https://gmgn.ai/${slug}/token/" in script
    assert "target=\"_blank\"" in script
    assert "javascript:" not in html.lower()


def test_command_center_routes_remain_get_only_and_run_scoped():
    assert API_ROUTES["/api/v1/activity"] == "activity"
    assert API_ROUTES["/api/v1/analytics"] == "analytics"
    assert API_ROUTES["/api/v1/engines"] == "engines"
    script = (STATIC_ROOT / "app.js").read_text(encoding="utf-8")
    for route in ("/api/v1/activity", "/api/v1/analytics", "/api/v1/engines"):
        assert route in script
    assert "run_id=${encodeURIComponent(runId)}" in script


def _coverage_store(root: Path, run: str, rows) -> None:
    path = root / "data/shadow/feature_evidence/v6_8_13" / run / "feature-evidence.sqlite3"
    path.parent.mkdir(parents=True)
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE feature_evidence_snapshot_v1(component_name TEXT, availability TEXT, evaluated_at_utc TEXT)"
        )
        connection.executemany("INSERT INTO feature_evidence_snapshot_v1 VALUES (?,?,?)", rows)


def test_coverage_timeline_buckets_real_evidence_without_filling_gaps(tmp_path):
    run = "calibration-smoke-1"
    _coverage_store(tmp_path, run, [
        ("security", "AVAILABLE", "2026-10-31T10:00:10Z"),
        ("security", "MISSING", "2026-10-31T10:00:40Z"),
        ("security", "PENDING", "2026-10-31T10:00:41Z"),
        ("holder", "PARTIAL", "2026-10-31T10:00:20Z"),
        ("security", "AVAILABLE", "2026-10-31T10:03:05Z"),
    ])
    payload = DashboardReadModelV1(tmp_path, run).coverage_timeline()
    validate_dashboard_payload_v1("coverage_timeline", payload)
    assert payload["status"] == "AVAILABLE" and payload["bucket_seconds"] == 60
    assert payload["components"] == ["holder", "security"]
    first, second = payload["buckets"]
    assert first["start_utc"] == "2026-10-31T10:00:00.000000Z"
    assert first["components"]["security"]["counts"] == {"AVAILABLE": 1, "MISSING": 1}
    assert first["components"]["security"]["coverage_ratio"] == 0.5
    assert first["components"]["holder"]["coverage_ratio"] == 1.0
    # Minutes without evidence are absent, never zero-filled.
    assert second["start_utc"] == "2026-10-31T10:03:00.000000Z"
    assert set(second["components"]) == {"security"}


def test_coverage_timeline_does_not_open_sqlite_while_stopping(tmp_path):
    run = "calibration-smoke-2"
    _coverage_store(tmp_path, run, [("security", "AVAILABLE", "2026-10-31T10:00:10Z")])
    campaign = tmp_path / "data/shadow/calibration_campaign/v1" / run
    campaign.mkdir(parents=True)
    (campaign / "lifecycle.json").write_text(json.dumps({"state": "STOPPING"}), encoding="utf-8")
    payload = DashboardReadModelV1(tmp_path, run).coverage_timeline()
    assert payload["status"] == "UNAVAILABLE" and payload["buckets"] == []
