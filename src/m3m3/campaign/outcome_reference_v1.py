"""Independent, read-only shadow price collection on a fixed Solana pool."""
from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from http.client import HTTPException
from itertools import zip_longest
import json
from math import isfinite
from pathlib import Path
import sqlite3
from threading import Event, Thread
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

from m3m3.campaign import discard_sample_v1 as sample
from m3m3.decision.signal_contract_v1 import canonical_json, canonical_utc, parse_utc
from m3m3.ingestion.gecko.client import BASE_URL


SOURCE = "GECKOTERMINAL:solana/pools/multi"
POINTS = {"entry": (30, 120), **{f"exit_{n}": (n, 120) for n in (300, 600, 1800, 3600)},
          **{f"watch_{n}": (n, 60) for n in range(60, 3601, 60)}}
MAX_POOLS = 30
MAX_RESPONSE_BYTES = 1024 * 1024
STORE_PAGES = 65536  # 256 MiB at the default SQLite page size.

SCHEMA = """
CREATE TABLE IF NOT EXISTS cohorts (
    kind TEXT, token TEXT, origin_id TEXT NOT NULL, t TEXT NOT NULL,
    pool TEXT, side TEXT, source TEXT NOT NULL, anchor_observation TEXT,
    anchor_raw_hash TEXT, anchor_observed_at TEXT, anchor_available_at TEXT, registered_at TEXT NOT NULL,
    PRIMARY KEY(kind,token)
);
CREATE TABLE IF NOT EXISTS points (
    kind TEXT, token TEXT, point TEXT, due TEXT NOT NULL, expires TEXT NOT NULL,
    PRIMARY KEY(kind,token,point)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS reference_due ON points(due,expires);
CREATE TABLE IF NOT EXISTS requests (
    id INTEGER PRIMARY KEY, started_at TEXT NOT NULL, pools_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS responses (
    request_id INTEGER PRIMARY KEY, observed_at TEXT NOT NULL, available_at TEXT NOT NULL,
    digest TEXT, data_json TEXT, error TEXT, http_code INTEGER
);
CREATE TABLE IF NOT EXISTS marks (
    kind TEXT, token TEXT, point TEXT, reason TEXT NOT NULL, request_id INTEGER,
    price_usd REAL, observed_at TEXT, http_code INTEGER, recorded_at TEXT NOT NULL,
    PRIMARY KEY(kind,token,point)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS attempts (
    kind TEXT, token TEXT, point TEXT, request_id INTEGER, reason TEXT NOT NULL,
    observed_at TEXT NOT NULL, http_code INTEGER,
    PRIMARY KEY(kind,token,point,request_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS cursors (kind TEXT PRIMARY KEY, sequence INTEGER NOT NULL);
"""
SAMPLE_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS discard_sample_requests (
    request_id INTEGER PRIMARY KEY, started_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS discard_sample_request_time ON discard_sample_requests(started_at);
CREATE TABLE IF NOT EXISTS discard_sample_published (token TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE VIEW IF NOT EXISTS sampled_non_admitted AS
SELECT '{sample.COHORT}' AS kind,c.token,c.origin_id,c.t,c.pool,p.point,p.due,p.expires,
       e.reason AS entry_reason,e.price_usd AS entry_price_usd,e.observed_at AS entry_observed_at,
       m.reason AS outcome_reason,m.price_usd AS outcome_price_usd,m.observed_at AS outcome_observed_at,
       CASE WHEN e.reason='AVAILABLE' AND m.reason='AVAILABLE' THEN m.price_usd/e.price_usd-1 END AS return_fraction
FROM cohorts c JOIN points p USING(kind,token) JOIN marks m USING(kind,token,point)
JOIN marks e ON e.kind=c.kind AND e.token=c.token AND e.point='entry'
WHERE c.kind='{sample.PROVISIONAL}' AND p.point LIKE 'exit_%'
  AND NOT EXISTS (SELECT 1 FROM cohorts a WHERE a.token=c.token AND a.kind IN ('admitted','decided'))
  AND NOT EXISTS (SELECT 1 FROM discard_sample_published a WHERE a.token=c.token);
"""
PUBLISHED_TOKEN = "json_extract(trigger_json,'$.identity.token_address')"


def _utc() -> str:
    return canonical_utc(datetime.now(timezone.utc).isoformat())


def _offset(at, seconds):
    return canonical_utc((parse_utc(at) + timedelta(seconds=seconds)).isoformat())


def readonly(path):
    return sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=1)


def _finite(value, *, reject_bool=False):
    if reject_bool and isinstance(value, bool):
        return None
    try:
        value = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if isfinite(value) else None


def boolean_reason(values, side):
    if isinstance(values.get("reserve_in_usd"), bool):
        return "INVALID_RESERVE_BOOLEAN"
    if isinstance(values.get(f"{side}_token_price_usd"), bool):
        return "INVALID_PRICE_BOOLEAN"
    return None


def boolean_marks(db):
    # SQLite REAL columns lose JSON type. Check the original types in the
    # derived response before crediting an AVAILABLE mark at close.
    invalid = {}
    for request, raw in db.execute("SELECT request_id,data_json FROM responses"):
        for pool, values in json.loads(raw).items():
            for side in ("base", "quote"):
                if reason := boolean_reason(values, side):
                    invalid[request, pool, side] = reason
    return invalid


def _price_mark(data, pool, side, token, error, *, reject_bool=False):
    values = data.get(pool)
    price = _finite(values.get(f"{side}_token_price_usd"), reject_bool=reject_bool) if values else None
    reserve = _finite(values.get("reserve_in_usd"), reject_bool=reject_bool) if values else None
    invalid = boolean_reason(values, side) if reject_bool and values else None
    reason = error or (
        "POOL_NOT_FOUND_OR_MIGRATED" if values is None
        else "POOL_IDENTITY_MISMATCH" if values.get("assets", {}).get(side) != f"solana_{token}"
        else invalid if invalid
        else "ZERO_LIQUIDITY" if reserve == 0
        else "NO_PRICE_RETURNED" if price is None or price <= 0 else "AVAILABLE"
    )
    return price, reason


def pool_endpoint(pools):
    addresses = ",".join(quote(pool, safe="") for pool in pools)
    return f"/networks/solana/pools/multi/{addresses}"


def pool_marks(raw, pools):
    """The frozen projection used by capture and offline linkage verification."""
    try:
        data = json.loads(raw)["data"]
        if not isinstance(data, list):
            raise ValueError("data must be an array")
        fields = ("address", "reserve_in_usd", "base_token_price_usd", "quote_token_price_usd")
        marks = {}
        for item in data:
            if item.get("type") != "pool" or item["attributes"]["address"] not in pools:
                continue
            attributes = item["attributes"]
            assets = {side: ((item.get("relationships") or {}).get(f"{side}_token", {}).get("data") or {}).get("id")
                      for side in ("base", "quote")}
            marks[attributes["address"]] = {key: attributes.get(key) for key in fields} | {"assets": assets}
        return marks, None, None
    except (AttributeError, KeyError, TypeError, ValueError):
        return {}, "INVALID_RESPONSE", None


def pool_http_error(code):
    cause = {404: "POOL_NOT_FOUND_OR_MIGRATED", 408: "TIMEOUT", 504: "TIMEOUT"}.get(code, "HTTP_ERROR")
    return {}, cause, code


def fetch_pool_marks(pools, *, original=None):
    request = Request(f"{BASE_URL}{pool_endpoint(pools)}",
                      headers={"Accept": "application/json;version=20230203"})
    try:
        with urlopen(request, timeout=8) as response:
            raw = original.read(response) if original is not None else response.read(MAX_RESPONSE_BYTES + 1)
        if len(raw) > MAX_RESPONSE_BYTES:
            return {}, "INVALID_RESPONSE", None
        try:
            return pool_marks(raw, pools)
        except RecursionError:
            if original is None:
                raise
            return {}, "INVALID_RESPONSE", None  # The key check rejects excessive nesting.
    except HTTPError as exc:
        if original is not None:
            with exc:
                original.read(exc)
        return pool_http_error(exc.code)
    except (TimeoutError, URLError) as exc:
        return {}, "TIMEOUT" if isinstance(getattr(exc, "reason", exc), TimeoutError) else "TRANSPORT_ERROR", None
    except (OSError, HTTPException):
        return {}, "TRANSPORT_ERROR", None
    except (AttributeError, KeyError, TypeError, ValueError):
        return {}, "INVALID_RESPONSE", None


def _anchor(market, token, at, snapshot):
    if not sample.table_exists(market, "gecko_shadow_v1_observations"):
        return (None,) * 6
    if snapshot:
        row = market.execute("""
            SELECT g.pool_address,g.observation_id,g.raw_hash,g.observed_at_utc,o.ingested_at_utc
            FROM fused_v1_feature_values f
            JOIN shadow_v1_observations o ON o.observation_id=f.source_observation_id
            JOIN gecko_shadow_v1_observations g ON g.observation_id=o.observation_id AND g.raw_hash=o.raw_hash
            WHERE f.snapshot_id=? AND f.canonical_name='price_usd' AND f.availability='VALUE'
              AND g.base_token_address=? AND g.chain='sol' AND g.observed_at_utc<=? AND o.ingested_at_utc<=?
            """, (snapshot, token, at, at)).fetchone()
        if row:
            return (row[0], "base", *row[1:])
    row = market.execute("""
        SELECT g.pool_address,g.observation_id,g.raw_hash,g.observed_at_utc,o.ingested_at_utc
        FROM gecko_shadow_v1_observations g
        JOIN shadow_v1_observations o ON o.observation_id=g.observation_id AND o.raw_hash=g.raw_hash
        WHERE g.chain='sol' AND g.base_token_address=? AND g.observed_at_utc<=? AND o.ingested_at_utc<=?
          AND g.observed_at_utc>=? AND g.base_token_price_usd>0 AND g.pool_address IS NOT NULL
        ORDER BY g.observed_at_utc DESC,g.observation_id DESC LIMIT 1
        """, (token, at, at, _offset(at, -300))).fetchone()
    return (row[0], "base", *row[1:]) if row else (None,) * 6


def sample_evidence(register, reference, seed, cutoff, *, bridge=None, ledger=None, expired=lambda: False,
                    scheduler="v1", reject_bool=False):
    """Audit the stored draw and the complete terminal point set at close or offline."""
    version = sample.journal_version(register)
    state = register.execute("SELECT seed,sequence FROM discard_sample_state WHERE singleton=1").fetchone()
    head = register.execute("SELECT COALESCE(MAX(sequence),0) FROM candidate_events").fetchone()[0]
    if state != (seed, head):
        raise ValueError("DISCARD_SAMPLE_REGISTER_FRONTIER_MISMATCH")
    stored = register.execute(f"SELECT {sample.DRAW_COLUMNS} FROM discard_sample_draws ORDER BY event_sequence")
    excluded = {token for token, in reference.execute("SELECT token FROM cohorts WHERE kind IN ('admitted','decided')")}
    published = {token for token, in reference.execute("SELECT token FROM discard_sample_published")}
    if scheduler == "v2":
        from m3m3.campaign.outcome_reference_v2 import point_valid, price_mark_v2

        cancellations = dict(reference.execute("SELECT token,registered_at FROM reference_cancellations_v2"))
    expected_published = set()
    if bridge is not None and sample.table_exists(bridge, "decision_intake_trigger_v1"):
        expected_published.update(token for token, in bridge.execute(
            f"SELECT DISTINCT {PUBLISHED_TOKEN} FROM decision_intake_trigger_v1"
        ))
    if published != expected_published:
        raise ValueError("DISCARD_SAMPLE_PUBLICATION_EXCLUSIONS_MISMATCH")
    excluded.update(published)
    journal_admitted = set()
    if ledger is not None and sample.table_exists(ledger, "shadow_decision_ledger_v1"):
        journal_admitted.update(token for token, in ledger.execute(
            "SELECT DISTINCT token_address FROM shadow_decision_ledger_v1"
        ))
    strata, selected = {}, {}
    draw_digest, point_digest = sha256(), sha256()
    replay = sample.replay_draws(register, seed, version, admitted=journal_admitted)
    for row, expected in zip_longest(stored, replay):
        if expired():
            raise TimeoutError("discard sample audit budget exhausted")
        if row != expected:
            raise ValueError("DISCARD_SAMPLE_DRAW_MISMATCH")
        draw_digest.update(canonical_json(row).encode() + b"\n")
        _, token, event_id, at, market, age, fdv, reason, ppm, _, drawn = row
        if at > cutoff:
            continue
        key = (market, age, fdv, reason)
        if key not in strata:
            strata[key] = dict(market_state=market, age_band=age, fdv_band=fdv, reason_class=reason,
                               probability=ppm / sample.SCALE,
                               inverse_probability_weight=sample.SCALE / ppm if ppm else None,
                               seen=0, excluded_admitted_or_decided=0, drawn=0, sampled=0,
                               evaluable={str(horizon): 0 for horizon in sample.HORIZONS})
        group = strata[key]
        # Keep the pre-exclusion denominators. Using the draw weights for the
        # retained cohort assumes admission, decision and publication exclusions
        # are independent of the draw within each stratum.
        group["seen"] += 1
        group["drawn"] += drawn
        is_excluded = token in excluded
        group["excluded_admitted_or_decided"] += is_excluded
        if drawn:
            group["sampled"] += not is_excluded
            selected[token] = (event_id, at, group)

    # Admission can follow the draw, even after the cutoff. Check only after
    # consuming the complete journal, with the original exclusion semantics.
    if journal_admitted.intersection(selected) - excluded:
        raise ValueError("DISCARD_SAMPLE_ADMITTED_OVERLAP")

    points = {}
    for row in reference.execute("""
        SELECT c.token,c.origin_id,c.t,c.pool,c.side,c.anchor_observation,c.anchor_raw_hash,
               c.anchor_observed_at,c.anchor_available_at,p.point,p.due,p.expires,
               m.reason,m.request_id,m.price_usd,m.observed_at,m.http_code,m.recorded_at,
               s.digest,r.pools_json,r.started_at,s.available_at,s.observed_at,s.error,s.data_json
        FROM cohorts c LEFT JOIN points p USING(kind,token) LEFT JOIN marks m USING(kind,token,point)
        LEFT JOIN requests r ON r.id=m.request_id LEFT JOIN responses s ON s.request_id=m.request_id
        WHERE c.kind=? ORDER BY c.token,p.point
        """, (sample.PROVISIONAL,)):
        if expired():
            raise TimeoutError("discard sample audit budget exhausted")
        (token, origin, at, pool, side, _, _, _, _, point, due, expires, reason, request, price, observed,
         _, _, response_digest, request_pools, started, available, response_at, error, raw) = row
        if token not in selected or selected[token][:2] != (origin, at) or point not in sample.WINDOWS or not reason:
            raise ValueError("DISCARD_SAMPLE_POINT_MISMATCH")
        offset, tolerance = sample.WINDOWS[point]
        if (due, expires) != (_offset(at, offset), _offset(at, offset + tolerance)):
            raise ValueError("DISCARD_SAMPLE_WINDOW_MISMATCH")
        if reason == "AVAILABLE":
            read_price = price_mark_v2 if scheduler == "v2" else _price_mark
            if (request is None or raw is None or response_digest != sha256(raw.encode()).hexdigest()
                    or pool not in json.loads(request_pools) or observed != response_at
                    or read_price(json.loads(raw), pool, side, token, error, reject_bool=reject_bool) != (price, reason)):
                raise ValueError("DISCARD_SAMPLE_AVAILABLE_MARK_MISMATCH")
            if scheduler == "v2":
                valid = (due <= started <= observed and point_valid(
                    due, expires, observed, available, cancelled_at=cancellations.get(token), cutoff=cutoff,
                ))
            else:
                valid = (due <= started <= observed <= min(expires, cutoff)
                         and observed <= available <= cutoff and (point != "entry" or observed != at))
            if not valid:
                raise ValueError("DISCARD_SAMPLE_AVAILABLE_MARK_MISMATCH")
        points.setdefault(token, {})[point] = reason
        point_digest.update(canonical_json(row[:-1]).encode() + b"\n")
    for token, (_, _, group) in selected.items():
        reasons = points.get(token, {})
        if reasons.keys() != sample.WINDOWS.keys():
            raise ValueError("DISCARD_SAMPLE_MISSING_POINTS")
        if token not in excluded and reasons["entry"] == "AVAILABLE":
            for horizon in sample.HORIZONS:
                group["evaluable"][str(horizon)] += reasons[f"exit_{horizon}"] == "AVAILABLE"
    broad = {}
    if version in (sample.VERSION, sample.EXPANDED_VERSION):
        for (market, age), ppm in sample.broad_rates(version).items():
            groups = [group for key, group in strata.items() if key[:2] == (market, age)]
            broad[market if market == "launch_curve" else f"dex/{age}"] = {
                "probability": ppm / sample.SCALE,
                "eligible": sum(group["seen"] - group["excluded_admitted_or_decided"] for group in groups),
                "sampled": sum(group["sampled"] for group in groups),
                "evaluable": {str(horizon): sum(group["evaluable"][str(horizon)] for group in groups)
                              for horizon in sample.HORIZONS},
            }
    return {
        "status": "COMPLETE", "version": version, "cohort": sample.COHORT,
        "cutoff_utc": cutoff, "draw_digest": draw_digest.hexdigest(), "point_digest": point_digest.hexdigest(),
        "sample_only_requests": reference.execute("SELECT COUNT(*) FROM discard_sample_requests").fetchone()[0],
        "strata": [strata[key] for key in sorted(strata)],
        **({"broad_strata": broad} if broad else {}),
    }


class OutcomeReferenceV1:
    windows = POINTS

    def __init__(self, path, market, bridge, ledger, requests_per_minute, *,
                 clock=_utc, fetch=fetch_pool_marks, shared_budget=None,
                 sample_register=None, sample_requests_per_hour=None, on_failure=None):
        self.path, self.market, self.bridge, self.ledger = map(Path, (path, market, bridge, ledger))
        self.requests_per_minute = requests_per_minute
        self.clock, self.fetch = clock, fetch
        self.shared_budget = shared_budget
        self.sample_register = sample_register
        self.sample_requests_per_hour = sample_requests_per_hour
        self.stop_requested = Event()
        self.close_cutoff = None
        self.close_deadline = None
        self.worker = Thread(target=self._run, name="solana-reference-outcomes", daemon=True)
        self.error = None
        self.on_failure = on_failure
        self.busy_retries = 0

    def _open(self):
        db = sqlite3.connect(self.path)
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("PRAGMA cache_spill=OFF")
        db.execute(f"PRAGMA max_page_count={STORE_PAGES}")
        db.executescript(SCHEMA)
        if self.sample_register is not None:
            db.executescript(SAMPLE_SCHEMA)
        return db

    def register(self, db, kind, token, origin, at, anchor):
        at = canonical_utc(at)
        pool, side, observation, raw_hash, observed, available = anchor
        inserted = db.execute("INSERT OR IGNORE INTO cohorts VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", (
            kind, token, origin, at, pool, side, SOURCE, observation, raw_hash, observed, available, self.clock(),
        )).rowcount
        if inserted:
            windows = sample.WINDOWS if kind == sample.PROVISIONAL else self.windows
            db.executemany("INSERT INTO points VALUES(?,?,?,?,?)", (
                (kind, token, point, _offset(at, offset), _offset(at, offset + tolerance))
                for point, (offset, tolerance) in windows.items()
            ))

    def intake(self, db):
        feeds = (
            ("admitted", self.bridge, """
                SELECT sequence,token_address,source_row_id,available_at_utc,payload_json
                FROM decision_intake_admission_v1 WHERE sequence>? ORDER BY sequence LIMIT 1024
                """),
            ("decided", self.ledger, """
                SELECT sequence,token_address,ledger_entry_id,MAX(evaluated_at_utc,created_at_utc),NULL
                FROM shadow_decision_ledger_v1 WHERE sequence>? ORDER BY sequence LIMIT 1024
                """),
        )
        more = False
        market_db = readonly(self.market) if self.market.is_file() else sqlite3.connect(":memory:")
        with closing(market_db) as market, db:
            market.set_progress_handler(self._close_time_expired, 1000)
            for kind, path, sql in feeds:
                if not path.is_file():
                    continue
                cursor = db.execute("SELECT sequence FROM cursors WHERE kind=?", (kind,)).fetchone()
                with closing(readonly(path)) as source:
                    source.set_progress_handler(self._close_time_expired, 1000)
                    table = "decision_intake_admission_v1" if kind == "admitted" else "shadow_decision_ledger_v1"
                    if not source.execute("SELECT 1 FROM sqlite_master WHERE name=?", (table,)).fetchone():
                        continue
                    rows = source.execute(sql, (0 if cursor is None else cursor[0],)).fetchall()
                for seq, token, origin, at, raw in rows:
                    if self._close_time_expired():
                        raise TimeoutError("reference finalization budget exhausted")
                    if db.execute("SELECT 1 FROM cohorts WHERE kind=? AND token=?", (kind, token)).fetchone():
                        continue
                    payload = json.loads(raw) if raw else {}
                    if kind == "admitted" and (payload.get("source_name") != "FUSED_SNAPSHOTS"
                                               or payload["verdict"]["state"] != "ADMITTED"):
                        continue
                    self.register(db, kind, token, origin, at, _anchor(market, token, at, payload.get("market_snapshot_id")))
                if rows:
                    db.execute("INSERT OR REPLACE INTO cursors VALUES(?,?)", (kind, rows[-1][0]))
                more |= len(rows) == 1024
            if self.sample_register is not None:
                more |= self._intake_published(db)
                more |= self._intake_sample(db, market)
                self._record_sample_cancellations(db)
        return more

    def _record_sample_cancellations(self, db):
        pass

    def _intake_published(self, db):
        if not self.bridge.is_file():
            return False
        cursor = db.execute("SELECT sequence FROM cursors WHERE kind='discard_sample_published'").fetchone()
        with closing(readonly(self.bridge)) as source:
            source.set_progress_handler(self._close_time_expired, 1000)
            if not sample.table_exists(source, "decision_intake_trigger_v1"):
                return False
            rows = source.execute(f"""
                SELECT rowid,{PUBLISHED_TOKEN}
                FROM decision_intake_trigger_v1 WHERE rowid>? ORDER BY rowid LIMIT 1024
                """, (cursor[0] if cursor else 0,)).fetchall()
        if rows:
            db.executemany("INSERT INTO discard_sample_published VALUES(?) ON CONFLICT(token) DO NOTHING",
                           ((token,) for _, token in rows))
            db.execute("INSERT OR REPLACE INTO cursors VALUES('discard_sample_published',?)", (rows[-1][0],))
        return len(rows) == 1024

    def _intake_sample(self, db, market):
        cursor = db.execute("SELECT sequence FROM cursors WHERE kind=?", (sample.PROVISIONAL,)).fetchone()
        with closing(readonly(self.sample_register)) as source:
            source.set_progress_handler(self._close_time_expired, 1000)
            rows = source.execute("""
                SELECT d.event_sequence,d.token,d.event_id,d.decision_at,e.pool,e.observation_id,
                       e.snapshot_id,e.payload_json
                FROM discard_sample_draws d JOIN candidate_events e ON e.sequence=d.event_sequence
                WHERE d.event_sequence>? AND d.selected=1 ORDER BY d.event_sequence LIMIT 1024
                """, (cursor[0] if cursor else 0,)).fetchall()
        for seq, token, origin, at, pool, observation, snapshot, raw in rows:
            if self._close_time_expired():
                raise TimeoutError("reference finalization budget exhausted")
            if self.close_cutoff is not None and at > self.close_cutoff:
                continue
            data = json.loads(raw)
            if pool:
                fact = data.get("fields", {}).get("liquidity_usd", {})
                anchor = (pool, "base", observation, data.get("raw_hash") or fact.get("raw_hash"),
                          data.get("observed_at") or fact.get("source_observed_at"), at)
            else:
                anchor = _anchor(market, token, at, snapshot)
            self.register(db, sample.PROVISIONAL, token, origin, at, anchor)
        if rows:
            db.execute("INSERT OR REPLACE INTO cursors VALUES(?,?)", (sample.PROVISIONAL, rows[-1][0]))
        return len(rows) == 1024

    @staticmethod
    def _mark(db, row, reason, recorded, *, request_id=None, price=None, observed=None, code=None):
        db.execute("INSERT OR IGNORE INTO marks VALUES(?,?,?,?,?,?,?,?,?)", (
            *row[:3], reason, request_id, price, observed, code, recorded,
        ))

    def _pending(self, db, at, *, all_points=False):
        clause = "" if all_points else "AND p.due<=?"
        return db.execute(f"""
            SELECT p.kind,p.token,p.point,p.due,p.expires,c.pool,c.side,c.registered_at
            FROM points p JOIN cohorts c USING(kind,token) LEFT JOIN marks m USING(kind,token,point)
            WHERE m.point IS NULL {clause} ORDER BY p.expires,p.due,p.kind,p.token,p.point
            """, () if all_points else (at,)).fetchall()

    def tick(self, db, *, final_at=None):
        now = final_at or self.clock()
        if final_at is None and self.close_cutoff is not None and now > self.close_cutoff:
            return
        live = []
        with db:
            for row in self._pending(db, now, all_points=final_at is not None):
                kind, token, _, due, expires, pool, _, registered = row
                if kind == sample.PROVISIONAL and db.execute(
                    """SELECT 1 FROM cohorts WHERE token=? AND kind IN ('admitted','decided')
                       UNION ALL SELECT 1 FROM discard_sample_published WHERE token=? LIMIT 1""", (token, token)
                ).fetchone():
                    self._mark(db, row, "ADMITTED_OR_DECIDED", now)
                elif due > now:
                    self._mark(db, row, "NOT_MATURED", now)
                elif not pool:
                    self._mark(db, row, "NO_POOL_AT_T", now)
                elif expires < now or final_at is not None:
                    attempt = db.execute("""SELECT request_id,reason,observed_at,http_code FROM attempts
                                             WHERE kind=? AND token=? AND point=? ORDER BY request_id DESC LIMIT 1""",
                                         row[:3]).fetchone()
                    if attempt:
                        request_id, reason, observed, code = attempt
                        self._mark(db, row, reason, now, request_id=request_id, observed=observed, code=code)
                    else:
                        if registered > expires:
                            reason = "INTAKE_AFTER_WINDOW"
                        elif expires < now:
                            reason = "SAMPLE_BUDGET_SKIPPED" if kind == sample.PROVISIONAL else "BUDGET_SKIPPED"
                        else:
                            reason = "WINDOW_OPEN_AT_CLOSE"
                        self._mark(db, row, reason, now)
                else:
                    live.append(row)
        if not live or final_at is not None:
            return
        # Even spacing leaves headroom for discovery and batches simultaneous watch windows.
        latest = db.execute("""SELECT r.started_at,s.http_code FROM requests r
                                LEFT JOIN responses s ON s.request_id=r.id ORDER BY r.id DESC LIMIT 1""").fetchone()
        if latest and now < _offset(latest[0], 60 if latest[1] == 429 else 60 / self.requests_per_minute):
            return
        primary = [row for row in live if row[0] != sample.PROVISIONAL]
        sample_only = not primary
        # Spend a single request on distinct pools, filling spare primary slots
        # with the earliest-expiring sample points. One response can mark all
        # the due cohorts anchored to those pools.
        sample_rows = (row for row in live if row[0] == sample.PROVISIONAL)
        pools = tuple(dict.fromkeys(row[5] for rows in (primary, sample_rows) for row in rows))[:MAX_POOLS]
        if sample_only:
            # Give a partial batch time to fill or join a primary request.
            if len(pools) < MAX_POOLS and live[0][4] > _offset(now, 60):
                return
            if not self._sample_permit(db, now):
                return
        if self.stop_requested.is_set() or (self.shared_budget is not None and not self.shared_budget.reserve()):
            return
        with db:
            request_id = db.execute("INSERT INTO requests(started_at,pools_json) VALUES(?,?)",
                                    (now, json.dumps(pools))).lastrowid
            if sample_only:
                db.execute("INSERT INTO discard_sample_requests VALUES(?,?)", (request_id, now))
        data, error, code = self.fetch(pools)
        if code == 429 and self.shared_budget is not None:
            self.shared_budget.pause()
        if self._close_time_expired():
            return
        observed = self.clock()
        raw = json.dumps(data, sort_keys=True, separators=(",", ":"))
        available = self.clock()
        with db:
            db.execute("INSERT INTO responses VALUES(?,?,?,?,?,?,?)", (
                request_id, observed, available, sha256(raw.encode()).hexdigest(), raw, error, code,
            ))
            for row in live:
                pool, side = row[5:7]
                if pool not in pools:
                    continue
                price, reason = _price_mark(data, pool, side, row[1], error)
                if reason == "AVAILABLE":
                    in_window = row[3] <= observed <= min(row[4], self.close_cutoff or row[4])
                    if row[0] == sample.PROVISIONAL:
                        in_window &= now <= observed <= available <= (self.close_cutoff or available)
                        in_window &= row[2] != "entry" or observed > row[3]
                    if not in_window:
                        reason = "RESPONSE_OUTSIDE_WINDOW"
                db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,?)", (*row[:3], request_id, reason, observed, code))
                if reason == "AVAILABLE" or (reason == "ZERO_LIQUIDITY" and row[0] != sample.PROVISIONAL):
                    self._mark(db, row, reason, self.clock(), request_id=request_id,
                               price=price if reason == "AVAILABLE" else None, observed=observed, code=code)

    def _sample_permit(self, db, now):
        if not self.sample_requests_per_hour:
            return False
        used = db.execute("SELECT COUNT(*) FROM discard_sample_requests WHERE started_at>?",
                          (_offset(now, -3600),)).fetchone()[0]
        if used >= self.sample_requests_per_hour:
            return False
        return not db.execute("""
            SELECT 1 FROM points p LEFT JOIN marks m USING(kind,token,point)
            JOIN cohorts c USING(kind,token)
            WHERE p.kind IN ('admitted','decided') AND p.due>? AND p.due<=? AND m.point IS NULL AND c.pool IS NOT NULL
            LIMIT 1
            """, (now, _offset(now, 60 / self.requests_per_minute))).fetchone()

    def start(self):
        self.worker.start()

    def _close_time_expired(self):
        return self.close_deadline is not None and time.monotonic() >= self.close_deadline

    def stop(self, cutoff, timeout, *, finalize):
        self.close_cutoff = cutoff if finalize else None
        self.close_deadline = time.monotonic() + timeout
        self.stop_requested.set()
        if self.worker.ident is None and finalize and timeout > 0:
            self.start()
        if self.worker.ident is None:
            return
        self.worker.join(timeout)

    def report(self):
        result = {"worker_error": self.error, "worker_running": self.worker.is_alive(), "busy_retries": self.busy_retries, "source": SOURCE,
                  "request_budget_per_hour": self.requests_per_minute * 60, "windows_seconds": POINTS}
        if self.sample_register is not None:
            result.update(sample_only_requests_per_hour=self.sample_requests_per_hour, sample_windows_seconds=sample.WINDOWS)
        if result["worker_running"] or not self.path.is_file():
            return result
        try:
            with closing(readonly(self.path)) as db:
                result["requests"] = db.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
                result["marks"] = [dict(kind=kind, point=point, reason=reason, count=count) for kind, point, reason, count
                                   in db.execute("SELECT kind,point,reason,COUNT(*) FROM marks GROUP BY 1,2,3")]
                result["coverage_target"] = 0.95
                result["evaluable"] = [dict(kind=kind, horizon=horizon, eligible=eligible, pairs=pairs,
                                            coverage=pairs / eligible, target_met=pairs / eligible >= 0.95)
                                       for kind, horizon, eligible, pairs in db.execute("""
                    SELECT p.kind,p.point,count(*),SUM(CASE WHEN e.reason='AVAILABLE' AND m.reason='AVAILABLE' THEN 1 ELSE 0 END)
                    FROM points p LEFT JOIN marks m USING(kind,token,point)
                    LEFT JOIN marks e ON e.kind=p.kind AND e.token=p.token AND e.point='entry'
                    WHERE p.point LIKE 'exit_%' AND p.expires<=? GROUP BY 1,2
                    """, (self.close_cutoff or self.clock(),))]
        except sqlite3.Error as exc:
            result["report_error"] = type(exc).__name__
        return result

    def _run(self):
        try:
            with closing(self._open()) as db:
                while not self.stop_requested.is_set():
                    try:
                        if self.market.is_file() or self.sample_register is not None:
                            self.intake(db)
                        self.tick(db)
                    except sqlite3.OperationalError as exc:
                        if getattr(exc, "sqlite_errorcode", None) not in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                            raise
                        self.busy_retries += 1
                    self.stop_requested.wait(2)
                if self.close_cutoff is not None:
                    db.set_progress_handler(self._close_time_expired, 1000)
                    if self.market.is_file() or self.sample_register is not None:
                        while not self._close_time_expired() and self.intake(db):
                            pass
                    if self._close_time_expired():
                        raise TimeoutError("reference finalization budget exhausted")
                    self.tick(db, final_at=self.close_cutoff)
        except Exception as exc:
            self.error = f"{type(exc).__name__}:{exc}"
        finally:
            if self.error is None and not self.stop_requested.is_set():
                self.error = "UNEXPECTED_REFERENCE_WORKER_EXIT"
            if self.error and self.on_failure is not None:
                self.on_failure()
