"""Point-in-time sampling inputs and draw policy for the candidate register."""
from __future__ import annotations

from contextlib import ExitStack, closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from m3m3.campaign.admission_market_v1 import CURVE_VENUES, age_stratum, number
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc


LEGACY_VERSION = "discard-sample/v1"
VERSION = "discard-sample/v2"
EXPANDED_VERSION = "discard-sample/v3"
CONTRACT_KEY = "discard_sample_policy"
COHORT = "sampled_non_admitted"
PROVISIONAL = "discard_sample_draw"
HORIZONS = (300, 600, 1800, 3600)
WINDOWS = {"entry": (0, 120), **{f"exit_{horizon}": (horizon, 120) for horizon in HORIZONS}}
DEFAULT_REQUESTS_PER_HOUR = 12
SCALE = 1_000_000
DEFAULT_RATE_PPM = 0
BROAD_RATES_PPM = {
    ("launch_curve", "not_applicable"): 3_500,
    ("dex", "0-15m"): 85_000,
    ("dex", "15-60m"): SCALE,
    ("dex", "1-6h"): SCALE,
    ("dex", "6-24h"): SCALE,
    ("dex", "1-7d"): SCALE,
}
EXPANDED_RATES_PPM = {
    **BROAD_RATES_PPM,
    ("launch_curve", "not_applicable"): 1_150,
    ("dex", "0-15m"): 58_000,
    ("dex", "over-7d"): 700_000,
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS discard_sample_state (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), seed TEXT NOT NULL, sequence INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS discard_sample_policy (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), version TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS discard_sample_draws (
    event_sequence INTEGER PRIMARY KEY, token TEXT NOT NULL UNIQUE, event_id TEXT NOT NULL,
    decision_at TEXT NOT NULL, market_state TEXT NOT NULL, age_band TEXT NOT NULL, fdv_band TEXT NOT NULL,
    reason_class TEXT NOT NULL, probability_ppm INTEGER NOT NULL, seed_digest TEXT NOT NULL,
    selected INTEGER NOT NULL CHECK(selected IN (0,1))
);
CREATE INDEX IF NOT EXISTS discard_sample_selected ON discard_sample_draws(event_sequence) WHERE selected=1;
"""
ELIGIBLE = """chain IN ('sol','solana','solana:mainnet') AND token IS NOT NULL AND token<>''
              AND (stage IN ('discovery','acquisition') OR
                   (stage='admission' AND decision IN ('FILTERED','PENDING')))"""
EVENT_COLUMNS = "sequence,token,event_id,recorded_at,stage,decision,reason,payload_json"
DRAW_COLUMNS = ("event_sequence,token,event_id,decision_at,market_state,age_band,fdv_band,"
                "reason_class,probability_ppm,seed_digest,selected")


def campaign_seed(campaign_id, version=VERSION):
    return canonical_digest([version, campaign_id])


def broad_rates(version):
    return EXPANDED_RATES_PPM if version == EXPANDED_VERSION else BROAD_RATES_PPM


def contract_policy(version=VERSION):
    rates = [[state, age, rate] for (state, age), rate in sorted(broad_rates(version).items())]
    return {"version": version, "rates_digest": canonical_digest({
        "rates_ppm": rates, "default_rate_ppm": DEFAULT_RATE_PPM, "scale": SCALE,
    }), **({"rates_ppm": rates, "default_rate_ppm": DEFAULT_RATE_PPM, "scale": SCALE}
           if version == EXPANDED_VERSION else {})}


def contract_version(contract):
    return contract.get(CONTRACT_KEY, {}).get("version")


def table_exists(db, name):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def journal_version(db, *, expected=None):
    row = (db.execute("SELECT version FROM discard_sample_policy WHERE singleton=1").fetchone()
           if table_exists(db, "discard_sample_policy") else None)
    if row is not None and row[0] not in (VERSION, EXPANDED_VERSION):
        raise ValueError("DISCARD_SAMPLE_POLICY_UNRECOGNIZED")
    version = row[0] if row is not None else LEGACY_VERSION
    if expected is not None and version != expected:
        raise ValueError("DISCARD_SAMPLE_JOURNAL_VERSION_MISMATCH")
    return version


def fdv_band(fdv):
    value = number(fdv)
    if value is not None and 5_000 <= value <= 2_000_000:
        for upper, label in ((20_000, "5-20k"), (100_000, "20-100k"), (500_000, "100k-500k")):
            if value < upper:
                return label
        return "500k-2M"
    return "other_or_unknown"


def draw(event, seed, version=VERSION):
    sequence, token, event_id, at, stage, decision, reason, raw = event
    data = json.loads(raw)
    if stage == "admission":
        fields = data.get("fields") or {}
        venue = (fields.get("liquidity_usd") or {}).get("venue")
        state = data.get("market_state") or ("launch_curve" if venue in CURVE_VENUES else "dex" if venue else "unknown")
        age, fdv = ((fields.get(field) or {}).get("value") for field in ("pool_age_seconds", "fdv_usd"))
        reason_class = decision.lower()
    else:
        venue, venue_class = data.get("venue"), data.get("venue_class")
        state = "launch_curve" if venue_class == "launch_curve" else "dex" if venue else "unknown"
        age, fdv = data.get("pool_age_seconds"), data.get("fdv_usd")
        if reason in {"CANDIDATE_CAP", "QUEUE_CAP"}:
            reason_class = reason.lower()
        elif reason in {"DUPLICATE", "DUPLICATE_TOKEN_SNAPSHOT"}:
            reason_class = "duplicate"
        else:
            reason_class = "other_discard" if decision == "DISCARDED" else "no_discard_yet"
    age = (age_stratum(number(age)) or "unknown") if state == "dex" else "not_applicable"
    if version == LEGACY_VERSION:
        rate = {"launch_curve": 5_000, "dex": 10_000, "unknown": 2_500}[state]
        if reason_class in {"candidate_cap", "queue_cap", "filtered", "pending"}:
            rate *= 2
    else:
        rate = broad_rates(version).get((state, age), DEFAULT_RATE_PPM)
    digest = canonical_digest([seed, "solana", token])
    selected = int(digest, 16) * SCALE < rate * (1 << 256)
    return (sequence, token, event_id, canonical_utc(at), state, age, fdv_band(fdv), reason_class,
            rate, sha256(seed.encode()).hexdigest(), int(selected))


def persist_draws(db):
    """Run inside the existing append transaction, with the register write lock held."""
    if not table_exists(db, "discard_sample_state"):
        return
    seed, after = db.execute("SELECT seed,sequence FROM discard_sample_state WHERE singleton=1").fetchone()
    version = journal_version(db)
    head = db.execute("SELECT COALESCE(MAX(sequence),0) FROM candidate_events").fetchone()[0]
    rows = db.execute(f"""
        SELECT {EVENT_COLUMNS} FROM candidate_events e WHERE sequence>? AND {ELIGIBLE}
        AND NOT EXISTS (SELECT 1 FROM discard_sample_draws d WHERE d.token=e.token)
        ORDER BY sequence
        """, (after,)).fetchall()
    first = {}
    for event in rows:
        if event[1] not in first:
            first[event[1]] = draw(event, seed, version)
    db.executemany("INSERT INTO discard_sample_draws VALUES(?,?,?,?,?,?,?,?,?,?,?)", first.values())
    db.execute("UPDATE discard_sample_state SET sequence=? WHERE singleton=1", (head,))


def replay_draws(db, seed, version=VERSION, *, admitted=None):
    """Replay first eligible events and optionally collect *all* admissions in the same scan."""
    first = set()
    predicate = ELIGIBLE
    if admitted is not None:
        predicate = f"""({ELIGIBLE}) OR (stage='admission' AND decision='ADMITTED'
                        AND chain IN ('sol','solana','solana:mainnet'))"""
    for event in db.execute(f"SELECT {EVENT_COLUMNS} FROM candidate_events WHERE {predicate} ORDER BY sequence"):
        if event[4:6] == ("admission", "ADMITTED"):
            admitted.add(event[1])
        elif event[1] not in first:
            first.add(event[1])
            yield draw(event, seed, version)


def immutable(path):
    return sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro&immutable=1", uri=True)


def verify_closed_sample(root, campaign_id, bridge_path, ledger_path, *, expected_version=None, scheduler="v1", reject_bool=False):
    """Reproduce the sample and compare the close evidence on sealed stores."""
    from m3m3.campaign.outcome_reference_v1 import sample_evidence

    final = json.loads((root / "reports/final-report.json").read_text(encoding="utf-8"))
    sealed = final.get("discard_sample") or {}
    cutoff = sealed.get("cutoff_utc")
    if (final.get("campaign_id") != campaign_id or sealed.get("status") != "COMPLETE" or cutoff is None
            or ("cutoff_utc" in final and cutoff != canonical_utc(final["cutoff_utc"]))
            or (final.get("candidate_register") or {}).get("status") != "COMPLETE"):
        raise ValueError("DISCARD_SAMPLE_CLOSE_EVIDENCE_INCOMPLETE")
    from m3m3.campaign.candidate_register_v1 import REGISTER_FILENAME

    with ExitStack() as stack:
        register = stack.enter_context(closing(immutable(root / REGISTER_FILENAME)))
        reference = stack.enter_context(closing(immutable(root / "outcome-reference.sqlite3")))
        bridge = stack.enter_context(closing(immutable(bridge_path))) if bridge_path.is_file() else None
        ledger = stack.enter_context(closing(immutable(ledger_path))) if ledger_path.is_file() else None
        seed = campaign_seed(campaign_id, journal_version(register, expected=expected_version))
        reproduced = sample_evidence(register, reference, seed, cutoff, bridge=bridge, ledger=ledger, scheduler=scheduler,
                                     reject_bool=reject_bool)
    if reproduced != sealed:
        raise ValueError("DISCARD_SAMPLE_CLOSE_EVIDENCE_MISMATCH")
    return reproduced
