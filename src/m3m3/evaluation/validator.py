"""CLI/reporting boundary for realized outcome validation.

The calculations themselves live in :mod:`m3m3.evaluation.outcomes`.
This module owns file discovery, legacy JSON extraction, reporting and CSV
export so the historical V1.9 command remains usable during migration.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import re
from datetime import datetime
from pathlib import Path
from statistics import mean, median

from .outcomes import aggregate, build_token_groups, outcomes_for_group, pct_change

CA_RE = re.compile(r"(sol|robinhood)_([A-Za-z0-9x]+)_\d{8}_\d{6}\.json$", re.I)


def safe_float(value):
    try:
        if value is None:
            return None
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError):
        return None


def get(data, *keys, default=None):
    current = data
    for key in keys:
        if not isinstance(current, dict) or key not in current:
            return default
        current = current[key]
    return current


def flatten_result(obj):
    if isinstance(obj, dict):
        if isinstance(obj.get("result"), dict):
            return obj["result"]
        if isinstance(obj.get("data"), dict) and isinstance(obj["data"].get("result"), dict):
            return obj["data"]["result"]
    return obj if isinstance(obj, dict) else {}


def extract_timestamp(path: Path, obj: dict):
    match = re.search(r"_(\d{8})_(\d{6})\.json$", path.name)
    if match:
        try:
            return datetime.strptime(match.group(1) + match.group(2), "%Y%m%d%H%M%S")
        except ValueError:
            pass
    for key in ("timestamp", "observed_at", "created_at", "ts"):
        value = obj.get(key)
        if isinstance(value, str):
            try:
                return datetime.fromisoformat(value.replace("Z", "+00:00")).replace(tzinfo=None)
            except ValueError:
                pass
    return None


def extract(row_path: Path):
    try:
        raw = json.loads(row_path.read_text(encoding="utf-8"))
    except Exception as exc:
        return None, f"JSON error: {exc}"

    result = flatten_result(raw)
    normalized = result.get("normalized") or {}
    identity = normalized.get("identity") or {}
    market = normalized.get("market") or {}
    decision = result.get("decision") or result.get("ranking") or {}
    temporal = result.get("temporal") or result.get("temporal_engine") or {}
    risk = result.get("risk_quality") or result.get("risk") or {}

    chain = str(
        identity.get("chain") or result.get("chain") or raw.get("chain")
        or ("robinhood" if row_path.name.lower().startswith("robinhood_") else "sol")
    ).lower()

    ca = (
        identity.get("address") or identity.get("ca") or result.get("address")
        or result.get("ca") or result.get("token_address") or raw.get("address")
        or raw.get("ca") or raw.get("token_address")
    )
    if not ca:
        match = CA_RE.search(row_path.name)
        if match:
            ca = f"{match.group(1).lower()}:{match.group(2)}"
        else:
            match = re.match(r"(sol|robinhood)_([^_]+)_\d{8}_\d{6}\.json$", row_path.name, re.I)
            if match:
                ca = f"{match.group(1).lower()}:{match.group(2)}"

    symbol = identity.get("symbol") or result.get("symbol") or "?"

    def first_number(*values):
        for value in values:
            number = safe_float(value)
            if number is not None:
                return number
        return None

    score = first_number(
        decision.get("candidate_score"), decision.get("opportunity_score"),
        decision.get("opportunity"), result.get("candidate_score"),
    )
    status = decision.get("status") or result.get("status") or "UNKNOWN"
    mc = first_number(market.get("market_cap"), market.get("mc"), result.get("market_cap"))
    liq = first_number(market.get("liquidity"), market.get("liq"), result.get("liquidity"))
    holders = first_number(market.get("holder_count"), market.get("holders"), result.get("holders"))
    temporal_score = safe_float(temporal.get("temporal_score")) if isinstance(temporal, dict) else None
    if temporal_score is None:
        temporal_score = safe_float(result.get("temporal_score"))
    risk_score = safe_float(risk.get("risk_score")) if isinstance(risk, dict) else None
    quality = safe_float(risk.get("quality_score")) if isinstance(risk, dict) else None

    return {
        "chain": chain, "ca": ca, "symbol": symbol, "score": score,
        "status": status, "temporal": temporal_score, "risk": risk_score,
        "quality": quality, "mc": mc, "liq": liq, "holders": holders,
        "timestamp": extract_timestamp(row_path, raw), "file": str(row_path),
    }, None


def fmt_pct(value):
    return "-" if value is None else f"{value * 100:+.1f}%"


def fmt_num(value):
    if value is None:
        return "-"
    if abs(value) >= 1_000_000:
        return f"{value / 1_000_000:.2f}M"
    if abs(value) >= 1_000:
        return f"{value / 1_000:.1f}K"
    return f"{value:.0f}"


def classify_return(ret):
    if ret is None:
        return "N/A"
    if ret >= 1.00:
        return ">=+100%"
    if ret >= 0.50:
        return ">=+50%"
    if ret >= 0.20:
        return ">=+20%"
    if ret >= 0.10:
        return ">=+10%"
    if ret <= -0.50:
        return "<=-50%"
    if ret <= -0.20:
        return "<=-20%"
    return "OTHER"


def _print_bucket_table(title, buckets, outcome_rows, key, headers):
    print("\n" + "=" * 118)
    print(title)
    print("=" * 118)
    print(headers)
    print("-" * 118)
    for name, predicate in buckets:
        agg = aggregate([row for row in outcome_rows if predicate(row["base"][key])])
        if agg:
            print(
                f"{name:<20}{agg['n']:>6}{agg['avg']*100:>9.1f}%"
                f"{agg['median']*100:>9.1f}%{agg['win20']*100:>9.1f}%"
                f"{agg['win50']*100:>9.1f}%{agg['win100']*100:>9.1f}%"
            )


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default=r".\data\raw\gmgn_adapter", help="Directorio de snapshots JSON")
    parser.add_argument("--output", default=None, help="CSV de resultados detallados")
    args = parser.parse_args(argv)

    data_dir = Path(args.data_dir)
    files = sorted([*data_dir.glob("sol_*.json"), *data_dir.glob("robinhood_*.json")])
    print("=" * 118)
    print("M3M3 TRENCHER - V1.9 OUTCOME VALIDATOR")
    print("=" * 118)
    print(f"Data dir : {data_dir.resolve()}")
    print(f"JSON     : {len(files)}")
    print("Chains   : SOL + Robinhood")
    if not files:
        print("\nNo se encontraron snapshots sol_*.json")
        return 1

    rows, errors = [], 0
    for path in files:
        row, error = extract(path)
        if row:
            rows.append(row)
        else:
            errors += 1
    print(f"Loaded   : {len(rows)}")
    print(f"Errors   : {errors}")
    groups = build_token_groups(rows)
    outcome_rows = [outcome for items in groups.values() for outcome in outcomes_for_group(items)]
    print(f"Tokens   : {len(groups)}")
    print(f"Outcomes : {len(outcome_rows)}")

    if not outcome_rows:
        with_mc = sum(row["mc"] is not None for row in rows)
        with_ca = sum(bool(row["ca"]) for row in rows)
        multi = sum(len(items) >= 2 for items in groups.values())
        print("\nNo se han podido construir outcomes.")
        print(f"Snapshots con CA  : {with_ca}/{len(rows)}")
        print(f"Snapshots con MC  : {with_mc}/{len(rows)}")
        print(f"Tokens con >=2    : {multi}/{len(groups)}")
        if multi == 0:
            print("\nTodavía no hay suficientes snapshots consecutivos para medir resultados.")
            print("Ejecuta el batch de nuevo sobre los mismos tokens más tarde.")
        else:
            print("\nHay snapshots repetidos, pero faltan métricas compatibles para calcular el outcome.")
        return 0

    score_buckets = [
        ("<50", lambda value: value is not None and value < 50),
        ("50-59.99", lambda value: value is not None and 50 <= value < 60),
        ("60-69.99", lambda value: value is not None and 60 <= value < 70),
        ("70-79.99", lambda value: value is not None and 70 <= value < 80),
        ("80-89.99", lambda value: value is not None and 80 <= value < 90),
        (">=90", lambda value: value is not None and value >= 90),
    ]
    _print_bucket_table(
        "SCORE -> OUTCOME", score_buckets, outcome_rows, "score",
        f"{'BUCKET':<20}{'N':>6}{'AVG':>10}{'MEDIAN':>10}{'>=20%':>10}{'>=50%':>10}{'>=100%':>10}",
    )

    print("\n" + "=" * 118)
    print("STATUS -> OUTCOME")
    print("=" * 118)
    print(f"{'STATUS':<26}{'N':>6}{'AVG':>10}{'MEDIAN':>10}{'>=20%':>10}{'>=50%':>10}{'>=100%':>10}")
    print("-" * 118)
    for status in sorted({row["base"]["status"] for row in outcome_rows}):
        agg = aggregate([row for row in outcome_rows if row["base"]["status"] == status])
        if agg:
            print(f"{status:<26}{agg['n']:>6}{agg['avg']*100:>9.1f}%{agg['median']*100:>9.1f}%{agg['win20']*100:>9.1f}%{agg['win50']*100:>9.1f}%{agg['win100']*100:>9.1f}%")

    temporal_buckets = [
        ("TEMP <= -20", lambda value: value is not None and value <= -20),
        ("TEMP -19..-1", lambda value: value is not None and -20 < value < 0),
        ("TEMP 0..19", lambda value: value is not None and 0 <= value < 20),
        ("TEMP 20..39", lambda value: value is not None and 20 <= value < 40),
        ("TEMP 40..59", lambda value: value is not None and 40 <= value < 60),
        ("TEMP >=60", lambda value: value is not None and value >= 60),
    ]
    _print_bucket_table(
        "TEMPORAL SIGNAL", temporal_buckets, outcome_rows, "temporal",
        f"{'SIGNAL':<20}{'N':>6}{'AVG':>10}{'MEDIAN':>10}{'>=20%':>10}{'>=50%':>10}{'>=100%':>10}",
    )

    ranked = sorted(outcome_rows, key=lambda row: (row["base"]["score"] is not None, row["base"]["score"] or -1), reverse=True)
    print("\n" + "=" * 118)
    print("TOP SNAPSHOTS POR SCORE")
    print("=" * 118)
    print(f"{'SYMBOL':<14}{'STATUS':<24}{'SCORE':>8}{'TEMP':>8}{'MC':>10}{'NEXT MC':>10}{'RETURN':>10}")
    print("-" * 118)
    for row in ranked[:25]:
        base, nxt = row["base"], row["next"]
        print(f"{str(base['symbol'])[:13]:<14}{str(base['status'])[:23]:<24}{base['score'] if base['score'] is not None else 0:>8.2f}{base['temporal'] if base['temporal'] is not None else 0:>8.1f}{fmt_num(base['mc']):>10}{fmt_num(nxt['mc']):>10}{fmt_pct(row['mc_return']):>10}")

    output = Path(args.output) if args.output else data_dir / "outcome_validation_v1_9.csv"
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=[
            "ca", "symbol", "status", "score", "temporal", "risk", "quality", "timestamp",
            "mc_before", "mc_after", "mc_return", "liq_before", "liq_after", "liq_return",
            "holders_before", "holders_after", "holder_return", "elapsed_min", "base_file", "next_file", "outcome_class",
        ])
        writer.writeheader()
        for row in outcome_rows:
            base, nxt = row["base"], row["next"]
            writer.writerow({
                "ca": base["ca"], "symbol": base["symbol"], "status": base["status"],
                "score": base["score"], "temporal": base["temporal"], "risk": base["risk"], "quality": base["quality"],
                "timestamp": base["timestamp"].isoformat() if base["timestamp"] else "",
                "mc_before": base["mc"], "mc_after": nxt["mc"], "mc_return": row["mc_return"],
                "liq_before": base["liq"], "liq_after": nxt["liq"], "liq_return": row["liq_return"],
                "holders_before": base["holders"], "holders_after": nxt["holders"], "holder_return": row["holder_return"],
                "elapsed_min": row["elapsed_min"], "base_file": base["file"], "next_file": nxt["file"],
                "outcome_class": classify_return(row["mc_return"]),
            })
    print("\n" + "=" * 118)
    print("OUTPUT")
    print("=" * 118)
    print(f"CSV : {output.resolve()}")
    print("\nIMPORTANTE:")
    print("Este V1.9 mide SOLO el cambio entre snapshots disponibles.")
    print("No interpreta un salto entre snapshots como una predicción a tiempo fijo.")
    print("Para que el análisis sea estadísticamente útil necesitamos repetir snapshots")
    print("de los mismos tokens durante tiempo suficiente.")
    print("=" * 118)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
