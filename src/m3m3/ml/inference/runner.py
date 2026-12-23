"""Canonical batch ranking runner for M3M3 Trencher.

Consumes raw GMGN adapter snapshots, canonical inference and signal runtime.
No persistence, trading, or model training side effects beyond writing the
requested ranking artifact.
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path
from typing import Any

from m3m3.ml.inference.predictor import predict
from m3m3.signals import decision_for


def short(ca: Any) -> str:
    value = str(ca or "?")
    return value if len(value) <= 10 else f"{value[:4]}...{value[-4:]}"


def collect_latest(input_dir: Path) -> dict[str, tuple[Path, dict[str, Any]]]:
    latest: dict[str, tuple[Path, dict[str, Any]]] = {}
    for path in [*input_dir.glob("sol_*.json"), *input_dir.glob("robinhood_*.json")]:
        try:
            obj = json.loads(path.read_text(encoding="utf-8"))
            identity = obj.get("normalized", {}).get("identity", {}) or {}
            ca = identity.get("address") or obj.get("address") or obj.get("ca")
            if not ca:
                continue
            chain = str(
                identity.get("chain")
                or obj.get("chain")
                or ("robinhood" if str(ca).lower().startswith("0x") else "sol")
            ).lower()
            latest[f"{chain}|{ca}"] = (path, obj)
        except Exception:
            continue
    return latest


def rank_directory(input_dir: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for identity_key, (path, obj) in collect_latest(input_dir).items():
        try:
            identity = obj.get("normalized", {}).get("identity", {}) or {}
            chain = str(identity.get("chain") or obj.get("chain") or identity_key.split("|", 1)[0]).lower()
            ca = identity.get("address") or identity_key.split("|", 1)[-1]
            prediction = predict(obj)
            decision = decision_for(obj)
            market = obj.get("normalized", {}).get("market", {}) or {}
            rows.append({
                "file": path.name,
                "symbol": identity.get("symbol") or "?",
                "chain": chain,
                "ca": ca,
                "status": decision.get("status"),
                "candidate_score": decision.get("candidate_score"),
                "market_cap": market.get("market_cap"),
                "liquidity": market.get("liquidity"),
                **prediction,
            })
        except Exception as exc:
            rows.append({"file": path.name, "ca": identity_key.split("|", 1)[-1], "chain": identity_key.split("|", 1)[0], "error": str(exc)})
    rows.sort(key=lambda row: row.get("meta_rank_score", -1), reverse=True)
    return rows


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="M3M3 Trencher canonical ML batch ranking")
    parser.add_argument("--input-dir", default="data/raw/gmgn_adapter")
    parser.add_argument("--out", default="data/training/ml_rankings_v3.json")
    args = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[4]
    rows = rank_directory(root / args.input_dir)
    out = root / args.out
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(rows, indent=2, default=str), encoding="utf-8")
    print("=" * 100)
    print("M3M3 TRENCHER - ML RANKING V3 | CANONICAL")
    print("=" * 100)
    print(f"Latest tokens: {len(rows)}")
    print("Chains:", ", ".join(f"{chain}={count}" for chain, count in sorted(Counter(r.get("chain", "sol") for r in rows).items())))
    print(f"{'SYMBOL':<14} {'CA':<14} {'5m':>8} {'10m':>8} {'30m':>8} {'META':>8} {'SCORE':>8} {'STATUS':<20}")
    print("-" * 100)
    for row in rows[:30]:
        print(f"{str(row.get('symbol', '?'))[:14]:<14} {short(row.get('ca')):<14} {row.get('probability_5m', 0):>7.2%} {row.get('probability_10m', 0):>7.2%} {row.get('probability_30m', 0):>7.2%} {row.get('meta_rank_score', 0):>7.2%} {float(row.get('candidate_score') or 0):>7.2f} {str(row.get('status') or '')[:20]:<20}")
    print("\nJSON:", out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
