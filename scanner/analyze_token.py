import argparse
import json
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    from .config import DB_PATH
except Exception:
    DB_PATH = Path(__file__).resolve().parents[1] / "data" / "trenches.db"

COOLDOWN_FILE = Path(__file__).resolve().parents[1] / "data" / ".gmgn_cooldown.json"
INTER_REQUEST_DELAY = 1.5
DEFAULT_COOLDOWN_SECONDS = 60


def num(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def fmt_money(value):
    value = num(value)
    if value is None:
        return "N/A"
    if abs(value) >= 1_000_000:
        return f"${value / 1_000_000:.2f}M"
    if abs(value) >= 1_000:
        return f"${value / 1_000:.2f}K"
    return f"${value:.2f}"


def fmt_pct(value):
    value = num(value)
    if value is None:
        return "N/A"
    if abs(value) <= 1:
        value *= 100
    return f"{value:.2f}%"


def short_address(address: str) -> str:
    if len(address) <= 12:
        return address
    return f"{address[:4]}...{address[-4:]}"


def get_value(data: Any, *keys: str, default=None):
    if not isinstance(data, dict):
        return default
    for key in keys:
        if key in data and data[key] is not None:
            return data[key]
    return default


def unwrap(data: Any) -> Any:
    if isinstance(data, dict):
        # Preserve the full /v1/token/info response shape.  The actual GMGN
        # response contains useful nested objects: price, pool, dev, stat, link.
        if any(k in data for k in ("price", "stat", "dev", "link", "wallet_tags_stat")):
            return data
        for key in ("data", "result", "token", "security", "pool"):
            value = data.get(key)
            if isinstance(value, (dict, list)):
                return value
    return data


def _read_cooldown() -> float:
    try:
        payload = json.loads(COOLDOWN_FILE.read_text(encoding="utf-8"))
        return float(payload.get("until_epoch", 0))
    except Exception:
        return 0.0


def _write_cooldown(until_epoch: float, reason: str = "") -> None:
    COOLDOWN_FILE.parent.mkdir(parents=True, exist_ok=True)
    COOLDOWN_FILE.write_text(
        json.dumps({
            "until_epoch": until_epoch,
            "until": datetime.fromtimestamp(until_epoch, timezone.utc).isoformat(),
            "reason": reason,
        }, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )


def _parse_reset_seconds(message: str) -> int | None:
    # GMGN emits either "~22s remaining" or an explicit local reset timestamp.
    m = re.search(r"~\s*(\d+)s\s+remaining", message, re.I)
    if m:
        return int(m.group(1)) + 5
    m = re.search(r"resets at .*?\(~\s*(\d+)s\s+remaining\)", message, re.I)
    if m:
        return int(m.group(1)) + 5
    return None


def _is_rate_limit(message: str) -> bool:
    text = message.upper()
    return "429" in text or "RATE_LIMIT" in text or "RATE LIMIT" in text


def check_local_cooldown() -> None:
    until = _read_cooldown()
    remaining = int(until - time.time())
    if remaining > 0:
        raise RuntimeError(
            f"GMGN cooldown activo durante ~{remaining}s. "
            "No se enviarán peticiones para evitar ampliar el bloqueo."
        )


def set_rate_limit_cooldown(message: str) -> None:
    seconds = _parse_reset_seconds(message) or DEFAULT_COOLDOWN_SECONDS
    _write_cooldown(time.time() + seconds, message)


def run_gmgn(*args: str) -> Any:
    """One read-only GMGN request. A 429 immediately activates global cooldown."""
    check_local_cooldown()
    exe = shutil.which("gmgn-cli")
    if not exe:
        raise RuntimeError("gmgn-cli no está instalado o no está en PATH.")

    command = [exe, *args, "--raw"]
    proc = subprocess.run(
        command,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
    )
    stdout = proc.stdout.strip()
    stderr = proc.stderr.strip()
    detail = stderr or stdout or f"exit={proc.returncode}"

    if proc.returncode != 0:
        if _is_rate_limit(detail):
            set_rate_limit_cooldown(detail)
        raise RuntimeError(detail)

    try:
        return json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"GMGN no devolvió JSON válido: {exc}\n{stdout[:1000]}")


def check_gmgn_config() -> None:
    exe = shutil.which("gmgn-cli")
    if not exe:
        raise RuntimeError("No encuentro gmgn-cli en PATH.")
    proc = subprocess.run(
        [exe, "config", "--check"], capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=30,
    )
    if proc.returncode != 0:
        detail = (proc.stdout + "\n" + proc.stderr).strip()
        raise RuntimeError("La configuración de GMGN no está lista. Ejecuta gmgn-cli config --check\n\n" + detail)


def local_history(chain: str, address: str) -> dict:
    result = {"snapshots": 0, "first": None, "last": None, "latest": {}}
    db = Path(DB_PATH)
    if not db.exists():
        return result
    try:
        conn = sqlite3.connect(db)
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            "SELECT id, symbol, name FROM tokens WHERE chain=? AND address=? LIMIT 1",
            (chain, address),
        ).fetchone()
        if not row:
            conn.close(); return result
        rows = conn.execute(
            "SELECT * FROM snapshots WHERE token_id=? ORDER BY timestamp ASC, id ASC",
            (row["id"],),
        ).fetchall()
        result["snapshots"] = len(rows)
        if rows:
            result["first"] = rows[0]["timestamp"]
            result["last"] = rows[-1]["timestamp"]
            result["latest"] = dict(rows[-1])
        conn.close()
    except Exception:
        pass
    return result






















def holder_metrics(raw: Any, creator_address: str | None = None, snapshot_epoch: float | None = None) -> dict:
    """Compatibility entrypoint backed by the canonical holder intelligence layer."""
    from m3m3.wallet_intelligence import holder_metrics as canonical_holder_metrics
    return canonical_holder_metrics(raw, creator_address, snapshot_epoch)

def build_market(info: dict) -> dict:
    price = get_value(info.get("price"), "price") if isinstance(info, dict) else None
    if price is None: price = get_value(info, "price", "price_usd")
    supply = get_value(info, "circulating_supply")
    mc = get_value(info, "market_cap", "market_cap_usd")
    if mc is None and price is not None and supply is not None:
        p, s = num(price), num(supply)
        if p is not None and s is not None:
            mc = p * s
    p = info.get("price", {}) if isinstance(info, dict) and isinstance(info.get("price"), dict) else {}
    return {
        "price": price,
        "market_cap": mc,
        "liquidity": get_value(info, "liquidity", "liquidity_usd"),
        "volume_1h": get_value(p, "volume_1h"),
        "volume_24h": get_value(p, "volume_24h"),
        "buys_24h": get_value(p, "buys_24h"),
        "sells_24h": get_value(p, "sells_24h"),
        "swaps_24h": get_value(p, "swaps_24h"),
        "holder_count": get_value(info, "holder_count"),
        "volume_1m": get_value(p, "volume_1m"),
        "volume_5m": get_value(p, "volume_5m"),
        "volume_6h": get_value(p, "volume_6h"),
        "buy_volume_1h": get_value(p, "buy_volume_1h"),
        "sell_volume_1h": get_value(p, "sell_volume_1h"),
    }



def _fraction(value):
    """Normalize GMGN percentages to the canonical 0..1 representation."""
    value = num(value)
    if value is None:
        return None
    return value / 100.0 if abs(value) > 1 else value


def build_snapshot(info: dict, security: dict, pool: dict, hm: dict, chain: str, address: str) -> dict:
    """Map the live GMGN token-info report into the canonical SQLite snapshot contract."""
    market = build_market(info)
    price = info.get("price", {}) if isinstance(info.get("price"), dict) else {}
    stat = info.get("stat", {}) if isinstance(info.get("stat"), dict) else {}
    dev = info.get("dev", {}) if isinstance(info.get("dev"), dict) else {}
    wstat = info.get("wallet_tags_stat", {}) if isinstance(info.get("wallet_tags_stat"), dict) else {}
    pool = pool if isinstance(pool, dict) else {}
    security = security if isinstance(security, dict) else {}

    buy24 = num(get_value(price, "buy_volume_24h"))
    sell24 = num(get_value(price, "sell_volume_24h"))
    net_buy = None if buy24 is None and sell24 is None else (buy24 or 0.0) - (sell24 or 0.0)
    volume24 = num(get_value(price, "volume_24h"))
    buy_ratio = None if volume24 in (None, 0) or buy24 is None else buy24 / volume24
    liq = num(market.get("liquidity"))
    mc = num(market.get("market_cap"))
    liq_mc = None if mc in (None, 0) or liq is None else liq / mc
    swaps24 = get_value(price, "swaps_24h")
    avg_swap = None if swaps24 in (None, 0) or volume24 is None else volume24 / float(swaps24)

    # Holder concentration is calculated from the ordered top-100 response.
    top5 = _fraction(hm.get("top5_concentration"))
    top10 = _fraction(hm.get("top10_concentration"))
    top20 = _fraction(hm.get("top20_concentration"))

    return {
        "chain": chain, "address": address,
        "symbol": get_value(info, "symbol"), "name": get_value(info, "name"),
        "creator": get_value(dev, "creator_address"),
        "launchpad": get_value(info, "launchpad"),
        "launchpad_platform": get_value(info, "launchpad_platform", "launchpad_platform_name"),
        "created_timestamp": get_value(info, "creation_timestamp"),
        "market_cap": num(market.get("market_cap")), "liquidity": liq, "price": num(market.get("price")),
        "volume_1m": num(get_value(price, "volume_1m")), "volume_5m": num(get_value(price, "volume_5m")),
        "volume_1h": num(get_value(price, "volume_1h")), "volume_6h": num(get_value(price, "volume_6h")), "volume_24h": volume24,
        "buy_volume_1m": num(get_value(price, "buy_volume_1m")), "buy_volume_5m": num(get_value(price, "buy_volume_5m")),
        "buy_volume_1h": num(get_value(price, "buy_volume_1h")), "buy_volume_6h": num(get_value(price, "buy_volume_6h")), "buy_volume_24h": buy24,
        "sell_volume_1m": num(get_value(price, "sell_volume_1m")), "sell_volume_5m": num(get_value(price, "sell_volume_5m")),
        "sell_volume_1h": num(get_value(price, "sell_volume_1h")), "sell_volume_6h": num(get_value(price, "sell_volume_6h")), "sell_volume_24h": sell24,
        "buys_1m": get_value(price, "buys_1m"), "buys_5m": get_value(price, "buys_5m"), "buys_1h": get_value(price, "buys_1h"), "buys_24h": get_value(price, "buys_24h"),
        "sells_1m": get_value(price, "sells_1m"), "sells_5m": get_value(price, "sells_5m"), "sells_1h": get_value(price, "sells_1h"), "sells_24h": get_value(price, "sells_24h"),
        "swaps_1m": get_value(price, "swaps_1m"), "swaps_5m": get_value(price, "swaps_5m"), "swaps_1h": get_value(price, "swaps_1h"), "swaps_24h": swaps24,
        "net_buy_24h": net_buy,
        "progress": num(get_value(info, "launchpad_progress")),
        "holder_count": get_value(info, "holder_count"),
        # Existing ML contract keeps the GMGN top10 rate as a 0..1 value.
        "top_10_holder_rate": _fraction(get_value(stat, "top_10_holder_rate", default=get_value(dev, "top_10_holder_rate"))),
        "top70_sniper_hold_rate": _fraction(get_value(stat, "top70_sniper_hold_rate")),
        "smart_degen_count": get_value(wstat, "smart_wallets"), "renowned_count": get_value(wstat, "renowned_wallets"), "sniper_count": get_value(wstat, "sniper_wallets"),
        "bot_degen_rate": _fraction(get_value(stat, "bot_degen_rate")), "fresh_wallet_rate": _fraction(get_value(stat, "fresh_wallet_rate")),
        "rug_ratio": _fraction(get_value(security, "rug_ratio")),
        "bundler_rate": _fraction(get_value(stat, "top_bundler_trader_percentage")),
        "insider_rate": None, "entrapment_ratio": _fraction(get_value(stat, "top_entrapment_trader_percentage")),
        "creator_balance_rate": _fraction(get_value(stat, "creator_hold_rate")),
        "creator_created_count": get_value(dev, "creator_created_count", default=get_value(info, "creator_created_count")),
        "creator_created_open_count": get_value(dev, "creator_open_count"),
        "creator_created_open_ratio": None,
        "is_honeypot": get_value(security, "honeypot", "is_honeypot"),
        "is_wash_trading": None, "owner_renounced": get_value(security, "renounced_mint"), "open_source": get_value(security, "open_source"),
        "x_followers": None, "twitter_rename_count": None, "twitter_create_token_count": None, "telegram_call_count": None, "visiting_count": None,
        "liquidity_to_mc": liq_mc, "buy_ratio": buy_ratio, "average_swap_usd": avg_swap,
        "gmgn_category": None,
        "snapshot_source": "gmgn_manual_analyze_token",
        "top5_holder_rate": top5, "top20_holder_rate": top20,
        "creator_token_balance": num(get_value(dev, "creator_token_balance")),
        "creator_token_status": get_value(dev, "creator_token_status"),
        "dev_team_hold_rate": _fraction(get_value(stat, "dev_team_hold_rate")),
        "smart_wallets": get_value(wstat, "smart_wallets"), "fresh_wallets": get_value(wstat, "fresh_wallets"),
        "sniper_wallets": get_value(wstat, "sniper_wallets"), "bundler_wallets": get_value(wstat, "bundler_wallets"),
        "rat_trader_wallets": get_value(wstat, "rat_trader_wallets"), "renowned_wallets": get_value(wstat, "renowned_wallets"),
        "whale_wallets": get_value(wstat, "whale_wallets"), "top_wallets": get_value(wstat, "top_wallets"),
        "transfer_in_wallets": hm.get("tag_counts", {}).get("transfer_in"),
        "chip_observed_float_rate": hm.get("observed_float_rate"),
        # GMGN Top-100 chip analytics, kept separate from the legacy token-info rates.
        "chip_avg_holding_days": hm.get("avg_holding_days"),
        "chip_transfer_received_rate": hm.get("transfer_received_rate"),
        "chip_risk_wallet_rate": hm.get("risk_wallet_rate"),
        "chip_bundler_rate": hm.get("bundler_rate"),
        "chip_sniper_rate": hm.get("sniper_rate"),
        "chip_fresh_wallet_rate": hm.get("fresh_wallet_rate"),
        "chip_top5_sell_count": hm.get("top5_sell_count"),
        "chip_top5_profitable_count": hm.get("top5_profitable_count"),
        "chip_top5_selling_count": hm.get("top5_selling_count"),
        "chip_top5_sell_float_rate": hm.get("top5_sell_float_rate"),
        "chip_diamond_hands_count": hm.get("diamond_hands_count"),
        "chip_diamond_hands_rate": hm.get("diamond_hands_rate"),
        "chip_smart_money_count": hm.get("smart_money_count"),
        "chip_kol_count": hm.get("kol_count"),
        "chip_whale_count": hm.get("whale_count"),
        "chip_same_source_count": hm.get("same_source_count"),
        "chip_same_source_rate": hm.get("same_source_rate"),
        "chip_synchronized_count": hm.get("synchronized_count"),
        "chip_synchronized_rate": hm.get("synchronized_rate"),
        "chip_high_balance_count": hm.get("high_balance_count"),
        "chip_high_balance_rate": hm.get("high_balance_rate"),
        "chip_high_balance_usd": hm.get("high_balance_usd"),
        "chip_low_balance_count": hm.get("low_balance_count"),
        "chip_low_balance_rate": hm.get("low_balance_rate"),
        "chip_dev_buying": 1 if hm.get("dev_buying") else 0,
        "chip_dev_buy_amount": (hm.get("dev_activity") or {}).get("buy_amount"),
        "chip_dev_buy_volume": (hm.get("dev_activity") or {}).get("buy_volume"),
        "chip_dev_buy_tx_count": (hm.get("dev_activity") or {}).get("buy_tx_count"),
        "chip_dev_sell_amount": (hm.get("dev_activity") or {}).get("sell_amount"),
        "chip_dev_sell_volume": (hm.get("dev_activity") or {}).get("sell_volume"),
        "chip_dev_sell_tx_count": (hm.get("dev_activity") or {}).get("sell_tx_count"),
        "chip_dev_netflow_usd": (hm.get("dev_activity") or {}).get("netflow_usd"),
        "chip_dev_netflow_amount": (hm.get("dev_activity") or {}).get("netflow_amount"),
        "chip_dev_selling": 1 if hm.get("dev_selling") else 0,
        "chip_dev_realized_profit": hm.get("dev_realized_profit"),
        "chip_dev_historical_token_count": get_value(dev, "creator_created_count"),
        "chip_dev_migrated_token_count": get_value(dev, "creator_migrated_count", "migrated_token_count"),
        "chip_dev_ath_market_cap": num(get_value(dev.get("ath_token_info", {}) if isinstance(dev.get("ath_token_info"), dict) else {}, "ath_mc")),
    }


def save_snapshot_to_db(snapshot: dict, timestamp: str | None = None, evidence=None) -> tuple[bool, str]:
    """Persist through the canonical storage boundary and optionally retain raw provider evidence."""
    from .storage import connection_with_schema, save_snapshot, save_snapshot_evidence

    ts = timestamp or datetime.now().astimezone().replace(tzinfo=None).isoformat(timespec="seconds")
    conn = connection_with_schema()
    try:
        snapshot_id = save_snapshot(conn, snapshot, ts)
        if snapshot_id is None:
            conn.rollback()
            return False, f"duplicate snapshot at {ts}"
        if evidence is not None:
            save_snapshot_evidence(conn, snapshot_id, "gmgn_manual_analyze_token", evidence)
        conn.commit()
        return True, ts
    finally:
        conn.close()

def print_section(title: str):
    print("\n" + "=" * 78); print(title); print("=" * 78)


def main():
    parser = argparse.ArgumentParser(description="M3M3 Trencher: análisis manual read-only de un token mediante GMGN.")
    parser.add_argument("--chain", default="sol")
    parser.add_argument("--address", required=True)
    parser.add_argument("--no-holders", action="store_true")
    parser.add_argument("--no-traders", action="store_true")
    parser.add_argument("--info-only", action="store_true", help="Solo una petición token info")
    parser.add_argument("--delay", type=float, default=INTER_REQUEST_DELAY, help="Segundos entre peticiones (default 1.5)")
    parser.add_argument("--json", action="store_true", dest="json_output")
    parser.add_argument("--output")
    parser.add_argument("--save-snapshot", action="store_true", help="Guarda esta lectura GMGN como snapshot histórico en SQLite")
    args = parser.parse_args()

    try:
        check_gmgn_config(); check_local_cooldown()
    except Exception as exc:
        print(f"ERROR GMGN: {exc}", file=sys.stderr); return 2

    address, chain = args.address.strip(), args.chain.strip().lower()
    report = {"chain": chain, "address": address, "queries": {}, "local_history": local_history(chain, address), "holder_metrics": {}}

    commands = {"info": ("token", "info", "--chain", chain, "--address", address)}
    if not args.info_only:
        commands.update({
            "security": ("token", "security", "--chain", chain, "--address", address),
            "pool": ("token", "pool", "--chain", chain, "--address", address),
        })
        if not args.no_holders:
            commands["holders"] = ("token", "holders", "--chain", chain, "--address", address, "--limit", "100", "--order-by", "amount_percentage", "--direction", "desc")
        if not args.no_traders:
            commands["traders"] = ("token", "traders", "--chain", chain, "--address", address, "--limit", "20")

    rate_limited = False
    for idx, (name, command) in enumerate(commands.items()):
        try:
            if idx: time.sleep(max(0.0, args.delay))
            report["queries"][name] = run_gmgn(*command)
        except Exception as exc:
            msg = str(exc)
            report["queries"][name] = {"_error": msg}
            if _is_rate_limit(msg):
                rate_limited = True
                # Critical: never send the remaining requests after a 429.
                for remaining_name in list(commands.keys())[idx + 1:]:
                    report["queries"][remaining_name] = {"_skipped": "GMGN rate-limit cooldown activo; no se realizó la petición."}
                break

    info = unwrap(report["queries"].get("info"))
    security = unwrap(report["queries"].get("security"))
    pool = unwrap(report["queries"].get("pool"))
    creator_for_holders = get_value(info.get("dev") if isinstance(info, dict) else {}, "creator_address")
    report["holder_metrics"] = holder_metrics(report["queries"].get("holders"), creator_for_holders, datetime.now(timezone.utc).timestamp())
    market = build_market(info if isinstance(info, dict) else {})
    report["derived"] = {"market": market}

    # Temporal chip delta: compare this point-in-time reading with the last
    # canonical SQLite snapshot for the same chain/address. No future labels
    # or fabricated values are involved.
    previous_snapshot = report.get("local_history", {}).get("latest")
    if isinstance(previous_snapshot, dict) and report.get("holder_metrics"):
        delta_keys = [
            "top5_holder_rate", "top20_holder_rate", "chip_observed_float_rate",
            "chip_avg_holding_days", "chip_transfer_received_rate", "chip_risk_wallet_rate",
            "chip_bundler_rate", "chip_sniper_rate", "chip_fresh_wallet_rate",
            "chip_top5_sell_float_rate", "chip_diamond_hands_rate", "chip_dev_realized_profit"
        ]
        current_snapshot_preview = build_snapshot(info if isinstance(info, dict) else {}, security if isinstance(security, dict) else {}, pool if isinstance(pool, dict) else {}, report["holder_metrics"], chain, address)
        chip_delta = {}
        for key in delta_keys:
            a, b = num(current_snapshot_preview.get(key)), num(previous_snapshot.get(key))
            if a is not None and b is not None:
                chip_delta[key] = a - b
        if chip_delta:
            prev_ts = previous_snapshot.get("timestamp")
            cur_ts = current_snapshot_preview.get("timestamp") or datetime.now().astimezone().replace(tzinfo=None).isoformat(timespec="seconds")
            elapsed_seconds = None
            try:
                elapsed_seconds = (datetime.fromisoformat(cur_ts) - datetime.fromisoformat(prev_ts)).total_seconds() if prev_ts else None
            except Exception:
                elapsed_seconds = None
            report["chip_delta"] = {
                "previous_timestamp": prev_ts,
                "current_timestamp": cur_ts,
                "elapsed_seconds": elapsed_seconds,
                "delta": chip_delta,
            }

    hm = report.get("holder_metrics") or {}
    if hm:
        print_section("CHIP ANALYSIS (TOP-100 HOLDERS)")
        for label, key in (("Wallet holders", "returned_holders"), ("Top5 concentration", "top5_concentration"), ("Top10 concentration", "top10_concentration"), ("Top20 concentration", "top20_concentration"), ("Avg holding days", "avg_holding_days"), ("Risk wallet float", "risk_wallet_rate"), ("Bundler float", "bundler_rate"), ("Sniper float", "sniper_rate"), ("Fresh wallet float", "fresh_wallet_rate"), ("Transfer-in float", "transfer_received_rate"), ("Top5 selling", "top5_selling_count"), ("Top5 profitable", "top5_profitable_count"), ("Diamond hands", "diamond_hands_count"), ("Dev buying", "dev_buying"), ("Dev selling", "dev_selling"), ("Dev realized profit", "dev_realized_profit")):
            value = hm.get(key)
            if key.endswith("rate") or key in ("top5_concentration", "top10_concentration", "top20_concentration"):
                display = fmt_pct(_fraction(value))
            elif key == "dev_realized_profit":
                display = fmt_money(value)
            elif key == "avg_holding_days":
                display = "N/A" if value is None else f"{value:.2f} d"
            else:
                display = "N/A" if value is None else value
            print(f"{label:<25}{display}")
        if report.get("chip_delta"):
            td = report["chip_delta"]
            prev_ts = td.get("previous_timestamp") or "N/A"
            elapsed = td.get("elapsed_seconds")
            elapsed_text = "N/A" if elapsed is None else f"{elapsed/60:.1f} min"
            print("\nTEMPORAL DELTA (vs previous SQLite snapshot)")
            print("-" * 78)
            print(f"Previous snapshot       {prev_ts}")
            print(f"Interval                {elapsed_text}")
            pretty = {
                "top5_holder_rate": "Top5 concentration",
                "top20_holder_rate": "Top20 concentration",
                "chip_observed_float_rate": "Observed float",
                "chip_avg_holding_days": "Avg holding days",
                "chip_transfer_received_rate": "Transfer-in float",
                "chip_risk_wallet_rate": "Risk wallet float",
                "chip_bundler_rate": "Bundler float",
                "chip_sniper_rate": "Sniper float",
                "chip_fresh_wallet_rate": "Fresh wallet float",
                "chip_top5_sell_float_rate": "Top5 sell float",
                "chip_diamond_hands_rate": "Diamond hands float",
                "chip_dev_realized_profit": "DEV realized profit",
            }
            for key, label in pretty.items():
                value = td["delta"].get(key)
                if value is None:
                    continue
                if key == "chip_avg_holding_days":
                    display = f"{value:+.3f} d"
                elif key == "chip_dev_realized_profit":
                    display = fmt_money(value)
                else:
                    display = f"{value*100:+.2f} pp"
                print(f"{label:<25}{display}")
            print("-" * 78)

    if args.save_snapshot:
        try:
            if not isinstance(info, dict):
                raise RuntimeError("No hay token info válido; no se guarda snapshot.")
            snapshot = build_snapshot(info, security if isinstance(security, dict) else {}, pool if isinstance(pool, dict) else {}, report["holder_metrics"], chain, address)
            saved, detail = save_snapshot_to_db(snapshot, evidence=report["queries"])
            if saved:
                try:
                    from .dev_reputation import capture_dev_observation
                    conn = sqlite3.connect(DB_PATH)
                    row = conn.execute("SELECT id FROM tokens WHERE chain=? AND address=?", (chain, address)).fetchone()
                    conn.close()
                    creator = info.get("dev") if isinstance(info, dict) else None
                    rep = capture_dev_observation(token=snapshot, token_id=row[0] if row else None, creator=creator, holders_payload=report["queries"].get("holders"), timestamp=detail) if row else {}
                    report["dev_reputation"] = rep
                except Exception as rep_exc:
                    report["dev_reputation"] = {"error": str(rep_exc)}
            report["snapshot_persistence"] = {"saved": saved, "detail": detail, "source": "gmgn_manual_analyze_token"}
            if not saved:
                print(f"Snapshot: NO GUARDADO ({detail})")
            else:
                print(f"Snapshot: GUARDADO ({detail})")
                report["local_history"] = local_history(chain, address)
        except Exception as exc:
            report["snapshot_persistence"] = {"saved": False, "error": str(exc)}
            print(f"Snapshot: ERROR ({exc})")

    if args.output:
        out = Path(args.output); out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    if args.json_output:
        print(json.dumps(report, indent=2, ensure_ascii=False)); return 0

    symbol = get_value(info, "symbol", default="?")
    name = get_value(info, "name", default="?")
    print("=" * 78); print("M3M3 TRENCHER - TOKEN ANALYSIS"); print("=" * 78)
    print(f"Token:       {symbol} | {name}\nChain:       {chain}\nAddress:     {short_address(address)}")

    print_section("MARKET")
    for label, key in (("Price", "price"), ("Market cap", "market_cap"), ("Liquidity", "liquidity"), ("Volume 1h", "volume_1h"), ("Volume 24h", "volume_24h")):
        print(f"{label:<13}{fmt_money(market.get(key))}")
    print(f"Buys 24h:    {market.get('buys_24h', 'N/A')}")
    print(f"Sells 24h:   {market.get('sells_24h', 'N/A')}")
    print(f"Holders:     {market.get('holder_count', 'N/A')}")

    print_section("SECURITY")
    security = security if isinstance(security, dict) else {}
    for key in ("top_10_holder_rate", "burn_ratio"):
        print(f"{key:<25}{fmt_pct(get_value(security, key))}")
    for key in ("is_honeypot", "honeypot", "is_renounced", "renounced", "open_source", "is_blacklist", "blacklist", "can_sell", "can_not_sell"):
        print(f"{key:<25}{get_value(security, key, default='N/A')}")
    print(f"buy_tax{'':<19}{fmt_pct(get_value(security, 'buy_tax'))}")
    print(f"sell_tax{'':<18}{fmt_pct(get_value(security, 'sell_tax'))}")

    print_section("DEV / HOLDER SIGNALS")
    dev = info.get("dev", {}) if isinstance(info, dict) else {}
    stat = info.get("stat", {}) if isinstance(info, dict) else {}
    wstat = info.get("wallet_tags_stat", {}) if isinstance(info, dict) else {}
    for label, value in (
        ("Creator", get_value(dev, "creator_address")),
        ("Creator balance", get_value(dev, "creator_token_balance")),
        ("Creator status", get_value(dev, "creator_token_status")),
        ("Creator created", get_value(dev, "creator_open_count")),
        ("Top10 holder rate", get_value(stat, "top_10_holder_rate")),
        ("Dev/team hold rate", get_value(stat, "dev_team_hold_rate")),
        ("Bot/degen rate", get_value(stat, "bot_degen_rate")),
        ("Fresh wallet rate", get_value(stat, "fresh_wallet_rate")),
        ("Bundler trader rate", get_value(stat, "top_bundler_trader_percentage")),
        ("Entrapment trader rate", get_value(stat, "top_entrapment_trader_percentage")),
        ("Smart wallets", get_value(wstat, "smart_wallets")),
        ("Fresh wallets", get_value(wstat, "fresh_wallets")),
        ("Sniper wallets", get_value(wstat, "sniper_wallets")),
        ("Bundler wallets", get_value(wstat, "bundler_wallets")),
    ):
        if isinstance(value, (float, int)) or (isinstance(value, str) and value.replace('.', '', 1).isdigit()):
            if "rate" in label.lower(): value = fmt_pct(value)
        print(f"{label:<25}{value if value is not None else 'N/A'}")

    print_section("HOLDER STRUCTURE")
    hm = report["holder_metrics"]
    if hm:
        print(f"Returned holders:        {hm.get('returned_holders', 0)}")
        print(f"Top 5 concentration:     {hm.get('top5_concentration', 0):.2f}%")
        print(f"Top 10 concentration:    {hm.get('top10_concentration', 0):.2f}%")
        print(f"Top 20 concentration:    {hm.get('top20_concentration', 0):.2f}%")
        print(f"Average holding days:    {hm.get('avg_holding_days'):.2f}" if hm.get('avg_holding_days') is not None else "Average holding days:    N/A")
        print(f"Risk wallet float:        {fmt_pct(hm.get('risk_wallet_rate'))}")
        print(f"Bundler float:            {fmt_pct(hm.get('bundler_rate'))}")
        print(f"Sniper float:             {fmt_pct(hm.get('sniper_rate'))}")
        print(f"Fresh wallet float:       {fmt_pct(hm.get('fresh_wallet_rate'))}")
        print(f"Transfer-received float:  {fmt_pct(hm.get('transfer_received_rate'))}")
        print(f"Diamond hands:            {hm.get('diamond_hands_count', 'N/A')} | {fmt_pct(hm.get('diamond_hands_rate'))}")
        print(f"Top5 selling:             {hm.get('top5_selling_count', 'N/A')} | profitable {hm.get('top5_profitable_count', 'N/A')}")
        for key, value in hm.get("tag_counts", {}).items(): print(f"{key:<25}{value}")
    else: print("No se pudo obtener el listado de holders.")

    print_section("POOL")
    pool = pool if isinstance(pool, dict) else {}
    for key in ("pool_address", "exchange", "liquidity", "base_reserve", "quote_reserve", "base_reserve_value", "quote_reserve_value"):
        value = get_value(pool, key)
        if value is not None: print(f"{key:<25}{value}")

    print_section("LOCAL M3M3 HISTORY")
    hist = report["local_history"]
    print(f"Snapshots:                {hist['snapshots']}\nFirst snapshot:           {hist['first'] or 'N/A'}\nLast snapshot:            {hist['last'] or 'N/A'}")

    print_section("RESULT")
    errors = [k for k, v in report["queries"].items() if isinstance(v, dict) and "_error" in v]
    skipped = [k for k, v in report["queries"].items() if isinstance(v, dict) and "_skipped" in v]
    ok = len(report["queries"]) - len(errors) - len(skipped)
    print(f"GMGN queries OK:          {ok}/{len(report['queries'])}")
    if errors: print("Failed queries:           " + ", ".join(errors))
    if skipped: print("Skipped after 429:        " + ", ".join(skipped))
    if rate_limited: print("GMGN STATUS:              RATE-LIMIT COOLDOWN ACTIVADO")
    print("Modo:                     READ-ONLY")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
