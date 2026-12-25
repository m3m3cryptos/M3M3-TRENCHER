"""Read the wallet-view snapshot for the mobile API. Pure file read: no provider call, no write.

Each account sees the wallets bound to the GMGN API key plus the addresses in its own watchlist; wallets
another account added are not shown to it. A link on the wallet-view path makes the view UNAVAILABLE.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Any

from m3m3.core.safe_paths_v1 import unsafe_path_reason
from m3m3.wallet_view.collector_v1 import SCHEMA, default_output_dir, parse_precise

MAX_SNAPSHOT_BYTES = 2 * 1024 * 1024
MAX_HISTORY_BYTES = 4 * 1024 * 1024
MAX_HISTORY_POINTS = 500


def _read_capped(path: Path, cap: int) -> bytes | None:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return None
    try:
        with os.fdopen(fd, "rb") as handle:
            if os.fstat(handle.fileno()).st_nlink > 1:
                return None  # hard-linked: may be another file's contents
            raw = handle.read(cap + 1)
    except OSError:
        return None
    return None if len(raw) > cap else raw


def _age_seconds(stamp: Any, now: datetime) -> int | None:
    if not isinstance(stamp, str):
        return None
    try:
        at = datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return max(0, int((now - at).total_seconds()))


def _visible_after(read_at: Any, added: datetime | None) -> bool:
    """A watched wallet's data is visible to an account only when the collector read the watchlist strictly
    after that account added the address; key wallets (``added`` None) always."""
    if added is None:
        return True
    read = parse_precise(read_at)
    return read is not None and read > added


def _history(output_dir: Path, since: dict[str, datetime | None]) -> dict[str, list[list[Any]]]:
    """Points per address; for an address with a ``since`` time only points whose collection read the list
    after it."""
    raw = _read_capped(output_dir / "history.jsonl", MAX_HISTORY_BYTES)
    series: dict[str, list[list[Any]]] = {address: [] for address in since}
    if raw is None:
        return series
    for line in raw.decode("utf-8", errors="replace").splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if not isinstance(row, dict) or row.get("address") not in series:
            continue
        value = row.get("total_value_usd")
        at = row.get("at_utc")
        if isinstance(at, str) and _visible_after(row.get("watchlist_read_at_utc"), since[row["address"]]) \
                and (value is None or isinstance(value, (int, float))):
            series[row["address"]].append([at, value])
    return {address: points[-MAX_HISTORY_POINTS:] for address, points in series.items()}


def read_wallet_view(repository_root: Path, username: str, output_dir: Path | None = None,
                     now: datetime | None = None) -> dict[str, Any]:
    from m3m3.wallet_view.watchlist_v1 import WatchlistError, read_watch_entries
    root = Path(repository_root)
    output_dir = output_dir or default_output_dir(root)
    extra: dict[str, Any] = {}
    try:
        entries = read_watch_entries(root, username)
    except WatchlistError as exc:
        entries, extra = [], {"watchlist_error": exc.code}
    watchlist = [e["address"] for e in entries]
    added = {e["address"]: parse_precise(e["added_at_utc"]) for e in entries}

    def unavailable(reason: str) -> dict[str, Any]:
        return {"status": "UNAVAILABLE", "reason": reason, "read_only": True, "watchlist": watchlist, **extra}

    if unsafe_path_reason(root, output_dir / "latest.json") or unsafe_path_reason(root, output_dir / "history.jsonl"):
        return unavailable("UNSAFE_PATH")
    raw = _read_capped(output_dir / "latest.json", MAX_SNAPSHOT_BYTES)
    if raw is None:
        return unavailable("NOT_COLLECTED")
    try:
        snapshot = json.loads(raw)
    except ValueError:
        snapshot = None
    if not isinstance(snapshot, dict) or snapshot.get("schema") != SCHEMA or not isinstance(snapshot.get("wallets"), list):
        return unavailable("INVALID_SNAPSHOT")
    read_at = snapshot.get("watchlist_read_at_utc")
    since: dict[str, datetime | None] = {}
    wallets = []
    for w in snapshot["wallets"]:
        if not isinstance(w, dict) or not isinstance(w.get("address"), str):
            continue
        if w.get("source") == "gmgn_key":
            since[w["address"]] = None
        elif w["address"] in added and added[w["address"]] is not None \
                and _visible_after(read_at, added[w["address"]]):
            since[w["address"]] = added[w["address"]]  # only what was collected after this account added it
        else:
            continue
        wallets.append(w)
    # Errors and status this account sees come from its own wallets, the key's wallets and snapshot-wide
    # errors only: a hidden wallet's failure, or how many other accounts' wallets did not fit, never shows.
    # A global WALLETS_NOT_COLLECTED from an older snapshot would reveal other accounts' lists: never passed on.
    global_errors = [e for e in snapshot.get("errors", []) if not str(e).startswith("WALLETS_NOT_COLLECTED")] \
        if isinstance(snapshot.get("errors"), list) else []
    skipped = snapshot.get("not_collected") if isinstance(snapshot.get("not_collected"), list) else []

    def own(item: Any) -> bool:
        if not isinstance(item, dict):
            return False
        address = item.get("address")
        if not isinstance(address, str):
            return False  # malformed entry: never counted for anyone
        if item.get("source") == "gmgn_key":
            return True
        return added.get(address) is not None and _visible_after(read_at, added[address])
    own_skipped = sum(1 for item in skipped if own(item))
    if own_skipped:
        global_errors.append(f"WALLETS_NOT_COLLECTED:{own_skipped}")
    if snapshot.get("status") not in ("COMPLETE", "PARTIAL"):
        snapshot_status = snapshot.get("status")
    else:
        partial = bool(global_errors) or any(w.get("errors") for w in wallets)
        snapshot_status = "PARTIAL" if partial else "COMPLETE"
    return {
        "status": "AVAILABLE",
        "read_only": True,
        "snapshot_status": snapshot_status,
        "collected_at_utc": snapshot.get("collected_at_utc"),
        "age_seconds": _age_seconds(snapshot.get("collected_at_utc"), now or datetime.now(timezone.utc)),
        "sources": snapshot.get("sources"),
        "errors": global_errors,
        "wallets": wallets,
        "history": _history(output_dir, since),
        "watchlist": watchlist,
        **extra,
    }
