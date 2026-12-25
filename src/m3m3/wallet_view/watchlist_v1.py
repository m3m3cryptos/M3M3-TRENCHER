"""Public Solana addresses each mobile account follows in the Wallet tab (added from the app).

Only public addresses: a value that is not a 32-byte base58 Solana address is rejected, so a private key
(64 bytes) or a seed phrase can never be stored. Each account has its own list of at most ``MAX_WATCHED``
entries; one account can neither read nor change another's. The file lives in the wallet-view directory
(never a campaign store or ``data/``), is changed under an inter-process lock and replaced atomically.

A file that exists but cannot be read (damaged, linked, oversized, old format, duplicate keys or entries,
more entries than the cap) is never treated as empty or trimmed: reads report ``WATCHLIST_UNREADABLE`` and
changes are refused, so no accepted address is silently lost.

Each entry records when the account added it (``added_at_utc``); the wallet view shows that account only
snapshots and history points collected from then on, so adding a known address never reveals that someone
else was following it earlier.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import threading
from typing import Any

from m3m3.core.interprocess_lock_v1 import InterProcessLock, LockTimeout
from m3m3.core.safe_paths_v1 import unsafe_path_reason
from m3m3.events.solana_transaction_v1 import solana_address
from m3m3.wallet_view.collector_v1 import (MAX_WALLETS, WalletViewRefused, default_output_dir, now_precise,
                                           parse_precise, refuse_link, replace_file)

MAX_WATCHED = MAX_WALLETS
FILE_NAME = "watchlist.json"
LOCK_NAME = "watchlist.lock"
FORMAT_VERSION = 2
MAX_FILE_BYTES = 64 * 1024
MAX_ACCOUNTS = 64
LOCK_TIMEOUT_SECONDS = 2.0
_LOCK = threading.Lock()


class WatchlistError(ValueError):
    """Rejected change or unreadable list; ``code`` is safe to return to the client."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _path(repository_root: Path) -> Path:
    return default_output_dir(Path(repository_root)) / FILE_NAME


def _no_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    keys = [key for key, _ in pairs]
    if len(set(keys)) != len(keys):
        raise ValueError("duplicate key")
    return dict(pairs)


def _stamp(value: Any) -> str:
    if parse_precise(value) is None:  # canonical, microsecond UTC stamp only
        raise ValueError("added_at_utc")
    return value


def _load(repository_root: Path) -> dict[str, list[dict[str, str]]]:
    """account -> [{address, added_at_utc}]. Missing file: {}. Anything else unreadable raises
    WATCHLIST_UNREADABLE."""
    root = Path(repository_root)
    path = _path(root)
    if unsafe_path_reason(root, path) is not None:
        raise WatchlistError("WATCHLIST_UNREADABLE")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return {}
    except OSError:
        raise WatchlistError("WATCHLIST_UNREADABLE") from None
    try:
        with os.fdopen(fd, "rb") as handle:
            if os.fstat(handle.fileno()).st_nlink > 1:
                raise WatchlistError("WATCHLIST_UNREADABLE")  # hard-linked: may be another file's contents
            raw = handle.read(MAX_FILE_BYTES + 1)
        data = json.loads(raw, object_pairs_hook=_no_duplicate_keys) if len(raw) <= MAX_FILE_BYTES else None
    except (OSError, ValueError, RecursionError):
        raise WatchlistError("WATCHLIST_UNREADABLE") from None
    if not isinstance(data, dict) or data.get("version") != FORMAT_VERSION or not isinstance(data.get("users"), dict) \
            or len(data["users"]) > MAX_ACCOUNTS:
        raise WatchlistError("WATCHLIST_UNREADABLE")
    users: dict[str, list[dict[str, str]]] = {}
    for account, entries in data["users"].items():
        if not isinstance(account, str) or not account or not isinstance(entries, list) \
                or not 0 < len(entries) <= MAX_WATCHED:
            raise WatchlistError("WATCHLIST_UNREADABLE")
        out: list[dict[str, str]] = []
        for item in entries:
            try:
                if not isinstance(item, dict) or set(item) != {"address", "added_at_utc"}:
                    raise ValueError("entry")
                entry = {"address": solana_address(item["address"]), "added_at_utc": _stamp(item["added_at_utc"])}
            except (TypeError, ValueError):
                raise WatchlistError("WATCHLIST_UNREADABLE") from None
            if any(e["address"] == entry["address"] for e in out):
                raise WatchlistError("WATCHLIST_UNREADABLE")
            out.append(entry)
        users[account] = out
    return users


def read_watch_entries(repository_root: Path, username: str) -> list[dict[str, str]]:
    """The account's own entries ({address, added_at_utc}), in order. Raises WatchlistError when unreadable."""
    return [dict(e) for e in _load(repository_root).get(username, [])]


def read_watchlist(repository_root: Path, username: str) -> list[str]:
    """The account's own addresses, in order. Raises WatchlistError when the file is unreadable."""
    return [e["address"] for e in read_watch_entries(repository_root, username)]


def watched_addresses(repository_root: Path, rotate: int = 0, exclude: frozenset[str] = frozenset()) -> list[str]:
    """Every account's addresses for the collector, taken in turn (round robin) from each account in their
    own order, starting from account ``rotate`` (mod the number of accounts), so one account's list never
    pushes another account's first addresses out and no account is always last; no duplicates. Addresses in
    ``exclude`` (the key's wallets, collected anyway) are skipped first, so they never use up an account's turn."""
    lists = [[e["address"] for e in entries if e["address"] not in exclude]
             for _, entries in sorted(_load(repository_root).items())]
    if lists:
        start = rotate % len(lists)
        lists = lists[start:] + lists[:start]
    seen: list[str] = []
    for rank in range(MAX_WATCHED):
        for addresses in lists:
            if rank < len(addresses) and addresses[rank] not in seen:
                seen.append(addresses[rank])
    return seen


def _open_lock(root: Path, lock_path: Path) -> InterProcessLock:
    """Acquire the watchlist lock. A linked or hard-linked lock file (it could be another program's lock), a
    lock that cannot be opened (a directory, no access) or a timeout raises WatchlistError, never OSError."""
    if unsafe_path_reason(root, lock_path) is not None:
        raise WatchlistError("WATCHLIST_UNREADABLE")
    try:
        refuse_link(lock_path)
    except WalletViewRefused:
        raise WatchlistError("WATCHLIST_UNREADABLE") from None
    lock = InterProcessLock(lock_path, LOCK_TIMEOUT_SECONDS)
    try:
        lock.acquire()
    except LockTimeout:
        raise WatchlistError("WATCHLIST_BUSY") from None
    except OSError:
        raise WatchlistError("WATCHLIST_UNREADABLE") from None
    return lock


def read_for_collection(repository_root: Path, rotate: int = 0,
                        exclude: frozenset[str] = frozenset()) -> tuple[list[str], str]:
    """(watched addresses, read time) for the collector, taken under the same inter-process lock as
    change_watchlist: an addition is stamped and published atomically with respect to this read, so a read time
    later than an addition always means the addition was in the list that was read."""
    root = Path(repository_root)
    path = _path(root)
    if not path.parent.is_dir():
        return [], now_precise()
    if unsafe_path_reason(root, path.parent / LOCK_NAME) is not None:
        raise WatchlistError("WATCHLIST_UNREADABLE")
    lock = _open_lock(root, path.parent / LOCK_NAME)
    try:
        read_at = now_precise()
        return watched_addresses(root, rotate=rotate, exclude=exclude), read_at
    finally:
        lock.release()


def validate_change(action: Any, address: Any) -> tuple[str, str]:
    """Check a request without touching the file. Returns (action, normalized address)."""
    if action not in ("add", "remove"):
        raise WatchlistError("INVALID_ACTION")
    if not isinstance(address, str) or len(address) > 64:
        raise WatchlistError("INVALID_ADDRESS")
    try:
        return action, solana_address(address.strip())
    except (TypeError, ValueError):
        raise WatchlistError("INVALID_ADDRESS") from None


def change_watchlist(repository_root: Path, username: str, action: Any, address: Any) -> list[str]:
    """Add or remove one public address in the account's own list. Raises WatchlistError (client-safe)."""
    if not isinstance(username, str) or not username:
        raise WatchlistError("INVALID_ACCOUNT")
    action, address = validate_change(action, address)
    root = Path(repository_root)
    path = _path(root)
    with _LOCK:
        # Check the whole path before creating anything: a linked var/ must not get a directory made in it.
        if unsafe_path_reason(root, path.parent / LOCK_NAME) is not None:
            raise WatchlistError("WATCHLIST_UNREADABLE")
        path.parent.mkdir(parents=True, exist_ok=True)
        if unsafe_path_reason(root, path.parent / LOCK_NAME) is not None:
            raise WatchlistError("WATCHLIST_UNREADABLE")
        lock = _open_lock(root, path.parent / LOCK_NAME)
        try:
            users = _load(root)  # re-read under the lock: concurrent changes are never lost
            current = users.get(username, [])
            addresses = [e["address"] for e in current]
            if action == "add":
                if address in addresses:
                    return addresses
                if len(current) >= MAX_WATCHED:
                    raise WatchlistError("WATCHLIST_FULL")
                if username not in users and len(users) >= MAX_ACCOUNTS:
                    raise WatchlistError("WATCHLIST_FULL")
                updated = [*current, {"address": address, "added_at_utc": now_precise()}]
            else:
                if address not in addresses:
                    return addresses
                updated = [e for e in current if e["address"] != address]
            if updated:
                users[username] = updated
            else:
                users.pop(username, None)
            payload = json.dumps({"version": FORMAT_VERSION, "users": users}, sort_keys=True).encode("utf-8")
            try:
                replace_file(path, payload)
            except WalletViewRefused:
                raise WatchlistError("WATCHLIST_UNREADABLE") from None
            return [e["address"] for e in updated]
        finally:
            lock.release()
