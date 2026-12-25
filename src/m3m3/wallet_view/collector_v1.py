"""Collect a read-only snapshot of the wallets bound to the owner's GMGN API key.

Hard boundaries (docs/architecture/WALLET_VIEW_V1.md):

* Read-only. Only the GMGN commands in ``GMGN_ALLOWLIST`` (API key only) and the Solana RPC methods in
  ``RPC_ALLOWLIST`` are ever called. ``portfolio holdings`` is excluded because GMGN requires
  ``GMGN_PRIVATE_KEY`` for it, the key that also enables swaps and orders; ``GMGNClient`` removes that
  variable from the child environment in any case.
* Never during a campaign. The collector refuses (and writes nothing) when any run of the repository is
  LIVE, or its state cannot be established (UNKNOWN, an unreadable run index, or a run directory the index
  does not account for): fail closed. The check is repeated before provider calls and before writing, so a
  campaign that starts mid-collection stops it without output. Provider budget belongs to campaigns.
* Bounded: at most ``MAX_GMGN_CALLS`` GMGN calls per run, paced, and a GMGN rate limit stops every further
  GMGN call (no retry). Missing values stay null with a reason; nothing is invented.
* Its own files only: ``latest.json`` (atomic replace) and ``history.jsonl`` under ``var/wallet-view`` of
  the repository, never campaign stores or ``data/``. A link anywhere on that path refuses the run.
* A wallet total is published only when every part is known: SOL cash, every token-account lookup and the
  price of every held token. Otherwise it is null and the wallet carries the reason.
"""
from __future__ import annotations

import argparse
from decimal import Decimal
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import math
import os
import re
import secrets
import stat
from pathlib import Path
import sys
import time
from typing import Any, Callable, Iterator, Mapping, Sequence
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from m3m3.core.atomic_replace_v1 import replace_with_retry
from m3m3.core.interprocess_lock_v1 import InterProcessLock, LockTimeout
from m3m3.core.safe_paths_v1 import unsafe_path_reason
from m3m3.events.solana_transaction_v1 import solana_address

SCHEMA = "m3m3.wallet_view.snapshot.v1"
CHAIN = "sol"
SOL_MINT = "So11111111111111111111111111111111111111112"
SPL_TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
TOKEN_PROGRAMS = (SPL_TOKEN_PROGRAM, TOKEN_2022_PROGRAM)
GMGN_ALLOWLIST = frozenset({
    ("portfolio", "info"), ("portfolio", "stats"), ("portfolio", "profits"),
    ("portfolio", "activity"), ("token", "info"),
})
RPC_ALLOWLIST = frozenset({"getBalance", "getTokenAccountsByOwner"})
DEFAULT_PUBLIC_RPC = "https://api.mainnet-beta.solana.com"
PNL_PERIODS = ("1d", "7d", "30d", "all")
STATS_PERIODS = ("7d", "30d")
MAX_WALLETS = 5
MAX_GMGN_CALLS = 60
MAX_PRICED_TOKENS = 20
MAX_ACTIVITY = 30
GMGN_MIN_INTERVAL_SECONDS = 6.0  # GMGN free plan: about 10 requests per minute (B04 cap 10-12/min)
MAX_RPC_BYTES = 8 * 1024 * 1024
MAX_HISTORY_LINES = 5000
GUARD_RECHECK_SECONDS = 0.0  # re-check before every provider call
LAMPORTS_PER_SOL = 1_000_000_000

EXIT_OK, EXIT_PARTIAL, EXIT_REFUSED, EXIT_FAILED = 0, 1, 3, 4


class WalletViewRefused(RuntimeError):
    """Collection must not run now (campaign activity, unknown state or another collector)."""


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


PRECISE_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def now_precise() -> str:
    """UTC with microseconds, for ordering a watchlist addition against the moment a collection read the list."""
    return datetime.now(timezone.utc).strftime(PRECISE_FORMAT)


def parse_precise(value: Any) -> datetime | None:
    """A canonical PRECISE_FORMAT stamp, else None (non-canonical spellings never compare lexically)."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.strptime(value, PRECISE_FORMAT)
    except ValueError:
        return None
    return parsed if parsed.strftime(PRECISE_FORMAT) == value else None


def _number(value: Any) -> float | None:
    """GMGN sends decimal strings or numbers; anything else (or non-finite) is unknown, never 0."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
    elif isinstance(value, str) and value.strip():
        try:
            number = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    return number if math.isfinite(number) else None


def _unwrap(payload: Any) -> Any:
    if isinstance(payload, Mapping) and "data" in payload and isinstance(payload["data"], (Mapping, list)):
        return payload["data"]
    return payload


def _iso_from_unix(value: Any) -> str | None:
    number = _number(value)
    if number is None or number <= 0:
        return None
    if number > 10_000_000_000:  # milliseconds
        number /= 1000
    try:
        return datetime.fromtimestamp(number, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OverflowError, OSError, ValueError):
        return None


# ---- campaign guard ---------------------------------------------------------------------------------------

def campaign_guard(repository_root: Path, run_index: Callable[[Path], Mapping[str, Any]] | None = None) -> None:
    """Refuse while any run is LIVE or of unknown state. Fails closed when the index cannot be read."""
    if run_index is None:
        from m3m3.dashboard.read_model_v1 import DashboardReadModelV1

        def run_index(root: Path) -> Mapping[str, Any]:
            return DashboardReadModelV1(root).runs()
    try:
        runs = run_index(repository_root).get("runs")
    except Exception as exc:  # noqa: BLE001 - any failure means "unknown": refuse
        raise WalletViewRefused(f"RUN_INDEX_UNREADABLE:{type(exc).__name__}") from None
    if not isinstance(runs, list):
        raise WalletViewRefused("RUN_INDEX_UNREADABLE")
    blocking = [
        f"{record.get('run_id')}:{record.get('status')}" for record in runs
        if not isinstance(record, Mapping) or record.get("status") not in ("CLOSED", "HISTORICAL")
    ]
    if blocking:
        raise WalletViewRefused("CAMPAIGN_ACTIVE_OR_UNKNOWN:" + ",".join(map(str, blocking)))
    indexed = {str(record.get("run_id")) for record in runs}
    directories = run_directories(repository_root)
    from m3m3.dashboard.read_model_v1 import CALIBRATION_CAMPAIGN_ROOT
    campaigns = frozenset(name for relative, name in directories if relative == CALIBRATION_CAMPAIGN_ROOT)
    unaccounted = [name for relative, name in directories
                   if not _accounted(name, relative, indexed, campaigns, CALIBRATION_CAMPAIGN_ROOT)]
    if unaccounted:
        # The index skips runs it cannot read (e.g. a damaged contract.json); such a run may be LIVE.
        raise WalletViewRefused("RUN_NOT_IN_INDEX:" + ",".join(sorted(unaccounted)[:10]))


def run_directories(repository_root: Path) -> list[tuple[str, str]]:
    """(run root, name) of every directory under the dashboard's run roots, read independently of the
    index. Fails closed."""
    from m3m3.dashboard.read_model_v1 import RUN_ROOTS
    names: set[tuple[str, str]] = set()
    for _kind, relative in RUN_ROOTS:
        base = Path(repository_root) / relative
        try:
            entries = list(base.iterdir())
        except FileNotFoundError:
            continue
        except OSError:
            raise WalletViewRefused(f"RUN_ROOT_UNREADABLE:{relative}") from None
        try:
            names.update((relative, entry.name) for entry in entries if entry.is_dir())
        except OSError:
            raise WalletViewRefused(f"RUN_ROOT_UNREADABLE:{relative}") from None
    return sorted(names)


def _accounted(name: str, relative: str, indexed: set[str], campaigns: frozenset[str], campaign_root: str) -> bool:
    if name in indexed:
        return True
    if relative == campaign_root:
        return False  # a campaign folder is always a run of its own, whatever its name ends with
    # Per-chain folders of an indexed calibration campaign (same rule as the dashboard) belong to its run.
    from m3m3.dashboard.read_model_v1 import CALIBRATION_CHAIN_SUFFIXES, _is_calibration_chain_subrun_v1
    if not _is_calibration_chain_subrun_v1(name, campaigns):
        return False
    return any(name.endswith(suffix) and name[:-len(suffix)] in indexed for suffix in CALIBRATION_CHAIN_SUFFIXES)


@contextmanager
def _collector_lock(output_dir: Path) -> Iterator[None]:
    """OS-level exclusive lock: released by the kernel when the holder exits, so it is never stale and
    never removed by another collector. The lock file itself stays in place."""
    refuse_link(output_dir / "collector.lock")
    lock = InterProcessLock(output_dir / "collector.lock", timeout=0)
    try:
        lock.acquire()
    except LockTimeout:
        raise WalletViewRefused("ANOTHER_COLLECTOR_RUNNING") from None
    try:
        yield
    finally:
        lock.release()


# ---- providers ----------------------------------------------------------------------------------------------

class GMGNReader:
    """Allowlisted, paced and budgeted GMGN calls. A rate limit stops all further calls."""

    def __init__(self, client: Any, *, max_calls: int = MAX_GMGN_CALLS,
                 min_interval: float = GMGN_MIN_INTERVAL_SECONDS, sleep: Callable[[float], None] = time.sleep,
                 monotonic: Callable[[], float] = time.monotonic,
                 before_call: Callable[[], None] | None = None) -> None:
        self.client = client
        self.before_call = before_call
        self.max_calls = max_calls
        self.min_interval = min_interval
        self.sleep = sleep
        self.monotonic = monotonic
        self.calls = 0
        self.stopped: str | None = None
        self._last: float | None = None

    def call(self, args: Sequence[str]) -> tuple[Any, str | None]:
        """Return (payload, error_code). Never raises for provider problems."""
        args = [str(arg) for arg in args]
        if tuple(args[:2]) not in GMGN_ALLOWLIST:
            raise ValueError(f"GMGN command not in the read-only allowlist: {' '.join(args[:2])}")
        if self.stopped:
            return None, self.stopped
        if self.calls >= self.max_calls:
            return None, "GMGN_CALL_BUDGET_EXHAUSTED"
        if self._last is not None:
            wait = self.min_interval - (self.monotonic() - self._last)
            if wait > 0:
                self.sleep(wait)
        if self.before_call is not None:
            self.before_call()  # raises WalletViewRefused if a campaign started meanwhile
        self._last = self.monotonic()
        self.calls += 1
        try:
            response = self.client.run([*args, "--raw"])
        except ValueError:
            # Not JSON (an error page, a bare "429", "RATE_LIMIT"...): the provider state is unknown, so no
            # further GMGN call is made in this run.
            self.stopped = "GMGN_NON_OBJECT_RESPONSE"
            return None, self.stopped
        except Exception as exc:  # noqa: BLE001 - timeouts, missing CLI, cancelled
            return None, f"GMGN_CALL_FAILED:{type(exc).__name__}"
        payload = getattr(response, "payload", None)
        if _rate_limited(response, payload):
            self.stopped = "GMGN_RATE_LIMITED"
            return None, self.stopped
        if getattr(response, "returncode", 1) != 0:
            return None, "GMGN_NONZERO_EXIT"
        if isinstance(payload, Mapping) and payload.get("code") not in (None, 0, "0"):
            return None, "GMGN_ERROR_CODE"
        return _unwrap(payload), None


_RATE_PHRASES = ("rate limit", "too many requests")
_HTTP_429 = re.compile(r"(?<![0-9.])429(?![0-9]|\.[0-9])")


def _rate_limited(response: Any, payload: Any) -> bool:
    """A rate limit in the payload, in stderr, or (after a failed exit) in stdout.

    A successful response's stdout is data (prices and balances can contain "429"), so it is never scanned.
    """
    def throttled(text: str) -> bool:
        text = text.lower().replace("_", " ")
        return any(phrase in text for phrase in _RATE_PHRASES) or bool(_HTTP_429.search(text))

    failed = getattr(response, "returncode", 1) != 0
    if throttled(str(getattr(response, "stderr", "") or "")):  # stderr is diagnostics, whatever the exit code
        return True
    if failed and throttled(str(getattr(response, "stdout", "") or "")):
        return True
    if isinstance(payload, Mapping):
        if str(payload.get("code")).strip() == "429":
            return True
        return any(throttled(str(payload.get(key) or "")) for key in ("message", "msg"))
    return False


class SolanaRpcReader:
    """Minimal JSON-RPC client limited to two read-only methods."""

    def __init__(self, endpoint: str, *, timeout: float = 20.0, opener: Callable[..., Any] = urlopen,
                 before_call: Callable[[], None] | None = None) -> None:
        parsed = urlsplit(endpoint)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("RPC endpoint must be HTTP(S)")
        self.endpoint = endpoint
        self.host = parsed.hostname
        self.timeout = timeout
        self.opener = opener
        self.before_call = before_call
        self.calls = 0

    def call(self, method: str, params: list[Any]) -> tuple[Any, str | None]:
        if method not in RPC_ALLOWLIST:
            raise ValueError(f"RPC method not in the read-only allowlist: {method}")
        if self.before_call is not None:
            self.before_call()  # raises WalletViewRefused if a campaign started meanwhile
        self.calls += 1
        body = json.dumps({"jsonrpc": "2.0", "id": self.calls, "method": method, "params": params}).encode()
        request = Request(self.endpoint, data=body, method="POST", headers={
            "Content-Type": "application/json", "Accept": "application/json", "User-Agent": "M3M3-Trencher/1.0",
        })
        try:
            with self.opener(request, timeout=self.timeout) as response:
                raw = response.read(MAX_RPC_BYTES + 1)
        except HTTPError as exc:
            return None, "RPC_RATE_LIMITED" if exc.code == 429 else "RPC_HTTP_ERROR"
        except (URLError, TimeoutError, OSError):
            return None, "RPC_TRANSPORT_ERROR"
        if len(raw) > MAX_RPC_BYTES:
            return None, "RPC_RESPONSE_TOO_LARGE"
        try:
            payload = json.loads(raw)
        except ValueError:
            return None, "RPC_INVALID_JSON"
        if not isinstance(payload, dict) or payload.get("id") != self.calls or "error" in payload:
            return None, "RPC_ERROR"
        return payload.get("result"), None


# ---- parsing ------------------------------------------------------------------------------------------------

def _wallets_from_info(payload: Any) -> list[str]:
    """Solana wallets bound to the API key. Tolerant of the envelope; every address is validated."""
    candidates: list[Any] = []
    if isinstance(payload, list):
        candidates = payload
    elif isinstance(payload, Mapping):
        for key in ("wallets", "list", "wallet_list", "addresses"):
            if isinstance(payload.get(key), list):
                candidates = payload[key]
                break
    wallets: list[str] = []
    for item in candidates:
        if isinstance(item, str):
            address, chain = item, CHAIN
        elif isinstance(item, Mapping):
            address = item.get("address") or item.get("wallet_address") or item.get("wallet")
            chain = str(item.get("chain") or CHAIN).lower()
        else:
            continue
        if chain not in (CHAIN, "solana"):
            continue
        try:
            solana_address(address)
        except (TypeError, ValueError):
            continue
        if address not in wallets:
            wallets.append(address)
    return wallets


def _pnl(payload: Any) -> dict[str, float | None] | None:
    rows = payload.get("list") if isinstance(payload, Mapping) else None
    row = rows[0] if isinstance(rows, list) and rows and isinstance(rows[0], Mapping) else (
        payload if isinstance(payload, Mapping) else None)
    if row is None:
        return None
    return {
        "realized_usd": _number(row.get("realized_profit")),
        "unrealized_usd": _number(row.get("unrealized_profit")),
        "total_usd": _number(row.get("total_profit")),
        "cost_usd": _number(row.get("total_cost")),
    }


def _stats(payload: Any) -> dict[str, float | None] | None:
    row = payload[0] if isinstance(payload, list) and payload and isinstance(payload[0], Mapping) else payload
    if not isinstance(row, Mapping):
        return None
    winrate = _number(row.get("winrate"))
    return {
        "realized_usd": _number(row.get("realized_profit")),
        "unrealized_usd": _number(row.get("unrealized_profit")),
        "winrate": winrate if winrate is not None and 0 <= winrate <= 1 else None,
        "cost_usd": _number(row.get("total_cost")),
        "buys": _number(row.get("buy_count")),
        "sells": _number(row.get("sell_count")),
    }


def _activity(payload: Any) -> list[dict[str, Any]]:
    rows = payload.get("activities") if isinstance(payload, Mapping) else None
    out = []
    for row in rows if isinstance(rows, list) else []:
        if not isinstance(row, Mapping):
            continue
        token = row.get("token") if isinstance(row.get("token"), Mapping) else {}
        kind = row.get("event_type") or row.get("type")
        out.append({
            "tx_hash": row.get("tx_hash") if isinstance(row.get("tx_hash"), str) else None,
            "type": kind if isinstance(kind, str) else None,
            "mint": token.get("address") if isinstance(token.get("address"), str) else None,
            "symbol": token.get("symbol") if isinstance(token.get("symbol"), str) else None,
            "token_amount": _number(row.get("token_amount")),
            "cost_usd": _number(row.get("cost_usd")),
            "price_usd": _number(row.get("price_usd")),
            "at_utc": _iso_from_unix(row.get("timestamp")),
        })
    return out[:MAX_ACTIVITY]


def _token_price(payload: Any) -> tuple[float | None, str | None]:
    info = payload if isinstance(payload, Mapping) else {}
    price = info.get("price")
    value = _number(price.get("price")) if isinstance(price, Mapping) else _number(price)
    symbol = info.get("symbol")
    return value, symbol if isinstance(symbol, str) else None


def _token_accounts(result: Any, program: str = "") -> tuple[dict[str, float], int | None]:
    """(mint -> ui amount summed across accounts, zero balances dropped; unparseable account count).

    The count is None when the response itself has no account list: the holdings are then unknown.
    """
    value = result.get("value") if isinstance(result, Mapping) else None
    if not isinstance(value, list):
        return {}, None
    amounts: dict[str, float] = {}
    overflowed: set[str] = set()
    unparseable = 0
    for item in value:
        try:
            info = item["account"]["data"]["parsed"]["info"]
            mint = solana_address(info["mint"])
            amount = _ui_amount(info["tokenAmount"], scaled_ui_allowed=program == TOKEN_2022_PROGRAM)
        except (KeyError, TypeError, ValueError, AttributeError, ArithmeticError):
            unparseable += 1
            continue
        if amount is None:
            unparseable += 1
        elif amount > 0:
            if mint in overflowed:
                continue
            total = amounts.get(mint, 0.0) + amount
            if not math.isfinite(total):
                # Summing accounts of one mint overflowed: the whole position is unknown, never a partial sum.
                unparseable += 1
                overflowed.add(mint)
                amounts.pop(mint, None)
                continue
            amounts[mint] = total
    return amounts, unparseable


U64_MAX = 2**64 - 1


def _ui_amount(token_amount: Mapping[str, Any], *, scaled_ui_allowed: bool = False) -> float | None:
    """The displayed balance, or None when it cannot be trusted (the account is then unknown, never zero).

    The raw ``amount`` must be a u64 and ``decimals`` 0-255. ``uiAmountString`` is the balance when present:
    Token-2022 scaled-UI and interest-bearing mints legitimately report a UI amount that differs from
    raw / 10**decimals, so only a zero/non-zero disagreement with the raw amount is a contradiction. Without
    it the balance is raw / 10**decimals. A non-finite result is unknown.
    """
    raw, decimals = token_amount.get("amount"), token_amount.get("decimals")
    if not isinstance(raw, str) or not raw.isdigit() or len(raw) > 20 or int(raw) > U64_MAX \
            or type(decimals) is not int or not 0 <= decimals <= 255:
        return None
    units = int(raw)
    reported = token_amount.get("uiAmountString")
    if reported is None:
        value = Decimal(units).scaleb(-decimals)
    else:
        try:
            value = Decimal(str(reported))
        except ArithmeticError:
            return None
        if not value.is_finite() or value < 0 or (units == 0) != (value == 0):
            return None
        # Legacy SPL has no UI scaling: the UI amount must be exactly raw / 10**decimals. Only Token-2022
        # (scaled-UI and interest-bearing extensions) may legitimately report another value.
        if not scaled_ui_allowed and value != Decimal(units).scaleb(-decimals):
            return None
    result = float(value)
    if not math.isfinite(result) or (value > 0 and result == 0.0):
        return None  # overflow or underflow to 0.0 would silently change the balance
    return result


# ---- collection -------------------------------------------------------------------------------------------

def collect_wallet(address: str, gmgn: GMGNReader, rpc: SolanaRpcReader,
                   prices: dict[str, tuple[float | None, str | None]]) -> dict[str, Any]:
    errors: list[str] = []

    def gm(args: Sequence[str]) -> Any:
        payload, error = gmgn.call(args)
        if error:
            errors.append(f"{' '.join(args[:2])}:{error}")
        return payload

    def price(mint: str) -> tuple[float | None, str | None]:
        if mint not in prices:
            payload = gm(["token", "info", "--chain", CHAIN, "--address", mint])
            prices[mint] = _token_price(payload) if payload is not None else (None, None)
        return prices[mint]

    balance, error = rpc.call("getBalance", [address, {"commitment": "confirmed"}])
    lamports = balance.get("value") if isinstance(balance, Mapping) else None
    sol = lamports / LAMPORTS_PER_SOL if type(lamports) is int and lamports >= 0 else None
    if error or sol is None:
        errors.append(f"getBalance:{error or 'INVALID'}")
    holdings: dict[str, float] = {}
    holdings_known = True
    for program in TOKEN_PROGRAMS:
        result, error = rpc.call("getTokenAccountsByOwner", [
            address, {"programId": program}, {"encoding": "jsonParsed", "commitment": "confirmed"}])
        if error:
            errors.append(f"getTokenAccountsByOwner:{error}")
            holdings_known = False
            continue
        amounts, unparseable = _token_accounts(result, program)
        if unparseable is None:
            errors.append("getTokenAccountsByOwner:INVALID")
            holdings_known = False
            continue
        if unparseable:
            errors.append(f"getTokenAccountsByOwner:UNPARSEABLE_ACCOUNTS:{unparseable}")
            holdings_known = False
        for mint, amount in amounts.items():
            holdings[mint] = holdings.get(mint, 0.0) + amount
    sol_price, _ = price(SOL_MINT)
    positions = []
    for index, (mint, amount) in enumerate(sorted(holdings.items(), key=lambda kv: -kv[1])):
        token_price, symbol = price(mint) if index < MAX_PRICED_TOKENS else (None, None)
        positions.append({
            "mint": mint, "symbol": symbol, "amount": amount, "price_usd": token_price,
            "value_usd": amount * token_price if token_price is not None else None,
            "priced": index < MAX_PRICED_TOKENS,
        })
    positions.sort(key=lambda p: -(p["value_usd"] or 0.0))
    cash_usd = sol * sol_price if sol is not None and sol_price is not None else None
    if sol is not None and sol_price is None:
        errors.append("SOL_PRICE_MISSING")
    unpriced = sum(1 for p in positions if p["priced"] and p["price_usd"] is None)
    not_requested = sum(1 for p in positions if not p["priced"])
    if unpriced:
        errors.append(f"PRICE_MISSING:{unpriced}")
    if not_requested:
        errors.append(f"PRICE_NOT_REQUESTED:{not_requested}")
    valued = [p["value_usd"] for p in positions]
    # Subtotal and total only when every part is known; a partial sum is never shown as a value.
    positions_known = holdings_known and all(v is not None for v in valued)
    positions_usd = sum(valued) if positions_known else None
    complete_value = cash_usd is not None and positions_known
    pnl = {period: _pnl(gm(["portfolio", "profits", "--chain", CHAIN, "--wallet", address, "--period", period]))
           for period in PNL_PERIODS}
    stats = {period: _stats(gm(["portfolio", "stats", "--chain", CHAIN, "--wallet", address, "--period", period]))
             for period in STATS_PERIODS}
    activity = _activity(gm(["portfolio", "activity", "--chain", CHAIN, "--wallet", address,
                             "--limit", str(MAX_ACTIVITY)]))
    return {
        "address": address, "chain": CHAIN,
        "sol_balance": sol, "sol_price_usd": sol_price, "cash_usd": cash_usd,
        "positions": positions, "positions_value_usd": positions_usd,
        # null when any part is unpriced: a partial sum is never shown as the wallet's value
        "total_value_usd": (cash_usd + positions_usd) if complete_value else None,
        "pnl": pnl, "stats": stats, "activity": activity, "errors": errors,
    }


def collect(repository_root: Path, output_dir: Path, *, gmgn_client: Any, rpc: SolanaRpcReader,
            run_index: Callable[[Path], Mapping[str, Any]] | None = None,
            sleep: Callable[[float], None] = time.sleep,
            rotate: int | None = None) -> tuple[int, dict[str, Any] | None]:
    """Guard, collect and write. Returns (exit_code, snapshot). Raises WalletViewRefused, writing nothing,
    when a campaign is (or becomes) active or the output path is unsafe. ``rotate`` picks the account the
    round robin starts from (random by default, so no account is permanently left out)."""
    repository_root = Path(repository_root)
    if rotate is None:
        rotate = secrets.randbelow(1 << 30)
    check_output_dir(repository_root, output_dir)
    campaign_guard(repository_root, run_index)
    output_dir.mkdir(parents=True, exist_ok=True)
    check_output_dir(repository_root, output_dir)
    last_check = [time.monotonic()]

    def recheck(force: bool = False) -> None:
        if force or time.monotonic() - last_check[0] >= GUARD_RECHECK_SECONDS:
            campaign_guard(repository_root, run_index)
            last_check[0] = time.monotonic()

    with _collector_lock(output_dir):
        gmgn = GMGNReader(gmgn_client, sleep=sleep, before_call=recheck)
        rpc.before_call = recheck
        info, error = gmgn.call(["portfolio", "info"])
        bound = _wallets_from_info(info) if error is None else []
        from m3m3.wallet_view.watchlist_v1 import WatchlistError, read_for_collection
        # The read time is taken under the watchlist lock (read_for_collection): an account sees a watched
        # wallet only from snapshots whose list was read after it added the address (reader_v1).
        try:
            watched, watchlist_read_at = read_for_collection(repository_root, rotate=rotate, exclude=frozenset(bound))
        except WatchlistError as exc:
            watched, watchlist_read_at, watch_error = [], now_precise(), f"watchlist:{exc.code}"
        else:
            watch_error = None
        # Wallets bound to the API key first, then the public addresses added from the app (one from each
        # account in turn, starting from a different account each run). What does not fit is recorded per
        # wallet in ``not_collected``; the reader tells each account only about its own (and the key's).
        candidates = list(dict.fromkeys([*bound, *watched]))
        wallets = candidates[:MAX_WALLETS]
        not_collected = [{"address": a, "source": "gmgn_key" if a in bound else "watchlist"}
                         for a in candidates[MAX_WALLETS:]]
        errors = [f"portfolio info:{error}"] if error else ([] if wallets else ["NO_SOLANA_WALLETS"])
        if watch_error:
            errors.append(watch_error)
        prices: dict[str, tuple[float | None, str | None]] = {}
        rows = [collect_wallet(address, gmgn, rpc, prices) for address in wallets]
        for row in rows:
            row["source"] = "gmgn_key" if row["address"] in bound else "watchlist"
        partial = bool(errors) or bool(not_collected) or any(row["errors"] for row in rows)
        recheck(force=True)  # never publish a snapshot taken while a campaign started
        snapshot = {
            "schema": SCHEMA, "collected_at_utc": _now(), "watchlist_read_at_utc": watchlist_read_at,
            "not_collected": not_collected,
            "status": "PARTIAL" if partial else "COMPLETE",
            "sources": {"gmgn": "gmgn-cli, API key only (no private key)", "rpc_host": rpc.host},
            "calls": {"gmgn": gmgn.calls, "rpc": rpc.calls},
            "errors": errors, "wallets": rows,
        }
        write_snapshot(output_dir, snapshot, repository_root)
        return (EXIT_PARTIAL if partial else EXIT_OK), snapshot


_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_BINARY = getattr(os, "O_BINARY", 0)


def check_output_dir(repository_root: Path, output_dir: Path) -> None:
    """The output directory must be inside the repository, outside ``data/``, with no link on the way."""
    reason = unsafe_path_reason(Path(repository_root), Path(output_dir))
    if reason is None:
        relative = Path(os.path.abspath(output_dir)).relative_to(Path(os.path.abspath(repository_root)))
        if not relative.parts:
            reason = "REPOSITORY_ROOT"
        elif os.path.normcase(relative.parts[0]) == os.path.normcase("data"):
            reason = "INSIDE_DATA"
    if reason is not None:
        raise WalletViewRefused(f"UNSAFE_OUTPUT_PATH:{reason}")


def refuse_link(path: Path) -> None:
    """No symlink, junction or reparse point, and no hard link to another file (``st_nlink`` > 1)."""
    if unsafe_path_reason(path.parent, path) is not None:
        raise WalletViewRefused(f"UNSAFE_OUTPUT_PATH:LINKED_FILE:{path.name}")
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return
    except OSError:
        raise WalletViewRefused(f"UNSAFE_OUTPUT_PATH:UNREADABLE_FILE:{path.name}") from None
    if not stat.S_ISREG(info.st_mode) or info.st_nlink > 1:
        raise WalletViewRefused(f"UNSAFE_OUTPUT_PATH:LINKED_FILE:{path.name}")


def write_new_file(path: Path, data: bytes) -> None:
    """Create ``path`` (it must not exist, so a planted link is never followed) and write ``data``.
    On any failure the new file is removed."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _NOFOLLOW | _BINARY, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
    except BaseException:
        try:
            path.unlink()
        except OSError:
            pass
        raise


def replace_file(path: Path, data: bytes) -> None:
    """Atomic replace through a fresh temporary file in the same directory."""
    refuse_link(path)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{time.monotonic_ns()}.tmp")
    write_new_file(temporary, data)
    try:
        replace_with_retry(temporary, path, max_total_seconds=2.0)  # Windows: a reader may hold it briefly
    except OSError:
        try:
            temporary.unlink()
        except OSError:
            pass
        raise


def write_snapshot(output_dir: Path, snapshot: Mapping[str, Any], repository_root: Path | None = None) -> None:
    # Every check before the first write, so a refusal never leaves a half-published snapshot.
    if repository_root is not None:
        check_output_dir(repository_root, output_dir)
    for name in ("latest.json", "history.jsonl"):
        refuse_link(output_dir / name)
    replace_file(output_dir / "latest.json",
                 json.dumps(snapshot, sort_keys=True, allow_nan=False).encode("utf-8"))
    history = output_dir / "history.jsonl"
    lines = [json.dumps({"at_utc": snapshot["collected_at_utc"], "address": row["address"],
                         "watchlist_read_at_utc": snapshot.get("watchlist_read_at_utc"),
                         "total_value_usd": row["total_value_usd"]}, sort_keys=True)
             for row in snapshot["wallets"]]
    refuse_link(history)
    fd = os.open(history, os.O_WRONLY | os.O_CREAT | os.O_APPEND | _NOFOLLOW | _BINARY, 0o600)
    with os.fdopen(fd, "ab") as handle:
        for line in lines:
            handle.write(line.encode("utf-8") + b"\n")
        handle.flush()
        os.fsync(handle.fileno())
    existing = history.read_bytes().splitlines()
    if len(existing) > MAX_HISTORY_LINES:
        replace_file(history, b"\n".join(existing[-MAX_HISTORY_LINES:]) + b"\n")


def default_output_dir(repository_root: Path) -> Path:
    return Path(repository_root) / "var" / "wallet-view"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repository-root", type=Path, required=True)
    args = parser.parse_args(argv)
    from m3m3.core.config import SOLANA_RPC_URL
    from m3m3.ingestion.gmgn.client import GMGNClient
    root = args.repository_root.resolve()
    output = default_output_dir(root)  # fixed: never redirected (see check_output_dir)
    try:
        code, snapshot = collect(root, output, gmgn_client=GMGNClient(),
                                 rpc=SolanaRpcReader(SOLANA_RPC_URL or DEFAULT_PUBLIC_RPC))
    except WalletViewRefused as exc:
        print(f"REFUSED {exc}", file=sys.stderr)
        return EXIT_REFUSED
    except Exception as exc:  # noqa: BLE001
        print(f"FAILED {type(exc).__name__}", file=sys.stderr)
        return EXIT_FAILED
    print(f"{snapshot['status']} wallets={len(snapshot['wallets'])} gmgn_calls={snapshot['calls']['gmgn']} "
          f"rpc_calls={snapshot['calls']['rpc']} errors={sum(len(w['errors']) for w in snapshot['wallets']) + len(snapshot['errors'])}")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
