"""Wallet view: read-only, allowlisted, never during campaigns, nothing invented."""
from __future__ import annotations

import json
import math
import os
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from m3m3.wallet_view import collector_v1 as wv
from m3m3.wallet_view.reader_v1 import read_wallet_view

WALLET = "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"
WALLET2 = "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM"
MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
MINT2 = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"


class FakeGMGN:
    def __init__(self, overrides=None):
        self.calls = []
        self.overrides = overrides or {}

    def run(self, args):
        self.calls.append(list(args))
        key = " ".join(args[:2])
        if key in self.overrides:
            return self.overrides[key](args)
        if key == "portfolio info":
            payload = {"data": {"wallets": [{"address": WALLET, "chain": "sol"},
                                            {"address": "0x" + "a" * 40, "chain": "bsc"}]}}
        elif key == "token info":
            mint = args[args.index("--address") + 1]
            price = {wv.SOL_MINT: "150", MINT: "0.002"}.get(mint)
            payload = {"data": {"symbol": "SOL" if mint == wv.SOL_MINT else "OLIVE",
                                "price": {"price": price} if price else {}}}
        elif key == "portfolio profits":
            payload = {"list": [{"wallet_address": WALLET, "realized_profit": "-700.5", "unrealized_profit": "-72.79",
                                 "total_profit": "-773.29", "total_cost": "900"}]}
        elif key == "portfolio stats":
            payload = {"realized_profit": "-10", "unrealized_profit": "2", "winrate": 0.4, "total_cost": "100",
                       "buy_count": 12, "sell_count": 9}
        elif key == "portfolio activity":
            payload = {"activities": [{"tx_hash": "abc", "event_type": "buy", "token": {"address": MINT, "symbol": "OLIVE"},
                                       "token_amount": "33000000", "cost_usd": "54.04", "price_usd": "0.0000016",
                                       "timestamp": 1765000000}], "next": ""}
        else:
            payload = {}
        return SimpleNamespace(payload=payload, stdout=json.dumps(payload), stderr="", returncode=0)


def token_amount(ui, decimals=6):
    """RPC tokenAmount: raw integer amount + decimals, and the matching uiAmountString."""
    from decimal import Decimal
    raw = int(Decimal(ui).scaleb(decimals))
    return {"amount": str(raw), "decimals": decimals, "uiAmountString": ui}


def rpc_opener(token_accounts=None, lamports=5_540_000):
    accounts = token_accounts if token_accounts is not None else [(MINT, "27000"), (MINT2, "1")]

    def opener(request, timeout):
        body = json.loads(request.data)
        method = body["method"]
        if method == "getBalance":
            result = {"value": lamports}
        else:
            program = body["params"][1]["programId"]
            items = accounts if program == wv.TOKEN_PROGRAMS[0] else []
            result = {"value": [{"account": {"data": {"parsed": {"info": {
                "mint": mint, "tokenAmount": token_amount(amount)}}}}} for mint, amount in items]}
        raw = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result}).encode()
        return SimpleNamespace(read=lambda n: raw)

    class Ctx:
        def __init__(self, request, timeout):
            self.response = opener(request, timeout)

        def __enter__(self):
            return self.response

        def __exit__(self, *exc):
            return False
    return Ctx


IDLE = lambda root: {"runs": [{"run_id": "a", "status": "CLOSED"}, {"run_id": "b", "status": "HISTORICAL"}]}  # noqa: E731


def run(tmp_path, gmgn=None, opener=None, index=IDLE):
    rpc = wv.SolanaRpcReader("https://rpc.example", opener=opener or rpc_opener())
    return wv.collect(tmp_path, tmp_path / "out", gmgn_client=gmgn or FakeGMGN(), rpc=rpc,
                      run_index=index, sleep=lambda s: None)


# ---- guard ---------------------------------------------------------------------------------------------

@pytest.mark.parametrize("status", ["LIVE", "UNKNOWN", None])
def test_refuses_while_a_run_is_live_or_unknown_and_writes_nothing(tmp_path, status):
    gmgn = FakeGMGN()
    with pytest.raises(wv.WalletViewRefused, match="CAMPAIGN_ACTIVE_OR_UNKNOWN"):
        run(tmp_path, gmgn, index=lambda root: {"runs": [{"run_id": "c", "status": status}]})
    assert gmgn.calls == [] and not (tmp_path / "out").exists()


def test_refuses_when_the_run_index_cannot_be_read(tmp_path):
    def broken(root):
        raise OSError("disk")
    with pytest.raises(wv.WalletViewRefused, match="RUN_INDEX_UNREADABLE"):
        run(tmp_path, index=broken)


def test_refuses_a_second_collector_while_the_first_holds_the_lock(tmp_path):
    from m3m3.core.interprocess_lock_v1 import InterProcessLock
    (tmp_path / "out").mkdir()
    holder = InterProcessLock(tmp_path / "out/collector.lock", timeout=0)
    holder.acquire()
    try:
        with pytest.raises(wv.WalletViewRefused, match="ANOTHER_COLLECTOR_RUNNING"):
            run(tmp_path)
    finally:
        holder.release()
    # A leftover lock file (crashed or long-running holder gone) never blocks and is never "stale-deleted".
    assert run(tmp_path)[0] in (wv.EXIT_OK, wv.EXIT_PARTIAL)
    assert (tmp_path / "out/collector.lock").exists()


def test_a_long_collection_keeps_its_lock(tmp_path):
    """Codex #6: no age-based takeover. However old the lock file, a held lock refuses a second collector."""
    import os
    from m3m3.core.interprocess_lock_v1 import InterProcessLock
    (tmp_path / "out").mkdir()
    holder = InterProcessLock(tmp_path / "out/collector.lock", timeout=0)
    holder.acquire()
    try:
        os.utime(tmp_path / "out/collector.lock", (1, 1))  # "older than any stale limit"
        with pytest.raises(wv.WalletViewRefused, match="ANOTHER_COLLECTOR_RUNNING"):
            run(tmp_path)
    finally:
        holder.release()


def _make_run_dir(root, relative, name, contract=None):
    path = root / relative / name
    path.mkdir(parents=True)
    if contract is not None:
        (path / "contract.json").write_text(contract)
    return path


def test_refuses_a_run_directory_missing_from_the_index(tmp_path):
    """Codex #1: a run the index skips (damaged contract.json) may be LIVE: refuse before any call."""
    _make_run_dir(tmp_path, "data/shadow/calibration_campaign/v1", "calibration-x", contract="{damaged")
    gmgn = FakeGMGN()
    with pytest.raises(wv.WalletViewRefused, match="RUN_NOT_IN_INDEX:calibration-x"):
        run(tmp_path, gmgn, index=lambda root: {"runs": []})
    assert gmgn.calls == [] and not (tmp_path / "out").exists()


def test_the_real_index_skipping_a_damaged_campaign_is_refused(tmp_path):
    """Same scenario through the dashboard read model itself (not an injected index)."""
    _make_run_dir(tmp_path, "data/shadow/calibration_campaign/v1", "calibration-x", contract="{damaged")
    from m3m3.dashboard.read_model_v1 import DashboardReadModelV1
    assert all(r["run_id"] != "calibration-x" for r in DashboardReadModelV1(tmp_path).runs()["runs"])
    with pytest.raises(wv.WalletViewRefused, match="RUN_NOT_IN_INDEX"):
        wv.campaign_guard(tmp_path)


def test_chain_folders_of_an_indexed_campaign_are_accounted(tmp_path):
    _make_run_dir(tmp_path, "data/shadow/calibration_campaign/v1", "calibration-x")
    for name in ("calibration-x-solana", "calibration-x-robinhood"):
        _make_run_dir(tmp_path, "data/shadow/v6_8_3b", name)
    wv.campaign_guard(tmp_path, lambda root: {"runs": [{"run_id": "calibration-x", "status": "CLOSED"}]})


def test_a_campaign_named_like_a_chain_folder_is_its_own_run(tmp_path):
    """Re-review #1: with "base" closed, a separate campaign "base-solana" the index skipped is refused."""
    _make_run_dir(tmp_path, "data/shadow/calibration_campaign/v1", "base")
    _make_run_dir(tmp_path, "data/shadow/calibration_campaign/v1", "base-solana", contract="{damaged")
    with pytest.raises(wv.WalletViewRefused, match="RUN_NOT_IN_INDEX:base-solana"):
        wv.campaign_guard(tmp_path, lambda root: {"runs": [{"run_id": "base", "status": "CLOSED"}]})


def test_a_chain_suffix_without_a_campaign_folder_is_not_accounted(tmp_path):
    _make_run_dir(tmp_path, "data/shadow/v6_8_3b", "base")
    _make_run_dir(tmp_path, "data/shadow/v6_8_3b", "base-solana")
    with pytest.raises(wv.WalletViewRefused, match="RUN_NOT_IN_INDEX:base-solana"):
        wv.campaign_guard(tmp_path, lambda root: {"runs": [{"run_id": "base", "status": "CLOSED"}]})


def test_an_unreadable_run_root_refuses(tmp_path, monkeypatch):
    base = tmp_path / "data/shadow/v6_8_3b"
    base.mkdir(parents=True)
    real = Path.iterdir

    def iterdir(self):
        if self == base:
            raise PermissionError("denied")
        return real(self)
    monkeypatch.setattr(Path, "iterdir", iterdir)
    with pytest.raises(wv.WalletViewRefused, match="RUN_ROOT_UNREADABLE"):
        wv.campaign_guard(tmp_path, IDLE)


def test_a_campaign_starting_mid_collection_stops_it_and_writes_nothing(tmp_path, monkeypatch):
    """Codex #2: the guard is repeated before provider calls and before writing."""
    monkeypatch.setattr(wv, "GUARD_RECHECK_SECONDS", 0.0)
    state = {"calls": 0}
    gmgn = FakeGMGN()

    def index(root):
        state["calls"] += 1
        live = len(gmgn.calls) >= 3
        return {"runs": [{"run_id": "c", "status": "LIVE" if live else "CLOSED"}]}
    with pytest.raises(wv.WalletViewRefused, match="CAMPAIGN_ACTIVE_OR_UNKNOWN"):
        run(tmp_path, gmgn, index=index)
    assert len(gmgn.calls) == 3  # no call after the campaign became visible
    assert not (tmp_path / "out/latest.json").exists() and not (tmp_path / "out/history.jsonl").exists()


def test_the_final_check_before_writing_refuses(tmp_path, monkeypatch):
    monkeypatch.setattr(wv, "GUARD_RECHECK_SECONDS", 3600.0)  # only the forced checks run
    calls = {"n": 0}

    def index(root):
        calls["n"] += 1
        return {"runs": [{"run_id": "c", "status": "CLOSED" if calls["n"] == 1 else "LIVE"}]}
    with pytest.raises(wv.WalletViewRefused):
        run(tmp_path, index=index)
    assert not (tmp_path / "out/latest.json").exists()


# ---- output path --------------------------------------------------------------------------------------

def _symlink(link, target):
    try:
        link.symlink_to(target, target_is_directory=target.is_dir())
    except (OSError, NotImplementedError):
        pytest.skip("symlinks unavailable")


def test_a_linked_output_directory_is_refused(tmp_path):
    """Codex #5: writes never follow a link to another directory."""
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (tmp_path / "var").mkdir()
    _symlink(tmp_path / "var/wallet-view", elsewhere)
    with pytest.raises(wv.WalletViewRefused, match="UNSAFE_OUTPUT_PATH"):
        wv.collect(tmp_path, wv.default_output_dir(tmp_path), gmgn_client=FakeGMGN(),
                   rpc=wv.SolanaRpcReader("https://rpc.example", opener=rpc_opener()), run_index=IDLE,
                   sleep=lambda s: None)
    assert list(elsewhere.iterdir()) == []


def test_a_linked_history_file_is_refused(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    target = tmp_path / "victim.txt"
    target.write_text("keep\n")
    _symlink(out / "history.jsonl", target)
    with pytest.raises(wv.WalletViewRefused, match="LINKED_FILE"):
        run(tmp_path)
    assert target.read_text() == "keep\n"


@pytest.mark.parametrize("relative", ["data/wallet", ".", "../outside"])
def test_the_output_directory_stays_in_the_repository_outside_data(tmp_path, relative):
    root = tmp_path / "repo"
    root.mkdir()
    with pytest.raises(wv.WalletViewRefused, match="UNSAFE_OUTPUT_PATH"):
        wv.check_output_dir(root, root / relative)


def test_the_cli_has_no_output_directory_option():
    with pytest.raises(SystemExit):
        wv.main(["--repository-root", ".", "--output-dir", "/tmp/x"])


# ---- read-only boundaries -----------------------------------------------------------------------------

def test_only_allowlisted_gmgn_commands_and_never_holdings(tmp_path):
    gmgn = FakeGMGN()
    run(tmp_path, gmgn)
    used = {tuple(call[:2]) for call in gmgn.calls}
    assert used <= wv.GMGN_ALLOWLIST
    assert ("portfolio", "holdings") not in used
    assert all(call[-1] == "--raw" for call in gmgn.calls)
    with pytest.raises(ValueError):
        wv.GMGNReader(gmgn).call(["portfolio", "holdings", "--chain", "sol", "--wallet", WALLET])
    for forbidden in (["swap"], ["order", "strategy", "create"], ["cooking", "create"]):
        with pytest.raises(ValueError):
            wv.GMGNReader(gmgn).call(forbidden)


def test_only_two_rpc_methods():
    reader = wv.SolanaRpcReader("https://rpc.example", opener=rpc_opener())
    with pytest.raises(ValueError):
        reader.call("sendTransaction", [])


def test_gmgn_client_never_passes_the_private_key(monkeypatch):
    from m3m3.ingestion.gmgn import client as gmgn_client
    seen = {}

    class Popen:
        def __init__(self, command, env, **kwargs):
            seen.update(env)
            self.pid, self.returncode, self.stdout, self.stderr = 1, 0, SimpleNamespace(close=lambda: None), SimpleNamespace(close=lambda: None)

        def communicate(self, timeout=None):
            return "{}", ""
    monkeypatch.setenv("GMGN_PRIVATE_KEY", "secret-never-passed")
    monkeypatch.setattr(gmgn_client.subprocess, "Popen", Popen)
    monkeypatch.setattr(gmgn_client.os, "name", "posix")
    gmgn_client.GMGNClient("gmgn-cli").run(["portfolio", "info", "--raw"])
    assert "GMGN_PRIVATE_KEY" not in seen


# ---- content ----------------------------------------------------------------------------------------------

def test_snapshot_values_and_unpriced_tokens_stay_null(tmp_path):
    code, snapshot = run(tmp_path)
    [wallet] = snapshot["wallets"]  # the bsc wallet is ignored
    assert wallet["address"] == WALLET
    assert wallet["sol_balance"] == pytest.approx(0.00554)
    assert wallet["cash_usd"] == pytest.approx(0.00554 * 150)
    olive = next(p for p in wallet["positions"] if p["mint"] == MINT)
    assert olive["value_usd"] == pytest.approx(54.0) and olive["symbol"] == "OLIVE"
    unpriced = next(p for p in wallet["positions"] if p["mint"] == MINT2)
    assert unpriced["price_usd"] is None and unpriced["value_usd"] is None
    # one unpriced position: the total and the positions subtotal are unknown, not a partial sum
    assert wallet["total_value_usd"] is None and wallet["positions_value_usd"] is None
    # ... and the snapshot says so (Codex #10): not COMPLETE
    assert code == wv.EXIT_PARTIAL and snapshot["status"] == "PARTIAL"
    assert "PRICE_MISSING:1" in wallet["errors"]
    assert wallet["pnl"]["all"]["total_usd"] == pytest.approx(-773.29)
    assert wallet["stats"]["7d"]["winrate"] == pytest.approx(0.4)
    assert wallet["activity"][0]["at_utc"] == "2025-12-06T05:46:40Z"


def test_total_when_everything_is_priced(tmp_path):
    code, snapshot = run(tmp_path, opener=rpc_opener([(MINT, "27000")]))
    wallet = snapshot["wallets"][0]
    assert code == wv.EXIT_OK and snapshot["status"] == "COMPLETE"
    assert wallet["total_value_usd"] == pytest.approx(0.00554 * 150 + 54.0)
    assert wallet["positions_value_usd"] == pytest.approx(54.0)


def test_no_tokens_at_all_is_a_known_zero(tmp_path):
    code, snapshot = run(tmp_path, opener=rpc_opener([]))
    wallet = snapshot["wallets"][0]
    assert code == wv.EXIT_OK and wallet["positions_value_usd"] == 0
    assert wallet["total_value_usd"] == pytest.approx(0.00554 * 150)


def _failing_program(program, result=None, http=None):
    base = rpc_opener([])

    def opener(request, timeout):
        body = json.loads(request.data)
        if body["method"] == "getTokenAccountsByOwner" and body["params"][1]["programId"] == program:
            if http:
                from urllib.error import HTTPError
                raise HTTPError("https://rpc.example", http, "x", {}, None)
            raw = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result}).encode()

            class R:
                def __enter__(self):
                    return SimpleNamespace(read=lambda n: raw)

                def __exit__(self, *exc):
                    return False
            return R()
        return base(request, timeout)
    return opener


@pytest.mark.parametrize("opener", [
    _failing_program(wv.TOKEN_PROGRAMS[1], http=500),                      # Token-2022 lookup failed
    _failing_program(wv.TOKEN_PROGRAMS[1], result={}),                     # success without "value"
    _failing_program(wv.TOKEN_PROGRAMS[0], result={"value": [{"account": {}}]}),  # unparseable account
], ids=["lookup-failed", "no-value", "unparseable"])
def test_unknown_token_accounts_never_become_a_total(tmp_path, opener):
    """Codex #4: 1 SOL-ish cash and an unknown token balance is no wallet total, nor a history point."""
    code, snapshot = run(tmp_path, opener=opener)
    wallet = snapshot["wallets"][0]
    assert code == wv.EXIT_PARTIAL and snapshot["status"] == "PARTIAL"
    assert wallet["cash_usd"] is not None
    assert wallet["total_value_usd"] is None and wallet["positions_value_usd"] is None
    assert any(e.startswith("getTokenAccountsByOwner:") for e in wallet["errors"])
    point = json.loads((tmp_path / "out/history.jsonl").read_text().splitlines()[-1])
    assert point["total_value_usd"] is None


def test_tokens_beyond_the_pricing_cap_are_reported(tmp_path, monkeypatch):
    monkeypatch.setattr(wv, "MAX_PRICED_TOKENS", 1)
    code, snapshot = run(tmp_path, opener=rpc_opener([(MINT, "27000"), (MINT2, "1")]))
    wallet = snapshot["wallets"][0]
    assert code == wv.EXIT_PARTIAL and "PRICE_NOT_REQUESTED:1" in wallet["errors"]
    assert wallet["total_value_usd"] is None


def test_rate_limit_stops_every_further_gmgn_call(tmp_path):
    def limited(args):
        return SimpleNamespace(payload={}, stdout="", stderr="HTTP 429 Too Many Requests", returncode=1)
    gmgn = FakeGMGN({"portfolio profits": limited})
    code, snapshot = run(tmp_path, gmgn)
    assert code == wv.EXIT_PARTIAL and snapshot["status"] == "PARTIAL"
    first_limited = next(i for i, c in enumerate(gmgn.calls) if c[:2] == ["portfolio", "profits"])
    assert len(gmgn.calls) == first_limited + 1
    assert any("GMGN_RATE_LIMITED" in e for e in snapshot["wallets"][0]["errors"])


@pytest.mark.parametrize("response", [
    SimpleNamespace(payload={"code": 429, "message": "Too Many Requests"}, stdout="", stderr="", returncode=0),
    SimpleNamespace(payload={"code": "429"}, stdout="", stderr="", returncode=0),
    SimpleNamespace(payload={"code": 1, "msg": "rate_limit exceeded"}, stdout="", stderr="", returncode=0),
    SimpleNamespace(payload=None, stdout="", stderr="RATE_LIMIT", returncode=2),
], ids=["payload-429", "payload-429-str", "payload-message", "stderr-RATE_LIMIT"])
def test_every_rate_limit_shape_stops_the_loop(response):
    """Codex #9: a rate limit in the payload or with an underscore stops all further calls too."""
    gmgn = FakeGMGN({"portfolio profits": lambda args: response})
    reader = wv.GMGNReader(gmgn, sleep=lambda s: None)
    assert reader.call(["portfolio", "profits"]) == (None, "GMGN_RATE_LIMITED")
    assert reader.call(["portfolio", "info"]) == (None, "GMGN_RATE_LIMITED")
    assert len(gmgn.calls) == 1


def test_call_budget_is_bounded(tmp_path):
    gmgn = FakeGMGN()
    reader = wv.GMGNReader(gmgn, max_calls=2, sleep=lambda s: None)
    assert reader.call(["portfolio", "info"])[1] is None
    assert reader.call(["portfolio", "info"])[1] is None
    assert reader.call(["portfolio", "info"]) == (None, "GMGN_CALL_BUDGET_EXHAUSTED")
    assert len(gmgn.calls) == 2


def test_no_wallets_is_partial_not_empty_success(tmp_path):
    gmgn = FakeGMGN({"portfolio info": lambda args: SimpleNamespace(payload={"data": {"wallets": []}}, stdout="{}", stderr="", returncode=0)})
    code, snapshot = run(tmp_path, gmgn)
    assert code == wv.EXIT_PARTIAL and snapshot["errors"] == ["NO_SOLANA_WALLETS"]


# ---- reader (what the mobile API serves) ------------------------------------------------------------------

def test_reader_unavailable_before_any_collection(tmp_path):
    assert read_wallet_view(tmp_path, "alice")["reason"] == "NOT_COLLECTED"


def test_collector_includes_the_addresses_added_from_the_app(tmp_path):
    from m3m3.wallet_view.watchlist_v1 import change_watchlist
    gmgn = FakeGMGN({"portfolio info": lambda args: SimpleNamespace(payload={"wallets": []}, stdout="{}", stderr="", returncode=0)})
    change_watchlist(tmp_path, "alice", "add", WALLET2)
    rpc = wv.SolanaRpcReader("https://rpc.example", opener=rpc_opener([(MINT, "27000")]))
    code, snapshot = wv.collect(tmp_path, wv.default_output_dir(tmp_path), gmgn_client=gmgn, rpc=rpc,
                                run_index=IDLE, sleep=lambda s: None)
    assert code == wv.EXIT_OK and [w["address"] for w in snapshot["wallets"]] == [WALLET2]
    assert snapshot["wallets"][0]["source"] == "watchlist"
    assert read_wallet_view(tmp_path, "alice")["watchlist"] == [WALLET2]


def test_each_account_has_its_own_watchlist(tmp_path):
    """Codex #3: Bob can neither see, remove nor crowd out what Alice added."""
    from m3m3.wallet_view.watchlist_v1 import MAX_WATCHED, change_watchlist, read_watchlist, watched_addresses
    change_watchlist(tmp_path, "alice", "add", WALLET2)
    assert read_watchlist(tmp_path, "bob") == []
    assert change_watchlist(tmp_path, "bob", "remove", WALLET2) == []
    assert read_watchlist(tmp_path, "alice") == [WALLET2]
    others = ["11111111111111111111111111111111", MINT, MINT2, wv.SOL_MINT, WALLET]
    for address in others[:MAX_WATCHED]:
        change_watchlist(tmp_path, "bob", "add", address)
    assert read_watchlist(tmp_path, "alice") == [WALLET2]
    assert WALLET2 in watched_addresses(tmp_path)
    # the wallet view shows each account the key's wallets plus only its own additions
    gmgn = FakeGMGN()
    rpc = wv.SolanaRpcReader("https://rpc.example", opener=rpc_opener([(MINT, "27000")]))
    wv.collect(tmp_path, wv.default_output_dir(tmp_path), gmgn_client=gmgn, rpc=rpc, run_index=IDLE,
               sleep=lambda s: None)
    alice = read_wallet_view(tmp_path, "alice")
    assert {w["address"] for w in alice["wallets"]} <= {WALLET, WALLET2} and WALLET in {w["address"] for w in alice["wallets"]}
    carol = read_wallet_view(tmp_path, "carol")
    assert [w["source"] for w in carol["wallets"]] == ["gmgn_key"]
    assert set(carol["history"]) == {WALLET}


def test_watchlist_file_never_holds_more_than_public_addresses(tmp_path):
    from m3m3.wallet_view.watchlist_v1 import WatchlistError, change_watchlist, read_watchlist
    with pytest.raises(WatchlistError):
        change_watchlist(tmp_path, "alice", "add", "5" * 88)
    path = wv.default_output_dir(tmp_path) / "watchlist.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"version": 2, "users": {"alice": [WALLET, "secret"]}}))
    with pytest.raises(WatchlistError, match="WATCHLIST_UNREADABLE"):
        read_watchlist(tmp_path, "alice")


@pytest.mark.parametrize("content", [
    b"{damaged", json.dumps({"addresses": None}).encode(), json.dumps({"addresses": [WALLET]}).encode(),
    json.dumps({"version": 2, "users": {"alice": None}}).encode(), b"x" * (70 * 1024),
], ids=["damaged", "null-list", "old-format", "null-user", "oversized"])
def test_an_unreadable_watchlist_is_never_overwritten(tmp_path, content):
    """Codex #7: read failure is not absence; a change is refused and the file kept byte for byte."""
    from m3m3.wallet_view.watchlist_v1 import WatchlistError, change_watchlist, read_watchlist
    path = wv.default_output_dir(tmp_path) / "watchlist.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    with pytest.raises(WatchlistError, match="WATCHLIST_UNREADABLE"):
        change_watchlist(tmp_path, "alice", "add", WALLET2)
    assert path.read_bytes() == content
    with pytest.raises(WatchlistError):
        read_watchlist(tmp_path, "alice")
    view = read_wallet_view(tmp_path, "alice")
    assert view["watchlist"] == [] and view["watchlist_error"] == "WATCHLIST_UNREADABLE"


def _add_in_child(root, username, address, barrier_path):
    import time as _t
    from m3m3.wallet_view.watchlist_v1 import change_watchlist
    while not Path(barrier_path).exists():
        _t.sleep(0.001)
    change_watchlist(Path(root), username, "add", address)


def test_concurrent_processes_never_lose_an_accepted_address(tmp_path):
    """Codex #7: two API processes adding at the same time both keep their address."""
    import multiprocessing
    from m3m3.wallet_view.watchlist_v1 import read_watchlist
    context = multiprocessing.get_context("spawn")
    barrier = tmp_path / "go"
    addresses = [WALLET, WALLET2, MINT, MINT2]
    workers = [context.Process(target=_add_in_child, args=(str(tmp_path), "alice", a, str(barrier)))
               for a in addresses]
    for worker in workers:
        worker.start()
    barrier.write_text("1")
    for worker in workers:
        worker.join(60)
        assert worker.exitcode == 0
    assert sorted(read_watchlist(tmp_path, "alice")) == sorted(addresses)


def test_reader_serves_snapshot_age_and_history(tmp_path):
    out = wv.default_output_dir(tmp_path)
    rpc = wv.SolanaRpcReader("https://rpc.example", opener=rpc_opener([(MINT, "27000")]))
    for _ in range(2):
        wv.collect(tmp_path, out, gmgn_client=FakeGMGN(), rpc=rpc, run_index=IDLE, sleep=lambda s: None)
    view = read_wallet_view(tmp_path, "alice", now=datetime.now(timezone.utc))
    assert view["status"] == "AVAILABLE" and view["read_only"] is True
    assert view["age_seconds"] is not None and view["age_seconds"] < 60
    assert len(view["history"][WALLET]) == 2
    assert not list(out.glob("*.tmp"))


def test_reader_rejects_an_invalid_or_linked_snapshot(tmp_path):
    out = wv.default_output_dir(tmp_path)
    out.mkdir(parents=True)
    (out / "latest.json").write_text(json.dumps({"schema": "other", "wallets": []}))
    assert read_wallet_view(tmp_path, "alice")["reason"] == "INVALID_SNAPSHOT"
    (out / "latest.json").unlink()
    target = tmp_path / "elsewhere.json"
    target.write_text("{}")
    _symlink(out / "latest.json", target)
    assert read_wallet_view(tmp_path, "alice")["reason"] == "UNSAFE_PATH"


def test_reader_refuses_a_linked_directory(tmp_path):
    """Codex #5: a linked var/wallet-view is not served, even with a valid snapshot behind it."""
    elsewhere = tmp_path / "elsewhere"
    run(tmp_path)  # writes a valid snapshot into tmp_path/out
    (tmp_path / "out").rename(elsewhere)
    (tmp_path / "var").mkdir()
    _symlink(tmp_path / "var/wallet-view", elsewhere)
    assert read_wallet_view(tmp_path, "alice")["reason"] == "UNSAFE_PATH"


def test_history_is_trimmed(tmp_path, monkeypatch):
    monkeypatch.setattr(wv, "MAX_HISTORY_LINES", 3)
    for _ in range(5):
        run(tmp_path, opener=rpc_opener([(MINT, "27000")]))
    assert len((tmp_path / "out/history.jsonl").read_text().splitlines()) == 3


# ---- re-review (Codex, 2026-12-24) ------------------------------------------------------------------------

def test_a_contradictory_token_account_makes_holdings_unknown(tmp_path):
    """Re-review #4: raw amount 1 (decimals 0) reported as uiAmountString "0" is unknown, never dropped."""
    def opener_for(info):
        base = rpc_opener([])

        def opener(request, timeout):
            body = json.loads(request.data)
            if body["method"] == "getTokenAccountsByOwner" and body["params"][1]["programId"] == wv.TOKEN_PROGRAMS[0]:
                result = {"value": [{"account": {"data": {"parsed": {"info": {"mint": MINT, "tokenAmount": info}}}}}]}
                raw = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result}).encode()

                class R:
                    def __enter__(self):
                        return SimpleNamespace(read=lambda n: raw)

                    def __exit__(self, *exc):
                        return False
                return R()
            return base(request, timeout)
        return opener
    for info in ({"amount": "1", "decimals": 0, "uiAmountString": "0"}, {"uiAmountString": "5"},
                 {"amount": "-1", "decimals": 0}, {"amount": "1", "decimals": "6"}):
        code, snapshot = run(tmp_path, opener=opener_for(info))
        wallet = snapshot["wallets"][0]
        assert code == wv.EXIT_PARTIAL and wallet["total_value_usd"] is None, info
        assert "getTokenAccountsByOwner:UNPARSEABLE_ACCOUNTS:1" in wallet["errors"]
    assert wv._ui_amount({"amount": "1", "decimals": 0, "uiAmountString": "0"}) is None
    assert wv._ui_amount({"amount": "0", "decimals": 6, "uiAmountString": "0"}) == 0
    assert wv._ui_amount({"amount": "27000000000", "decimals": 6}) == 27000


def test_non_json_gmgn_output_stops_further_calls():
    """Re-review #9: a bare "429" or "RATE_LIMIT" on stdout is not JSON; the run makes no more GMGN calls."""
    gmgn = FakeGMGN({"portfolio info": lambda args: (_ for _ in ()).throw(ValueError("Expecting value"))})
    reader = wv.GMGNReader(gmgn, sleep=lambda s: None)
    assert reader.call(["portfolio", "info"]) == (None, "GMGN_NON_OBJECT_RESPONSE")
    assert reader.call(["portfolio", "stats"]) == (None, "GMGN_NON_OBJECT_RESPONSE")
    assert len(gmgn.calls) == 1


@pytest.mark.parametrize("stdout", ['{"data": {"price": {"price": "0.04291"}}}', '{"data": {"balance": 14293}}'])
def test_numbers_in_a_successful_response_are_not_a_rate_limit(stdout):
    """Re-review new #3: "429" inside successful data never stops the run."""
    payload = json.loads(stdout)
    gmgn = FakeGMGN({"token info": lambda args: SimpleNamespace(payload=payload, stdout=stdout, stderr="", returncode=0)})
    reader = wv.GMGNReader(gmgn, sleep=lambda s: None)
    data, error = reader.call(["token", "info", "--address", MINT])
    assert error is None and reader.stopped is None
    # ...while a failed exit with a bare 429 still stops
    failing = FakeGMGN({"token info": lambda args: SimpleNamespace(payload={}, stdout="HTTP 429", stderr="", returncode=1)})
    reader = wv.GMGNReader(failing, sleep=lambda s: None)
    assert reader.call(["token", "info", "--address", MINT]) == (None, "GMGN_RATE_LIMITED")


def test_the_lock_file_is_never_a_link(tmp_path):
    """Re-review new #1: a planted collector.lock link is refused before it is opened."""
    out = tmp_path / "out"
    out.mkdir()
    target = tmp_path / "victim.lock"
    _symlink(out / "collector.lock", target)  # dangling: opening it would create the target
    with pytest.raises(wv.WalletViewRefused, match="LINKED_FILE:collector.lock"):
        run(tmp_path)
    assert not target.exists()


def test_a_hard_linked_history_is_refused_and_nothing_is_published(tmp_path):
    """Re-review new #2 and #7: a hard link shares the inode; all checks run before the first write."""
    out = tmp_path / "out"
    out.mkdir()
    victim = tmp_path / "data.txt"
    victim.write_text("keep\n")
    try:
        os.link(victim, out / "history.jsonl")
    except OSError:
        pytest.skip("hard links unavailable")
    with pytest.raises(wv.WalletViewRefused, match="LINKED_FILE:history.jsonl"):
        run(tmp_path)
    assert victim.read_text() == "keep\n" and not (out / "latest.json").exists()


def test_a_linked_history_leaves_the_previous_snapshot(tmp_path):
    run(tmp_path)
    out = tmp_path / "out"
    before = (out / "latest.json").read_bytes()
    (out / "history.jsonl").unlink()
    _symlink(out / "history.jsonl", tmp_path / "victim.txt")
    with pytest.raises(wv.WalletViewRefused):
        run(tmp_path)
    assert (out / "latest.json").read_bytes() == before


@pytest.mark.skipif(os.name == "nt", reason="a directory with an open lock cannot be renamed on Windows")
def test_the_output_directory_is_checked_again_before_writing(tmp_path, monkeypatch):
    """Re-review new #2: a directory swapped for a link during collection is refused at write time."""
    out = tmp_path / "out"
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    real = wv.collect_wallet

    def swap(*args, **kwargs):
        row = real(*args, **kwargs)
        if not (tmp_path / "moved").exists():
            out.rename(tmp_path / "moved")
            _symlink(out, elsewhere)
        return row
    monkeypatch.setattr(wv, "collect_wallet", swap)
    with pytest.raises(wv.WalletViewRefused, match="UNSAFE_OUTPUT_PATH"):
        run(tmp_path)
    assert list(elsewhere.iterdir()) == []


def test_dot_dot_through_a_link_is_refused(tmp_path):
    """Re-review new #9: "repo/link/../out" is refused before normalisation."""
    from m3m3.core.safe_paths_v1 import unsafe_path_reason
    assert unsafe_path_reason(tmp_path, tmp_path / "link" / ".." / "out") == "OUTSIDE_BASE"
    with pytest.raises(wv.WalletViewRefused, match="UNSAFE_OUTPUT_PATH"):
        wv.check_output_dir(tmp_path, tmp_path / "x" / ".." / "out")


@pytest.mark.skipif(os.name != "nt", reason="case-insensitive paths")
def test_data_in_any_case_is_refused_on_windows(tmp_path):
    with pytest.raises(wv.WalletViewRefused, match="INSIDE_DATA"):
        wv.check_output_dir(tmp_path, tmp_path / "DATA" / "x")


def test_a_failed_temporary_write_leaves_no_file(tmp_path, monkeypatch):
    """Re-review new #10."""
    real_fsync = os.fsync

    def failing(fd):
        raise OSError("disk full")
    monkeypatch.setattr(os, "fsync", failing)
    with pytest.raises(OSError):
        wv.replace_file(tmp_path / "latest.json", b"{}")
    monkeypatch.setattr(os, "fsync", real_fsync)
    assert list(tmp_path.iterdir()) == []


def test_collection_takes_accounts_in_turn_and_reports_what_does_not_fit(tmp_path):
    """Re-review new #4 and third review: Alice's five addresses never push Zoe's first one out, the starting
    account rotates between runs, and each account is told only about its own wallets that did not fit."""
    from m3m3.wallet_view.watchlist_v1 import change_watchlist, watched_addresses
    alice = ["11111111111111111111111111111111", MINT, MINT2, wv.SOL_MINT, WALLET2]
    change_watchlist(tmp_path, "zoe", "add", WALLET)
    for address in alice:
        change_watchlist(tmp_path, "alice", "add", address)
    assert watched_addresses(tmp_path, rotate=0)[:2] == [alice[0], WALLET]
    assert watched_addresses(tmp_path, rotate=1)[:2] == [WALLET, alice[0]]
    assert len(watched_addresses(tmp_path)) == 6
    gmgn = FakeGMGN({"portfolio info": lambda args: SimpleNamespace(payload={"wallets": []}, stdout="{}", stderr="", returncode=0)})
    code, snapshot = wv.collect(tmp_path, wv.default_output_dir(tmp_path), gmgn_client=gmgn,
                                rpc=wv.SolanaRpcReader("https://rpc.example", opener=rpc_opener([])),
                                run_index=IDLE, sleep=lambda s: None, rotate=0)
    assert WALLET in [w["address"] for w in snapshot["wallets"]] and code == wv.EXIT_PARTIAL
    assert [item["address"] for item in snapshot["not_collected"]] == [WALLET2]
    assert not any(e.startswith("WALLETS_NOT_COLLECTED") for e in snapshot["errors"])
    assert "WALLETS_NOT_COLLECTED:1" in read_wallet_view(tmp_path, "alice")["errors"]
    zoe = read_wallet_view(tmp_path, "zoe")
    assert zoe["errors"] == [] and zoe["snapshot_status"] == "COMPLETE"
    assert "not_collected" not in zoe and "not_collected" not in read_wallet_view(tmp_path, "alice")


def test_key_wallets_beyond_the_cap_are_reported_to_everyone(tmp_path):
    """Third review BAJA: a sixth key wallet is never dropped silently."""
    keys = ["11111111111111111111111111111111", MINT, MINT2, wv.SOL_MINT, WALLET2, WALLET]
    gmgn = FakeGMGN({"portfolio info": lambda args: SimpleNamespace(payload={"wallets": keys}, stdout="{}", stderr="", returncode=0)})
    code, snapshot = wv.collect(tmp_path, wv.default_output_dir(tmp_path), gmgn_client=gmgn,
                                rpc=wv.SolanaRpcReader("https://rpc.example", opener=rpc_opener([])),
                                run_index=IDLE, sleep=lambda s: None)
    assert code == wv.EXIT_PARTIAL and snapshot["not_collected"] == [{"address": WALLET, "source": "gmgn_key"}]
    assert "WALLETS_NOT_COLLECTED:1" in read_wallet_view(tmp_path, "anyone")["errors"]


def _snapshot_file(out, read_at, rows):
    (out / "latest.json").write_text(json.dumps({"schema": wv.SCHEMA, "collected_at_utc": "2026-01-01T00:00:00Z",
                                                 "watchlist_read_at_utc": read_at, "status": "COMPLETE",
                                                 "errors": [], "not_collected": [], "wallets": rows}))


def test_an_account_sees_only_what_was_collected_after_it_added_the_address(tmp_path):
    """Re-review new #5 and third review: visibility depends on when the collection read the list, to the
    microsecond, never on when the collection finished."""
    from m3m3.wallet_view.watchlist_v1 import change_watchlist, read_watch_entries
    out = wv.default_output_dir(tmp_path)
    out.mkdir(parents=True)
    row = {"address": WALLET2, "chain": "sol", "source": "watchlist", "total_value_usd": 1.0,
           "positions": [], "activity": [], "errors": []}
    early = wv.now_precise()
    change_watchlist(tmp_path, "bob", "add", WALLET2)
    added = read_watch_entries(tmp_path, "bob")[0]["added_at_utc"]
    assert wv.parse_precise(added) is not None
    # collected for Alice: the list was read before Bob added it, even if the collection finished later
    _snapshot_file(out, early, [row])
    (out / "history.jsonl").write_text(
        json.dumps({"at_utc": "2999-01-01T00:00:00Z", "watchlist_read_at_utc": early, "address": WALLET2,
                    "total_value_usd": 1.0}) + "\n"
        + json.dumps({"at_utc": "2999-01-01T00:00:00Z", "address": WALLET2, "total_value_usd": 1.0}) + "\n")
    view = read_wallet_view(tmp_path, "bob")
    assert view["wallets"] == [] and view["history"] == {} and view["watchlist"] == [WALLET2]
    _snapshot_file(out, added, [row])  # same microsecond as the addition: still not after it
    assert read_wallet_view(tmp_path, "bob")["wallets"] == []
    later = wv.now_precise()
    while later <= added:
        later = wv.now_precise()
    with open(out / "history.jsonl", "a") as handle:
        handle.write(json.dumps({"at_utc": "2999-01-02T00:00:00Z", "watchlist_read_at_utc": later,
                                 "address": WALLET2, "total_value_usd": 2.0}) + "\n")
    _snapshot_file(out, later, [row])
    view = read_wallet_view(tmp_path, "bob")
    assert [w["address"] for w in view["wallets"]] == [WALLET2]
    assert view["history"] == {WALLET2: [["2999-01-02T00:00:00Z", 2.0]]}


@pytest.mark.parametrize("stamp", ["2026-9-9T1:2:3.000000Z", "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.1Z"])
def test_only_canonical_microsecond_stamps_are_accepted(stamp):
    assert wv.parse_precise(stamp) is None
    assert wv.parse_precise("2026-01-01T00:00:00.000001Z") is not None


def test_a_hidden_wallet_does_not_change_the_status_an_account_sees(tmp_path):
    """Re-review new #11."""
    out = wv.default_output_dir(tmp_path)
    out.mkdir(parents=True)
    ok = {"address": WALLET, "chain": "sol", "source": "gmgn_key", "total_value_usd": 1.0, "positions": [],
          "activity": [], "errors": []}
    hidden = {**ok, "address": WALLET2, "source": "watchlist", "errors": ["getBalance:HTTP_500"]}
    (out / "latest.json").write_text(json.dumps({"schema": wv.SCHEMA, "collected_at_utc": "2026-01-01T00:00:00Z",
                                                 "status": "PARTIAL", "errors": [], "wallets": [ok, hidden]}))
    assert read_wallet_view(tmp_path, "alice")["snapshot_status"] == "COMPLETE"


@pytest.mark.parametrize("users", [
    {"alice": [{"address": a, "added_at_utc": "2026-01-01T00:00:00Z"} for a in
               ["11111111111111111111111111111111", MINT, MINT2, wv.SOL_MINT, WALLET, WALLET2]]},
    {"alice": [{"address": WALLET, "added_at_utc": "2026-01-01T00:00:00Z"}] * 2},
    {"alice": [{"address": WALLET}]},
    {"alice": []},
], ids=["six-entries", "duplicate-entry", "no-stamp", "empty-list"])
def test_an_out_of_contract_v2_file_is_unreadable_not_trimmed(tmp_path, users):
    """Re-review #7: a v2 file the API could not have written is never sliced or rewritten."""
    from m3m3.wallet_view.watchlist_v1 import WatchlistError, change_watchlist
    path = wv.default_output_dir(tmp_path) / "watchlist.json"
    path.parent.mkdir(parents=True)
    content = json.dumps({"version": 2, "users": users}).encode()
    path.write_bytes(content)
    with pytest.raises(WatchlistError, match="WATCHLIST_UNREADABLE"):
        change_watchlist(tmp_path, "bob", "add", WALLET2)
    assert path.read_bytes() == content


@pytest.mark.parametrize("content", [
    b'{"version": 2, "users": {"alice": [], "alice": []}}',
    b'{"version": 2, "users": ' + b"[" * 20000 + b"]" * 20000 + b"}",
], ids=["duplicate-account-key", "deep-nesting"])
def test_duplicate_keys_and_deep_nesting_are_unreadable(tmp_path, content):
    from m3m3.wallet_view.watchlist_v1 import WatchlistError, read_watchlist
    path = wv.default_output_dir(tmp_path) / "watchlist.json"
    path.parent.mkdir(parents=True)
    assert len(content) < 64 * 1024
    path.write_bytes(content)
    with pytest.raises(WatchlistError, match="WATCHLIST_UNREADABLE"):
        read_watchlist(tmp_path, "alice")


def test_a_linked_var_gets_no_directory_from_a_watchlist_change(tmp_path):
    """Re-review new #1: the path is checked before mkdir."""
    from m3m3.wallet_view.watchlist_v1 import WatchlistError, change_watchlist
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    _symlink(tmp_path / "var", elsewhere)
    with pytest.raises(WatchlistError, match="WATCHLIST_UNREADABLE"):
        change_watchlist(tmp_path, "alice", "add", WALLET)
    assert list(elsewhere.iterdir()) == []


# ---- third review (Codex, 2026-12-24) ---------------------------------------------------------------------

@pytest.mark.parametrize("response", [
    SimpleNamespace(payload={}, stdout="{}", stderr="HTTP 429", returncode=0),
    SimpleNamespace(payload={"msg": "HTTP 429"}, stdout='{"msg": "HTTP 429"}', stderr="", returncode=0),
], ids=["stderr-429-exit-0", "payload-msg-429"])
def test_a_429_in_stderr_or_the_payload_stops_even_with_exit_0(response):
    """Third review #9: the regression where a bare 429 needed a failed exit."""
    gmgn = FakeGMGN({"portfolio stats": lambda args: response})
    reader = wv.GMGNReader(gmgn, sleep=lambda s: None)
    assert reader.call(["portfolio", "stats"]) == (None, "GMGN_RATE_LIMITED")
    assert reader.call(["portfolio", "info"]) == (None, "GMGN_RATE_LIMITED")


def test_token_2022_scaled_ui_amounts_are_kept():
    """Third review: scaled-UI / interest-bearing mints report a UI amount != raw / 10**decimals."""
    scaled = {"amount": "1000000", "decimals": 6, "uiAmountString": "2"}
    assert wv._ui_amount(scaled, scaled_ui_allowed=True) == 2.0
    # Fourth review: legacy SPL has no UI scaling, so the same disagreement is a contradiction there
    assert wv._ui_amount(scaled) is None
    assert wv._ui_amount({"amount": "1000000", "decimals": 6, "uiAmountString": "1"}) == 1.0
    assert wv._ui_amount({"amount": "1000000", "decimals": 6, "uiAmountString": "0"}, scaled_ui_allowed=True) is None
    assert wv._ui_amount({"amount": "0", "decimals": 6, "uiAmountString": "0.5"}, scaled_ui_allowed=True) is None


@pytest.mark.parametrize("info", [
    {"amount": str(2**64), "decimals": 0},
    {"amount": "9" * 320, "decimals": 0},
    {"amount": "1", "decimals": 0, "uiAmountString": "1e400"},
    {"amount": "1", "decimals": 0, "uiAmountString": "NaN"},
    {"amount": "1", "decimals": 0, "uiAmountString": "-1"},
], ids=["above-u64", "320-digits", "infinite-ui", "nan-ui", "negative-ui"])
def test_impossible_raw_or_ui_amounts_are_unknown(info):
    """Third review: no impossible balance and no infinity reaching the snapshot serializer."""
    assert wv._ui_amount(info) is None
    assert wv._ui_amount({"amount": str(2**64 - 1), "decimals": 9}) == pytest.approx((2**64 - 1) / 1e9)


def test_the_reader_refuses_a_hard_linked_snapshot(tmp_path):
    """Third review #5: reads also refuse hard links (another file's contents)."""
    run(tmp_path)
    out = wv.default_output_dir(tmp_path)
    out.mkdir(parents=True)
    other = tmp_path / "other.json"
    other.write_bytes((tmp_path / "out/latest.json").read_bytes())
    try:
        os.link(other, out / "latest.json")
    except OSError:
        pytest.skip("hard links unavailable")
    assert read_wallet_view(tmp_path, "alice")["reason"] == "NOT_COLLECTED"



# ---- fourth review (Codex, 2026-12-24) --------------------------------------------------------------------

def test_underflow_to_zero_is_unknown():
    assert wv._ui_amount({"amount": "1", "decimals": 0, "uiAmountString": "1e-400"}, scaled_ui_allowed=True) is None


def test_summed_balances_that_overflow_are_unknown():
    item = {"account": {"data": {"parsed": {"info": {"mint": MINT, "tokenAmount": {
        "amount": "1", "decimals": 0, "uiAmountString": "1e308"}}}}}}
    amounts, unparseable = wv._token_accounts({"value": [item, item, item]}, wv.TOKEN_2022_PROGRAM)
    assert unparseable == 1 and MINT not in amounts  # fifth review: no partial 1e308 position left behind


def test_a_legacy_spl_contradiction_is_unknown_in_a_collection(tmp_path, monkeypatch):
    real = token_amount
    monkeypatch.setitem(globals(), "token_amount",
                        lambda ui, decimals=6: {**real(ui, decimals), "uiAmountString": "2"} if ui == "27000" else real(ui, decimals))
    code, snapshot = run(tmp_path, opener=rpc_opener([(MINT, "27000")]))
    wallet = snapshot["wallets"][0]
    assert code == wv.EXIT_PARTIAL and wallet["total_value_usd"] is None
    assert "getTokenAccountsByOwner:UNPARSEABLE_ACCOUNTS:1" in wallet["errors"]
    accounts = {"value": [{"account": {"data": {"parsed": {"info": {"mint": MINT, "tokenAmount": {
        "amount": "1", "decimals": 0, "uiAmountString": "2"}}}}}}]}
    assert wv._token_accounts(accounts, wv.SPL_TOKEN_PROGRAM) == ({}, 1)
    assert wv._token_accounts(accounts, wv.TOKEN_2022_PROGRAM) == ({MINT: 2.0}, 0)


@pytest.mark.parametrize("response", [
    SimpleNamespace(payload={}, stdout="", stderr="HTTP 429.", returncode=1),
    SimpleNamespace(payload={"message": "error", "msg": "429"}, stdout="", stderr="", returncode=0),
], ids=["429-then-dot", "msg-behind-message"])
def test_more_429_shapes_stop_the_loop(response):
    gmgn = FakeGMGN({"portfolio stats": lambda args: response})
    reader = wv.GMGNReader(gmgn, sleep=lambda s: None)
    assert reader.call(["portfolio", "stats"]) == (None, "GMGN_RATE_LIMITED")
    assert wv._HTTP_429.search("price 0.429") is None and wv._HTTP_429.search("4.29") is None


def test_key_wallets_do_not_use_up_an_accounts_turn(tmp_path):
    """Fourth review N4: Alice watching [K1, A] with K1 a key wallet still gets A considered first."""
    from m3m3.wallet_view.watchlist_v1 import change_watchlist, watched_addresses
    change_watchlist(tmp_path, "alice", "add", WALLET)
    change_watchlist(tmp_path, "alice", "add", MINT)
    change_watchlist(tmp_path, "bob", "add", MINT2)
    assert watched_addresses(tmp_path, rotate=0, exclude=frozenset({WALLET})) == [MINT, MINT2]
    assert watched_addresses(tmp_path, rotate=1, exclude=frozenset({WALLET})) == [MINT2, MINT]
    assert watched_addresses(tmp_path, rotate=0) == [WALLET, MINT2, MINT]  # without exclusion K1 takes the turn


def test_the_collectors_read_time_is_taken_under_the_watchlist_lock(tmp_path):
    """Fourth review N5: an addition stamped but not yet published can never precede the collector's read."""
    from m3m3.core.interprocess_lock_v1 import InterProcessLock
    from m3m3.wallet_view import watchlist_v1
    from m3m3.wallet_view.watchlist_v1 import WatchlistError, change_watchlist, read_for_collection
    change_watchlist(tmp_path, "alice", "add", WALLET)
    holder = InterProcessLock(wv.default_output_dir(tmp_path) / watchlist_v1.LOCK_NAME, timeout=0)
    holder.acquire()  # a change in progress
    try:
        old = watchlist_v1.LOCK_TIMEOUT_SECONDS
        watchlist_v1.LOCK_TIMEOUT_SECONDS = 0.05
        with pytest.raises(WatchlistError, match="WATCHLIST_BUSY"):
            read_for_collection(tmp_path)
    finally:
        watchlist_v1.LOCK_TIMEOUT_SECONDS = old
        holder.release()
    addresses, read_at = read_for_collection(tmp_path)
    assert addresses == [WALLET] and wv.parse_precise(read_at) is not None


def test_malformed_or_old_omission_data_never_breaks_or_leaks(tmp_path):
    out = wv.default_output_dir(tmp_path)
    out.mkdir(parents=True)
    (out / "latest.json").write_text(json.dumps({
        "schema": wv.SCHEMA, "collected_at_utc": "2026-01-01T00:00:00Z", "status": "PARTIAL",
        "errors": ["WALLETS_NOT_COLLECTED:3"], "not_collected": [{"address": []}, "x", {"address": {"a": 1}}],
        "wallets": []}))
    view = read_wallet_view(tmp_path, "alice")
    assert view["status"] == "AVAILABLE" and view["errors"] == [] and view["snapshot_status"] == "COMPLETE"


def test_a_hard_linked_watchlist_is_unreadable(tmp_path):
    from m3m3.wallet_view.watchlist_v1 import WatchlistError, change_watchlist, read_watchlist
    change_watchlist(tmp_path, "alice", "add", WALLET)
    path = wv.default_output_dir(tmp_path) / "watchlist.json"
    try:
        os.link(path, tmp_path / "copy.json")
    except OSError:
        pytest.skip("hard links unavailable")
    with pytest.raises(WatchlistError, match="WATCHLIST_UNREADABLE"):
        read_watchlist(tmp_path, "alice")



# ---- fifth review (Codex, 2026-12-24) ---------------------------------------------------------------------

def test_a_malformed_key_omission_is_not_counted(tmp_path):
    out = wv.default_output_dir(tmp_path)
    out.mkdir(parents=True)
    (out / "latest.json").write_text(json.dumps({
        "schema": wv.SCHEMA, "collected_at_utc": "2026-01-01T00:00:00Z", "status": "COMPLETE", "errors": [],
        "not_collected": [{"source": "gmgn_key", "address": []}], "wallets": []}))
    view = read_wallet_view(tmp_path, "alice")
    assert view["errors"] == [] and view["snapshot_status"] == "COMPLETE"


def test_a_hard_linked_watchlist_lock_is_refused(tmp_path):
    """Fifth review: the watchlist lock could be another program's lock file."""
    from m3m3.wallet_view.watchlist_v1 import WatchlistError, change_watchlist, read_for_collection
    change_watchlist(tmp_path, "alice", "add", WALLET)
    other = tmp_path / "other.lock"
    other.write_text("")
    lock = wv.default_output_dir(tmp_path) / "watchlist.lock"
    lock.unlink()
    try:
        os.link(other, lock)
    except OSError:
        pytest.skip("hard links unavailable")
    with pytest.raises(WatchlistError, match="WATCHLIST_UNREADABLE"):
        read_for_collection(tmp_path)
    with pytest.raises(WatchlistError, match="WATCHLIST_UNREADABLE"):
        change_watchlist(tmp_path, "alice", "add", WALLET2)


def test_an_unopenable_watchlist_lock_does_not_abort_collection(tmp_path):
    """Fifth review: a lock that cannot be opened is a watchlist error; key wallets are still collected."""
    out = wv.default_output_dir(tmp_path)
    (out / "watchlist.lock").mkdir(parents=True)  # a directory where the lock file should be
    code, snapshot = wv.collect(tmp_path, out, gmgn_client=FakeGMGN(),
                                rpc=wv.SolanaRpcReader("https://rpc.example", opener=rpc_opener([(MINT, "27000")])),
                                run_index=IDLE, sleep=lambda s: None)
    assert code == wv.EXIT_PARTIAL and "watchlist:WATCHLIST_UNREADABLE" in snapshot["errors"]
    assert [w["address"] for w in snapshot["wallets"]] == [WALLET]
