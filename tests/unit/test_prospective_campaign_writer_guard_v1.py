"""Single-writer guard tests for the prospective wallet campaign."""
import json
import os
from pathlib import Path
import subprocess
import sys
import threading

import pytest

from m3m3.campaign.wallet_intelligence_v1 import main as campaign_main
from m3m3.storage.canonical_asset_transfer_v1 import CanonicalWalletAssetTransferStoreV1
from m3m3.storage.canonical_wallet_trade_v1 import CanonicalWalletTradeStoreV1
from m3m3.storage.live_downstream_lineage_v1 import LiveTokenLineageWatchStoreV1
from m3m3.storage.prospective_campaign_v1 import (
    CampaignAlreadyRunningError, CampaignMaintenanceAuthorityError,
    ProspectiveCampaignWriterGuardV1, campaign_maintenance_guard,
    require_campaign_maintenance_authority,
)
from m3m3.storage.shadow_v1 import open_shadow_v1
from m3m3.storage.solana_wallet_activity_v1 import SolanaWalletActivityStoreV1
from m3m3.storage.targeted_market_watch_v1 import TargetedMarketWatchStoreV1

WALLET = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
USDC = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx"


def test_first_writer_acquires_second_is_rejected_and_release_is_clean(tmp_path):
    state = tmp_path / "campaign state.json"
    first = ProspectiveCampaignWriterGuardV1(
        state, pid=101, pid_checker=lambda pid: pid == 101)
    second = ProspectiveCampaignWriterGuardV1(
        state, pid=202, pid_checker=lambda pid: pid == 101)
    first.acquire()
    assert first.acquired and first.lock_path.is_file()
    with pytest.raises(CampaignAlreadyRunningError) as error:
        second.acquire()
    assert error.value.pid == 101
    first.release()
    assert not first.lock_path.exists()
    second.pid_checker = lambda pid: False
    second.acquire(); second.release()


def test_exception_shutdown_releases_lock(tmp_path):
    guard = ProspectiveCampaignWriterGuardV1(tmp_path / "state.json")
    with pytest.raises(RuntimeError, match="synthetic"):
        with guard:
            raise RuntimeError("synthetic")
    assert not guard.lock_path.exists()


def test_stale_dead_pid_lock_is_recovered(tmp_path):
    state = tmp_path / "state.json"
    replacement = ProspectiveCampaignWriterGuardV1(
        state, pid=222, pid_checker=lambda pid: False)
    replacement.lock_path.write_text(json.dumps({
        "pid": 111, "token": "stale", "campaign_state_path": str(state.resolve()),
        "created_at_epoch": 0,
    }), encoding="utf-8")
    replacement.acquire()
    try:
        owner = json.loads(replacement.lock_path.read_text())
        assert owner["pid"] == 222 and replacement.acquired
    finally:
        replacement.release()


def test_different_campaign_state_paths_are_independent_and_windows_safe(tmp_path):
    first = ProspectiveCampaignWriterGuardV1(
        tmp_path / "runtime one" / "campaign state.json")
    second = ProspectiveCampaignWriterGuardV1(
        tmp_path / "runtime two" / "campaign state.json")
    with first, second:
        assert first.lock_path != second.lock_path
        assert first.lock_path.is_file() and second.lock_path.is_file()


def cli_paths(tmp_path):
    paths = {name: tmp_path / f"{name}.sqlite3" for name in (
        "activity", "trades", "transfers", "lineages", "watches", "shadow")}
    with SolanaWalletActivityStoreV1(paths["activity"]): pass
    with CanonicalWalletTradeStoreV1(paths["trades"]): pass
    with CanonicalWalletAssetTransferStoreV1(paths["transfers"]): pass
    with LiveTokenLineageWatchStoreV1(paths["lineages"]): pass
    with TargetedMarketWatchStoreV1(paths["watches"]): pass
    open_shadow_v1(paths["shadow"]).close()
    state, log = tmp_path / "campaign.json", tmp_path / "campaign.jsonl"
    common = ["--wallet", WALLET, "--quote-spl", USDC,
              "--activity-db", str(paths["activity"]),
              "--trade-db", str(paths["trades"]),
              "--transfer-db", str(paths["transfers"]),
              "--lineage-db", str(paths["lineages"]),
              "--targeted-watch-db", str(paths["watches"]),
              "--shadow-db", str(paths["shadow"]),
              "--campaign-state", str(state), "--campaign-log", str(log),
              # Never fall back to the repository's data/runtime default.
              "--phase-log", str(tmp_path / "wallet-intelligence-phases.jsonl")]
    return state, common


def test_status_needs_no_lock_but_once_uses_writer_lock(tmp_path, capsys):
    state, common = cli_paths(tmp_path)
    guard = ProspectiveCampaignWriterGuardV1(state, pid=os.getpid())
    guard.acquire()
    try:
        assert campaign_main(["status", *common]) == 0
        status = json.loads(capsys.readouterr().out)
        assert status["campaign"]["cycle_count"] == 0
        assert guard.lock_path.is_file()
        assert campaign_main(["once", *common]) == 2
        rejected = json.loads(capsys.readouterr().out)
        assert rejected == {"pid": os.getpid(),
                            "reason": "CAMPAIGN_ALREADY_RUNNING",
                            "status": "rejected"}
    finally:
        guard.release()


def test_second_writer_is_rejected_before_runtime_stores_open(
        tmp_path, capsys, monkeypatch):
    state, common = cli_paths(tmp_path)
    guard = ProspectiveCampaignWriterGuardV1(state, pid=os.getpid())
    guard.acquire()

    def must_not_open(*args, **kwargs):
        raise AssertionError("runtime store opened before writer guard")

    monkeypatch.setattr(
        "m3m3.campaign.wallet_intelligence_v1.open_shadow_v1", must_not_open)
    try:
        assert campaign_main(["once", *common]) == 2
        rejected = json.loads(capsys.readouterr().out)
        assert rejected["reason"] == "CAMPAIGN_ALREADY_RUNNING"
        assert rejected["pid"] == os.getpid()
    finally:
        guard.release()


def test_cli_once_reuses_lifetime_writer_guard_without_double_lock(
        tmp_path, capsys, monkeypatch):
    state, common = cli_paths(tmp_path)

    class EmptyRpc:
        def __init__(self, *_args, **_kwargs):
            self.calls = 0

        def get_signatures_for_address(self, *_args, **_kwargs):
            self.calls += 1
            return ()

        def get_transaction(self, *_args, **_kwargs):
            raise AssertionError("empty discovery must not hydrate")

    monkeypatch.setattr(
        "m3m3.campaign.wallet_intelligence_v1.SolanaWalletActivityRpcV1",
        EmptyRpc)
    assert campaign_main(["once", *common]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["rpc"]["get_signatures_for_address"] == 1
    guard = ProspectiveCampaignWriterGuardV1(state)
    assert not guard.lock_path.exists()


def test_guard_cannot_be_reused_by_a_different_thread(tmp_path):
    guard = ProspectiveCampaignWriterGuardV1(tmp_path / "state.json")
    errors = []
    guard.acquire()

    def acquire_from_another_thread():
        try:
            guard.acquire()
        except BaseException as error:
            errors.append(error)

    worker = threading.Thread(target=acquire_from_another_thread)
    worker.start()
    worker.join(timeout=10)
    try:
        assert not worker.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], CampaignAlreadyRunningError)
        assert guard.acquired and guard.lock_path.is_file()
    finally:
        guard.release()
    guard.acquire()
    guard.release()


def test_maintenance_authority_is_live_thread_bound_and_domain_bound(tmp_path):
    state = tmp_path / "state.json"
    with campaign_maintenance_guard(
            state, domain_identity="campaign:a") as authority:
        assert require_campaign_maintenance_authority(
            authority, domain_identity="campaign:a") is authority
        with pytest.raises(
                CampaignMaintenanceAuthorityError, match="domain"):
            require_campaign_maintenance_authority(
                authority, domain_identity="campaign:b")

        errors = []

        def validate_from_other_thread():
            try:
                require_campaign_maintenance_authority(authority)
            except BaseException as error:
                errors.append(error)

        worker = threading.Thread(target=validate_from_other_thread)
        worker.start()
        worker.join(timeout=10)
        assert not worker.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], CampaignMaintenanceAuthorityError)

    with pytest.raises(CampaignMaintenanceAuthorityError, match="stale|owned"):
        require_campaign_maintenance_authority(authority)


def test_writer_guard_maintenance_domain_cannot_be_rebound(tmp_path):
    guard = ProspectiveCampaignWriterGuardV1(tmp_path / "state.json")
    guard.bind_maintenance_domain("campaign:a")
    guard.bind_maintenance_domain("campaign:a")
    with pytest.raises(CampaignMaintenanceAuthorityError, match="immutable"):
        guard.bind_maintenance_domain("campaign:b")


def test_early_configuration_failure_releases_writer_lock(tmp_path, capsys):
    state, common = cli_paths(tmp_path)
    missing_wallet_file = tmp_path / "missing-wallets.txt"
    assert campaign_main([
        "once", *common, "--wallet-file", str(missing_wallet_file)]) == 2
    capsys.readouterr()
    guard = ProspectiveCampaignWriterGuardV1(state)
    assert not guard.lock_path.exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows-only PID probe safety")
def test_windows_pid_probe_does_not_terminate_probed_process():
    root = Path(__file__).resolve().parents[2]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
    code = (
        "import os; "
        "from m3m3.storage.prospective_campaign_v1 import _pid_alive; "
        "assert _pid_alive(os.getpid()); "
        "print('alive')"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], cwd=root, env=env,
        capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert result.stdout.strip() == "alive"
