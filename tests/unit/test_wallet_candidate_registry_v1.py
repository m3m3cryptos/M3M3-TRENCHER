"""Offline tests for Wallet Candidate Registry V1."""
import sqlite3

import pytest

from m3m3.events.wallet_candidate_registry_v1 import WalletCandidateSourceV1
from m3m3.storage.wallet_candidate_registry_v1 import WalletCandidateRegistryStoreV1


A = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi"
B = "YMN9Qj5jPNp7j14VPcML1B6xGgcPWVZUGLFU3Mnyfaf"


def source(wallet=A, *, source_type="MANUAL", source_id="seed:a",
           discovered="2026-09-19T08:00:00Z", reason="candidate observation",
           chain="solana:mainnet"):
    return WalletCandidateSourceV1(
        chain=chain,
        wallet_address=wallet,
        source_type=source_type,
        source_id=source_id,
        discovered_at_utc=discovered,
        observation_reason=reason,
    )


def test_register_is_idempotent_and_preserves_source_history(tmp_path):
    with WalletCandidateRegistryStoreV1(tmp_path / "registry.sqlite3") as store:
        first = store.register(source())
        duplicate = store.register(source())
        assert first == duplicate
        assert first.enabled is True
        assert first.source_count == 1
        assert len(store.list_sources(chain="solana:mainnet", wallet=A)) == 1

        older = source(
            source_type="FOMO",
            source_id="profile:older",
            discovered="2026-09-19T07:00:00Z",
            reason="seen earlier in source history",
        )
        row = store.register(older)
        assert row.first_seen_at_utc == "2026-09-19T07:00:00.000000Z"
        assert row.last_seen_at_utc == "2026-09-19T08:00:00.000000Z"
        assert row.latest_source_type == "MANUAL"
        assert row.source_count == 2

        later = source(
            source_type="ONCHAIN_DISCOVERY",
            source_id="tx:later",
            discovered="2026-09-19T09:00:00Z",
            reason="later evidence-backed observation",
        )
        row = store.register(later)
        assert row.last_seen_at_utc == "2026-09-19T09:00:00.000000Z"
        assert row.latest_source_type == "ONCHAIN_DISCOVERY"
        assert row.latest_source_id == "tx:later"
        assert row.latest_observation_reason == "later evidence-backed observation"
        assert row.source_count == 3


def test_disable_survives_rediscovery_and_active_wallets_are_chain_scoped(tmp_path):
    with WalletCandidateRegistryStoreV1(tmp_path / "registry.sqlite3") as store:
        store.register(source(A))
        store.register(source(B, source_id="seed:b"))
        store.register(source(
            "0x1234567890abcdef",
            source_id="rh:1",
            chain="robinhood:mainnet",
        ))
        disabled = store.set_enabled("solana:mainnet", A, False)
        assert disabled.enabled is False

        rediscovered = store.register(source(
            A,
            source_type="GMGN",
            source_id="gmgn:a",
            discovered="2026-09-19T10:00:00Z",
            reason="seen again",
        ))
        assert rediscovered.enabled is False
        assert store.active_wallets(chain="solana:mainnet") == (B,)
        assert store.active_wallets(chain="robinhood:mainnet") == (
            "0x1234567890abcdef",)

        enabled = store.set_enabled("solana:mainnet", A, True)
        assert enabled.enabled is True
        assert store.active_wallets(chain="solana:mainnet") == tuple(sorted((A, B)))


def test_unknown_candidate_cannot_be_enabled_and_filters_are_explicit(tmp_path):
    with WalletCandidateRegistryStoreV1(tmp_path / "registry.sqlite3") as store:
        store.register(source(A))
        store.register(source(B, source_id="seed:b"), enabled_on_first_seen=False)
        with pytest.raises(ValueError):
            store.set_enabled("solana:mainnet", "missing-wallet", True)
        assert len(store.list_candidates(chain="solana:mainnet")) == 2
        assert len(store.list_candidates(chain="solana:mainnet", enabled=True)) == 1
        assert len(store.list_candidates(chain="solana:mainnet", enabled=False)) == 1
        assert store.summary() == {
            "candidates": 2,
            "enabled": 1,
            "disabled": 1,
            "source_observations": 2,
        }


def test_registry_contract_has_no_score_or_smart_money_classification():
    fields = set(source().__dict__)
    assert not any("score" in name or "smart" in name for name in fields)
    with pytest.raises(ValueError):
        source(source_type="smart money")


def test_registry_database_is_dedicated(tmp_path):
    path = tmp_path / "mixed.sqlite3"
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE unrelated(value TEXT)")
    connection.commit()
    connection.close()
    with pytest.raises(ValueError):
        WalletCandidateRegistryStoreV1(path)
