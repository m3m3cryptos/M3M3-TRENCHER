from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3

import pytest

from m3m3.campaign.live_feature_evidence_acquisition_v1 import (
    EvidenceCandidateV1, LiveFeatureEvidenceAcquirerV1,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import (
    CampaignPolicyV1, ProspectiveCalibrationCampaignV1, create_campaign_v1,
)
from m3m3.dev_reputation.memory_store_v1 import (
    DEVELOPER_MEMORY_SCHEMA_V1, DeveloperMemoryStoreV1,
)
from m3m3.dev_reputation.repository import reputation
from m3m3.events.feature_evidence_v1 import CandidateAcquisitionGateV1
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.schema import ensure_canonical_schema
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


T0 = "2026-10-21T10:00:00Z"
T1 = "2026-10-21T10:01:00Z"
T2 = "2026-10-21T10:02:00Z"
T3 = "2026-10-21T10:03:00Z"
CREATOR = "Creator1111111111111111111111111111111111111"
OTHER_CREATOR = "Creator2222222222222222222222222222222222222"
TOKEN_A = "TokenA1111111111111111111111111111111111111"
TOKEN_B = "TokenB1111111111111111111111111111111111111"
TOKEN_C = "TokenC1111111111111111111111111111111111111"


def verified(creator: str = CREATOR) -> dict[str, str]:
    return {"creator_identity": creator, "creator_identity_type": "metadata_verified_creator"}


def open_store(tmp_path: Path, name: str = "developer-memory.sqlite3") -> DeveloperMemoryStoreV1:
    return DeveloperMemoryStoreV1(tmp_path / name, created_at_utc=T0)


def history(path: Path, *, creator: str = CREATOR, cutoff: str, exclude: str | None = None) -> dict:
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as connection:
        return reputation(connection, chain="solana", address=creator,
                          evaluated_at=cutoff, exclude_token_address=exclude)


def test_schema_is_column_compatible_with_canonical_tables(tmp_path):
    store = open_store(tmp_path)
    store.close()
    canonical = sqlite3.connect(":memory:")
    ensure_canonical_schema(canonical)
    memory = sqlite3.connect(tmp_path / "developer-memory.sqlite3")
    try:
        for table in ("tokens", "dev_entities", "dev_tokens"):
            expected = [row[1:] for row in canonical.execute(f"PRAGMA table_info({table})")]
            actual = [row[1:] for row in memory.execute(f"PRAGMA table_info({table})")]
            assert actual == expected, table
        assert memory.execute(
            "SELECT schema_version,scope FROM developer_memory_v1_metadata"
        ).fetchone() == (DEVELOPER_MEMORY_SCHEMA_V1, "per-campaign")
    finally:
        canonical.close(); memory.close()


def test_refuses_canonical_trenches_database(tmp_path):
    with pytest.raises(ValueError, match="canonical trenches"):
        DeveloperMemoryStoreV1(tmp_path / "trenches.db", created_at_utc=T0)
    foreign = tmp_path / "other.sqlite3"
    connection = sqlite3.connect(foreign)
    ensure_canonical_schema(connection)
    connection.close()
    with pytest.raises(ValueError, match="foreign tables"):
        DeveloperMemoryStoreV1(foreign, created_at_utc=T0)


def test_starts_empty_and_leaves_no_sidecars(tmp_path):
    store = open_store(tmp_path)
    try:
        assert store.counts() == {"tokens": 0, "dev_entities": 0, "dev_tokens": 0}
        assert store.record_creator(chain="solana", token_address=TOKEN_A,
                                    identity=verified(), observed_at_utc=T1)
    finally:
        store.close()
    path = tmp_path / "developer-memory.sqlite3"
    assert not Path(f"{path}-wal").exists() and not Path(f"{path}-shm").exists()
    with sqlite3.connect(path) as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_record_is_idempotent_and_first_seen_is_immutable(tmp_path):
    store = open_store(tmp_path)
    try:
        store.record_creator(chain="solana", token_address=TOKEN_A,
                             identity=verified(), observed_at_utc=T1)
        store.record_creator(chain="solana", token_address=TOKEN_A,
                             identity=verified(), observed_at_utc=T2)
        assert store.counts() == {"tokens": 1, "dev_entities": 1, "dev_tokens": 1}
    finally:
        store.close()
    with sqlite3.connect(tmp_path / "developer-memory.sqlite3") as connection:
        assert connection.execute(
            "SELECT first_seen,last_seen FROM dev_tokens"
        ).fetchone() == (T1, T2)
        assert connection.execute("SELECT first_seen FROM tokens").fetchone() == (T1,)


def test_only_verified_utc_creators_are_recorded(tmp_path):
    store = open_store(tmp_path)
    try:
        assert not store.record_creator(
            chain="solana", token_address=TOKEN_A, observed_at_utc=T1,
            identity={"creator_identity": CREATOR,
                      "creator_identity_type": "metadata_update_authority"},
        )
        assert not store.record_creator(
            chain="solana", token_address=TOKEN_A, observed_at_utc=T1,
            identity={"creator_identity": " ", "creator_identity_type": "metadata_verified_creator"},
        )
        with pytest.raises(ValueError, match="UTC"):
            store.record_creator(chain="solana", token_address=TOKEN_A,
                                 identity=verified(), observed_at_utc="2026-10-21T10:01:00")
        assert store.counts()["dev_tokens"] == 0
    finally:
        store.close()


def test_writer_must_be_the_owning_thread(tmp_path):
    store = open_store(tmp_path)
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(
                store.record_creator, chain="solana", token_address=TOKEN_A,
                identity=verified(), observed_at_utc=T1,
            )
            with pytest.raises(RuntimeError, match="owner mismatch"):
                future.result()
        assert store.counts()["dev_tokens"] == 0
    finally:
        store.close()


def test_reputation_is_point_in_time_and_excludes_the_evaluated_token(tmp_path):
    store = open_store(tmp_path)
    try:
        store.record_creator(chain="solana", token_address=TOKEN_A,
                             identity=verified(), observed_at_utc=T1)
        store.record_creator(chain="solana", token_address=TOKEN_B,
                             identity=verified(), observed_at_utc=T2)
        store.record_creator(chain="solana", token_address=TOKEN_C,
                             identity=verified(OTHER_CREATOR), observed_at_utc=T1)
    finally:
        store.close()
    path = tmp_path / "developer-memory.sqlite3"
    assert history(path, cutoff=T0)["token_count"] == 0
    assert history(path, cutoff=T1)["token_count"] == 1
    assert history(path, cutoff=T3)["token_count"] == 2
    assert history(path, cutoff=T3, exclude=TOKEN_B)["token_count"] == 1
    value = history(path, cutoff=T3, exclude=TOKEN_A)
    assert value["token_count"] == 1
    assert value["labeled_count"] == 0 and value["rug_rate"] is None


class CreatorRpc:
    """Deterministic RPC double whose tokens all share one verified creator."""

    def __init__(self, creator: str = CREATOR):
        self.creator = creator

    def acquire_security(self, _mint):
        return {"chain": "solana", "token_program": "TokenProgram",
                "mint_authority_disabled": True, "freeze_authority_disabled": True,
                "is_initialized": True, "decimals": 6, "raw_supply": "1000"}

    def acquire_creator_identity(self, _mint):
        return {"chain": "solana", "address": self.creator, **verified(self.creator)}

    def acquire_holder(self, _mint):
        return {"returned_holders": 2, "top5_concentration": 75.0,
                "top10_concentration": 75.0, "top20_concentration": 75.0}

    def status(self):
        return {"provider": "solana_rpc"}


def candidate(token: str, observed: str = T0, source: str | None = None) -> EvidenceCandidateV1:
    return EvidenceCandidateV1(
        "solana", "mainnet", token, observed, source or f"snapshot:{token}", "a" * 64,
        {"buy_count_24h": 6, "sell_count_24h": 2, "swap_count_24h": 8,
         "volume_1h_usd": 25.0, "volume_24h_usd": 100.0},
    )


def make_acquirer(tmp_path: Path, clock):
    evidence = FeatureEvidenceStoreV1(tmp_path / "evidence.sqlite3")
    source_history = SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3")
    memory = open_store(tmp_path)
    acquirer = LiveFeatureEvidenceAcquirerV1(
        evidence_store=evidence, source_history_store=source_history,
        solana_rpc=CreatorRpc(), developer_memory=memory,
        gate=CandidateAcquisitionGateV1(8), max_concurrency=2, clock=clock,
    )
    return acquirer, (evidence, source_history, memory)


def developer_count(rows) -> int:
    developer = next(row for row in rows if row.component_name == "developer")
    assert developer.availability == "PARTIAL"
    return developer.normalized_feature_values["token_count"]


def close_all(handles) -> None:
    for handle in handles:
        handle.close()


def test_acquirer_accumulates_creator_history_from_empty_memory(tmp_path):
    acquirer, handles = make_acquirer(tmp_path, lambda: T1)
    try:
        assert developer_count(acquirer.acquire_candidate(candidate(TOKEN_A))) == 0
        assert developer_count(acquirer.acquire_candidate(candidate(TOKEN_B))) == 1
        # Re-evaluating an already linked token never counts it for itself.
        assert developer_count(
            acquirer.acquire_candidate(candidate(TOKEN_A, source="snapshot:again"))
        ) == 1
        assert handles[2].counts() == {"tokens": 2, "dev_entities": 1, "dev_tokens": 2}
    finally:
        close_all(handles)


def test_tokens_in_the_same_batch_do_not_see_each_other(tmp_path):
    acquirer, handles = make_acquirer(tmp_path, lambda: T1)
    try:
        rows = acquirer.acquire((candidate(TOKEN_A), candidate(TOKEN_B)))
        counts = sorted(row.normalized_feature_values["token_count"]
                        for row in rows if row.component_name == "developer")
        assert counts == [0, 0]
        later = acquirer.acquire_candidate(candidate(TOKEN_C, observed=T1))
        assert developer_count(later) == 2
    finally:
        close_all(handles)


def test_without_memory_behaviour_is_unchanged(tmp_path):
    evidence = FeatureEvidenceStoreV1(tmp_path / "evidence.sqlite3")
    source_history = SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3")
    acquirer = LiveFeatureEvidenceAcquirerV1(
        evidence_store=evidence, source_history_store=source_history,
        solana_rpc=CreatorRpc(), gate=CandidateAcquisitionGateV1(8), clock=lambda: T1,
    )
    try:
        assert developer_count(acquirer.acquire_candidate(candidate(TOKEN_A))) == 0
        assert developer_count(acquirer.acquire_candidate(candidate(TOKEN_B))) == 0
        assert not list(tmp_path.glob("developer-memory*"))
    finally:
        evidence.close(); source_history.close()


def test_campaign_close_releases_memory_and_paths_are_audited(tmp_path):
    paths = create_campaign_v1("campaign-1", CampaignPolicyV1(duration_seconds=60),
                               repository_root=tmp_path, code_head="test", created_at_utc=T0)
    instance = object.__new__(ProspectiveCalibrationCampaignV1)
    instance.paths = paths
    instance.capture_workers, instance.runtimes, instance.history_readers, instance.bridges = {}, {}, {}, {}
    instance.source_store = instance.evidence_store = None
    instance.developer_memory = DeveloperMemoryStoreV1(paths.developer_memory_db, created_at_utc=T0)
    instance._close_pipeline(clean=True)
    assert instance.developer_memory is None
    # Final cleanup checkpoints and audits every *.sqlite3 under data_roots().
    assert paths.feature_root in paths.data_roots()
    assert paths.developer_memory_db.is_file()
    with sqlite3.connect(paths.developer_memory_db) as connection:
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_campaign_contract_declares_per_campaign_memory(tmp_path):
    paths = create_campaign_v1("campaign-1", CampaignPolicyV1(duration_seconds=60),
                               repository_root=tmp_path, code_head="test", created_at_utc=T0)
    instance = ProspectiveCalibrationCampaignV1(paths, CampaignPolicyV1(duration_seconds=60))
    memory = instance.contract["developer_memory"]
    assert memory["scope"] == "per-campaign"
    assert memory["starts_empty"] is True and memory["historical_import"] is False
    assert memory["recorded_identity_types"] == ["metadata_verified_creator"]
    assert instance.contract["roots"]["developer_memory"] == str(paths.developer_memory_db)
    assert paths.developer_memory_db.parent == paths.feature_root
    assert paths.developer_memory_db.name != "trenches.db"
