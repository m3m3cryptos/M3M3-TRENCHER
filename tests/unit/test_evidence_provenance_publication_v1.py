from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import random
import sqlite3
import subprocess
import sys
from threading import Barrier
from types import SimpleNamespace
import zlib

import pytest

from m3m3.campaign.evidence_provenance_comparison_v1 import compare_campaign_v1
from m3m3.campaign import campaign_evidence_proof_v1 as campaign_proof
from m3m3.campaign.live_feature_evidence_acquisition_v1 import (
    AcquiredComponentV1, EvidenceCandidateV1, LiveFeatureEvidenceAcquirerV1,
)
from m3m3.campaign.prospective_calibration_campaign_v1 import _directory_bytes
from m3m3.decision.evidence_provenance_contract_v1 import (
    EvidenceBoundaryV1, EvidenceContentSchemaV1, EvidenceKindV1, EvidenceStreamPositionV1,
    EvidenceStreamV1, EvidenceTimeV1, SourceKeyV1,
)
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.fusion.materializer_v1 import materialize_cycle
from m3m3.ingestion.gmgn.v1 import normalize_gmgn_payload_v1
from m3m3.storage.decision_intake_bridge_state_v1 import DecisionIntakeBridgeStateStoreV1
from m3m3.storage.evidence_provenance_comparison_v1 import (
    AcquiredProvenanceV1, COMPARISON_ENV, evidence_journal_path_v1, open_comparison_journal_v1,
)
from m3m3.storage.evidence_provenance_v1 import (
    FEATURE_STREAM, MARKET_STREAM, PAGE_LIMIT, PAGE_ROWS, EvidenceEdgeV1, EvidenceFinalV1, EvidenceHeadV1,
    EvidenceIntegrityErrorV1, EvidenceJournalV1, EvidenceWriteV1, checkpoint_v1, full_audit_v1,
)
from m3m3.storage.feature_evidence_v1 import FeatureEvidenceStoreV1
from m3m3.storage.shadow_v1 import append_shadow_observation, open_shadow_v1
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)
BRIDGE = EvidenceStreamV1("bridge", "solana-mainnet")
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def _time(seconds, basis="fixture"):
    return EvidenceTimeV1((BASE + timedelta(seconds=seconds)).isoformat(), basis)


def _key(chain="solana", fact="input", dataset="fixture"):
    token = "MintAbC" if chain == "solana" else "0x" + "aB" * 20
    return SourceKeyV1(chain, "mainnet", "token", token, "fixture", dataset, fact, 1)


def _write(identity, value, time, *, source=None, kind=EvidenceKindV1.STATE, available=None, position=None):
    source = source or _key()
    return EvidenceWriteV1(
        source, identity, EvidenceContentSchemaV1(kind, source.fact, 1, frozenset({"value"})),
        {"value": value}, _time(time), _time(time if available is None else available),
        position=position, encoded_payload=f'{{"value":{value}}}'.encode(),
    )


def _project(owner, leaf, *, identity="projection", final=False, cut=None, journals=None, **changes):
    source = replace(leaf.observation.source_key, dataset="fused", fact="price")
    write = _write(identity, 7, 1, source=source, kind=EvidenceKindV1.PROJECTION, available=3)
    write = replace(write, evaluated=cut or owner.boundary(_time(2)), inputs=(
        EvidenceEdgeV1(leaf.reference("input"), leaf.observation.source_key),
    ), reducer="copy/v1", deliver=owner.stream == MARKET_STREAM)
    write = replace(write, **changes)
    binding = EvidenceFinalV1(
        "plan", "price", source, write.observed, write.schema.digest(write.content), write.published,
    ) if final else None
    return owner.publish(write, final=binding, journals=journals)


def _publish_group(owner):
    with owner.transaction():
        leaf = owner.publish(_write("read", 7, 1))
        return _project(owner, leaf, final=owner.stream == FEATURE_STREAM)


def _connect(path, factory=sqlite3.Connection):
    db = sqlite3.connect(path, factory=factory)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    return db


def _rewrite_tail(journal, row, body):
    with journal.transaction():
        assert journal.head() == EvidenceHeadV1(row.sequence, row.digest)
        journal.db.execute("DELETE FROM ep_v1_entry WHERE sequence=?", (row.sequence,))
        journal.save("head", asdict(EvidenceHeadV1(row.sequence - 1, row.previous)))
        return journal._append(row.kind, row.record_id, body, source_key=row.source_key, read_id=row.read_id)


def test_strict_journals_pack_large_bodies_and_bind_the_receipt_indexes(tmp_path):
    market_path, bridge_path = tmp_path / "market.db", tmp_path / "bridge.db"
    old_path = evidence_journal_path_v1(market_path, strict=True)
    old_path.parent.mkdir()
    with closing(sqlite3.connect(old_path)) as db:
        old = EvidenceJournalV1(db, MARKET_STREAM)
        with old.transaction():
            leaf = old.publish(_write("read", 7, 1))
        old_head = old.head()
        old_body = old.at(1).body
        assert old.state("journal_format") is None

    with (
        open_comparison_journal_v1(market_path, MARKET_STREAM, strict=True, minimum_free_disk_bytes=0) as market,
        open_comparison_journal_v1(bridge_path, BRIDGE, strict=True, minimum_free_disk_bytes=0) as bridge,
    ):
        with market.transaction():
            projection = _project(market, leaf, encoded_payload=b"original evidence" * 2048)
        assert market.state("journal_format") == "packed-zlib/v1"
        assert bridge.db.execute("PRAGMA page_size").fetchone()[0] == 16384
        market.anchor(old_head)
        assert market.at(1).body == old_body
        entry = market.entry("history", projection.history_id)
        stored_text, packed_size = market.db.execute(
            "SELECT body, length(packed_body) FROM ep_v1_entry WHERE sequence=?", (entry.sequence,),
        ).fetchone()
        assert packed_size and len(stored_text) + packed_size < len(entry.canonical_body) // 4
        journals = {MARKET_STREAM: market}
        bridge.intake_page(market, _time(4), market.head(), journals)
        (sequence, trigger), = bridge.outbox_page(0)
        assert trigger["source_id"] == projection.history_id
        assert full_audit_v1(bridge, bridge.head(), journals)["status"] == "MATCH"

        with bridge.db:
            bridge.db.execute("UPDATE ep_v1_entry SET body='{}' WHERE sequence=?", (sequence,))
        audit = full_audit_v1(bridge, bridge.head(), journals)
        assert audit["status"] == "FAILED"
        assert audit["failure"]["code"] == "JOURNAL_BODY_INDEX"


@pytest.mark.parametrize(("tamper", "code"), [
    ("trailing-garbage", "JOURNAL_PACKED_BODY"),
    ("truncated-stream", "JOURNAL_PACKED_BODY"),
    ("corrupt-zlib", "JOURNAL_PACKED_BODY"),
    ("changed-packed-body", "JOURNAL_ENTRY_DIGEST"),
    ("null-packed-body", "JOURNAL_ENTRY_DIGEST"),
    ("added-packed-body", "JOURNAL_BODY_INDEX"),
])
def test_strict_journal_rejects_packed_body_tampering(tmp_path, tamper, code):
    path = tmp_path / "market.db"
    with open_comparison_journal_v1(path, MARKET_STREAM, strict=True, minimum_free_disk_bytes=0) as owner:
        plain_writer = EvidenceJournalV1(owner.db, MARKET_STREAM)
        with plain_writer.transaction():
            leaf = plain_writer.publish(_write("read", 7, 1))
        with owner.transaction():
            projection = _project(owner, leaf, encoded_payload=b"original evidence" * 2048)
        plain, packed = owner.entry("history", leaf.history_id), owner.entry("history", projection.history_id)
        assert plain.packed_body is None and packed.packed_body is not None
        cut = owner.head()
        assert full_audit_v1(owner, cut, {})["status"] == "MATCH"
        row, blob = {
            "trailing-garbage": (packed, packed.packed_body + b"trailing bytes"),
            "truncated-stream": (packed, packed.packed_body[:-1]),
            "corrupt-zlib": (packed, b"invalid zlib header"),
            "changed-packed-body": (packed, zlib.compress(b"{}")),
            "null-packed-body": (packed, None),
            "added-packed-body": (plain, zlib.compress(plain.canonical_body.encode("ascii"))),
        }[tamper]
        with owner.db:
            owner.db.execute("UPDATE ep_v1_entry SET packed_body=? WHERE sequence=?", (blob, row.sequence))

    with open_comparison_journal_v1(path, MARKET_STREAM, readonly=True, strict=True) as owner:
        audit = full_audit_v1(owner, cut, {})
        assert audit["status"] == "FAILED" and audit["failure"]["code"] == code


def test_cold_graph_checks_each_producer_row_once_and_rejects_old_corruption(tmp_path, monkeypatch):
    paths = {stream: tmp_path / f"{stream.store}-{stream.stream}.db" for stream in (
        BRIDGE, FEATURE_STREAM, EvidenceStreamV1("bridge", "robinhood-mainnet"), MARKET_STREAM,
    )}
    with (
        open_comparison_journal_v1(paths[MARKET_STREAM], MARKET_STREAM, strict=True, minimum_free_disk_bytes=0) as market,
        open_comparison_journal_v1(paths[FEATURE_STREAM], FEATURE_STREAM, strict=True, minimum_free_disk_bytes=0) as feature,
    ):
        _publish_group(market)
        _publish_group(feature)
        journals = {MARKET_STREAM: market, FEATURE_STREAM: feature}
        producer_rows = sum(owner.head().sequence for owner in journals.values())
        for stream, path in paths.items():
            if stream.store == "bridge":
                with open_comparison_journal_v1(path, stream, strict=True, minimum_free_disk_bytes=0) as bridge:
                    for owner in journals.values():
                        bridge.intake_page(owner, _time(4), owner.head(), journals)

    monkeypatch.setattr(campaign_proof, "graph_owner_paths_v1", lambda *_: paths)
    original = EvidenceJournalV1._verify
    completed = {}
    audit_order = []
    visits = []

    def audit(owner, cut, journals, *, audited_sources):
        assert audited_sources == completed
        assert owner.db.in_transaction and owner.db.execute("PRAGMA query_only").fetchone()[0]
        audit_order.append(owner.stream)
        report = full_audit_v1(owner, cut, journals, audited_sources=audited_sources)
        if owner.stream in (MARKET_STREAM, FEATURE_STREAM) and report["status"] == "MATCH":
            completed[owner] = cut.sequence
        return report

    def verify(owner, row, journals, **kwargs):
        if owner.stream in (MARKET_STREAM, FEATURE_STREAM):
            visits.append((owner.stream, row.sequence))
        return original(owner, row, journals, **kwargs)

    monkeypatch.setattr(campaign_proof, "full_audit_v1", audit)
    monkeypatch.setattr(EvidenceJournalV1, "_verify", verify)
    cuts = {"market": {"cut": 0}, "feature": {"cut": 0}}
    campaign_proof.verify_graph_heads_v1(None, (), cuts)
    assert audit_order[:2] == [MARKET_STREAM, FEATURE_STREAM]
    assert len(visits) == len(set(visits)) == producer_rows

    completed.clear()
    with closing(sqlite3.connect(evidence_journal_path_v1(paths[MARKET_STREAM], strict=True))) as db, db:
        db.execute("UPDATE ep_v1_entry SET body='{\"corrupted\":true}' WHERE sequence=1")
    with pytest.raises(EvidenceIntegrityErrorV1, match="EVIDENCE_GRAPH_AUDIT_FAILED:market"):
        campaign_proof.verify_graph_heads_v1(None, (), cuts)


@pytest.mark.parametrize("coverage", ["unaudited", "past-audited-head"])
def test_bridge_receipt_rechecks_producer_outside_audited_prefix(tmp_path, coverage):
    market_path, bridge_path = tmp_path / "market.db", tmp_path / "bridge.db"
    with (
        open_comparison_journal_v1(market_path, MARKET_STREAM, strict=True, minimum_free_disk_bytes=0) as market,
        open_comparison_journal_v1(bridge_path, BRIDGE, strict=True, minimum_free_disk_bytes=0) as bridge,
    ):
        projection = _publish_group(market)
        journals = {MARKET_STREAM: market}
        bridge.intake_page(market, _time(4), market.head(), journals)
        assert full_audit_v1(bridge, bridge.head(), journals)["status"] == "MATCH"
        source = market.entry("history", projection.history_id)
        prefix = EvidenceHeadV1(source.sequence - 1, source.previous)
        # A wrong source index leaves the receipt content and history identity intact.
        source = _rewrite_tail(market, replace(source, source_key=_key().source_key), source.payload())
        receipt = bridge.at(bridge.head().sequence)
        _rewrite_tail(bridge, receipt, {**receipt.payload(), "source_digest": source.digest})
        with bridge.transaction():
            bridge.save("intake:market", asdict(market.head()))

    with (
        open_comparison_journal_v1(market_path, MARKET_STREAM, readonly=True, strict=True) as market,
        open_comparison_journal_v1(bridge_path, BRIDGE, readonly=True, strict=True) as bridge,
    ):
        journals = {MARKET_STREAM: market}
        audited_sources = {}
        if coverage == "past-audited-head":
            assert full_audit_v1(market, prefix, journals)["status"] == "MATCH"
            audited_sources[market] = prefix.sequence
        with pytest.raises(EvidenceIntegrityErrorV1, match="^SOURCE_CONTINUITY$"):
            bridge.verify(bridge.at(bridge.head().sequence), journals, audited_sources=audited_sources)
        audit = full_audit_v1(bridge, bridge.head(), journals, audited_sources=audited_sources)
        assert audit["status"] == "FAILED"
        assert audit["failure"] == {"id": receipt.record_id, "code": "SOURCE_CONTINUITY"}


def test_full_audit_rejects_bridge_as_an_audited_producer(tmp_path):
    with closing(_connect(tmp_path / "bridge.db")) as db:
        bridge = EvidenceJournalV1(db, BRIDGE)
        with bridge.transaction():
            pass
        audit = full_audit_v1(bridge, bridge.head(), {}, audited_sources={bridge: 0})
        assert audit["status"] == "FAILED"
        assert audit["failure"]["code"] == "AUDIT_SOURCE_STREAM"


def test_cold_audit_rejects_forged_receipt_content_with_valid_digest_chain(tmp_path):
    with closing(_connect(tmp_path / "market.db")) as market_db, closing(_connect(tmp_path / "bridge.db")) as bridge_db:
        market, bridge = EvidenceJournalV1(market_db, MARKET_STREAM), EvidenceJournalV1(bridge_db, BRIDGE)
        _publish_group(market)
        journals = {MARKET_STREAM: market}
        bridge.intake_page(market, _time(4), market.head(), journals)
        assert full_audit_v1(bridge, bridge.head(), journals)["status"] == "MATCH"
        receipt = bridge.at(bridge.head().sequence)
        forged = _rewrite_tail(bridge, receipt, {**receipt.payload(), "status": "disposed"})
        assert forged.previous == receipt.previous and forged.digest != receipt.digest
        bridge.anchor(bridge.head())
        audit = full_audit_v1(bridge, bridge.head(), journals)
        assert audit["status"] == "FAILED"
        assert audit["failure"] == {"id": receipt.record_id, "code": "INTAKE_CONTENT"}


def test_final_identity_rejects_a_second_valid_binding(tmp_path):
    with closing(_connect(tmp_path / "feature.db")) as db:
        owner = EvidenceJournalV1(db, FEATURE_STREAM)
        first = _publish_group(owner)
        with owner.transaction():
            leaf = owner.publish(_write("new-read", 8, 2))
            second = _project(owner, leaf, identity="new-projection", content={"value": 8}, observed=_time(2))
            observation = second.observation
            binding = EvidenceFinalV1("second-plan", "price", observation.source_key, observation.observed_at,
                                      observation.content_digest, _time(5))
            owner.bind_final(binding, second.history_id)
        assert first.history_id != second.history_id
        cut = owner.head()
        assert full_audit_v1(owner, cut, {})["status"] == "MATCH"

        with pytest.raises(EvidenceIntegrityErrorV1, match="^FINAL_IDENTITY_CONFLICT$"), owner.transaction():
            owner.bind_final(replace(binding, plan_id="plan"), second.history_id)
        assert owner.head() == cut


def test_dependency_resolution_validates_canonical_content_once(tmp_path, monkeypatch):
    with closing(_connect(tmp_path / "market.db")) as db:
        owner = EvidenceJournalV1(db, MARKET_STREAM)
        with owner.transaction():
            leaf = owner.publish(_write("read", 7, 1))
        checks = []
        original = owner._content

        def verify_content(sample):
            checks.append(sample)
            return original(sample)

        monkeypatch.setattr(owner, "_content", verify_content)
        _, content = owner._resolve(
            leaf.reference("input"), leaf.observation.source_key,
            owner.boundary(_time(2)), 2, {},
        )
        assert content == {"value": 7}
        assert len(checks) == 1


def _crash_worker(directory, phase, point):
    path = Path(directory)

    class CrashConnection(sqlite3.Connection):
        commits = 0

        def commit(self):
            self.commits += 1
            if self.commits != (2 if phase == "intake" else 1):
                return super().commit()
            if point == "after":
                super().commit()
            os._exit(23)

    if phase in ("market", "feature"):
        stream = MARKET_STREAM if phase == "market" else FEATURE_STREAM
        _publish_group(EvidenceJournalV1(_connect(path / f"{phase}.db", CrashConnection), stream))
    else:
        market = EvidenceJournalV1(_connect(path / "market.db"), MARKET_STREAM)
        bridge = EvidenceJournalV1(_connect(path / "bridge.db", CrashConnection), BRIDGE)
        journals = {MARKET_STREAM: market}
        if phase == "proof":
            checkpoint_v1(bridge, market, market.head(), journals)
        else:
            bridge.intake_page(market, _time(4), market.head(), journals)


@pytest.mark.parametrize("point", ["before", "after"])
@pytest.mark.parametrize("phase", ["feature", "market", "reserve", "intake", "proof"])
def test_process_exit_at_each_owner_commit_is_atomic_and_retried(tmp_path, phase, point):
    output = "market" if phase in {"market", "reserve", "intake", "proof"} else "feature"
    stream = MARKET_STREAM if output == "market" else FEATURE_STREAM
    with closing(_connect(tmp_path / f"{output}.db")) as source, closing(_connect(tmp_path / "bridge.db")) as db:
        owner = EvidenceJournalV1(source, stream)
        bridge = EvidenceJournalV1(db, BRIDGE)
        with owner.transaction(), bridge.transaction():
            pass
        handoff = phase in {"reserve", "intake", "proof"}
        if handoff:
            _publish_group(owner)
        test_file = Path(__file__).resolve()
        result = subprocess.run(
            [sys.executable, "-c", "import runpy, sys; runpy.run_path(sys.argv[1])['_crash_worker'](*sys.argv[2:])",
             str(test_file), str(tmp_path), phase, point],
            env={**os.environ, "PYTHONPATH": str(test_file.parents[2] / "src")},
            capture_output=True, timeout=30,
        )
        assert result.returncode == 23, result.stderr.decode(errors="replace")
        if not handoff:
            expected = 3 if phase == "feature" else 2
            assert owner.head().sequence == (expected if point == "after" else 0)
            history = _publish_group(owner)
            assert history == _publish_group(owner) and owner.head().sequence == expected
            return
        journals = {stream: owner}
        if phase == "proof":
            proof = checkpoint_v1(bridge, owner, owner.head(), journals)
            assert (proof["status"], proof["rows"]) == ("MATCH", 0 if point == "after" else 2)
            return
        pending = bridge.state("reservation")
        assert bool(pending) == ((phase == "reserve" and point == "after") or (phase == "intake" and point == "before"))
        assert len(bridge.outbox_page(0)) == (1 if phase == "intake" and point == "after" else 0)
        bridge.intake_page(owner, _time(5), owner.head(), journals)
        assert bridge.head().sequence == 2
        assert len(bridge.outbox_page(0)) == 1
        assert bridge.at(2).payload()["intake"]["at_utc"] == _time(
            5 if phase == "reserve" and point == "before" else 4,
        ).at_utc
        assert bridge.intake_page(owner, _time(6), owner.head(), journals)["rows"] == 0
        assert full_audit_v1(bridge, bridge.head(), journals)["status"] == "MATCH"


def test_writer_reuses_original_times_and_tracks_order_beyond_equal_reads(tmp_path):
    with closing(_connect(tmp_path / "producer.db")) as db:
        owner = EvidenceJournalV1(db, FEATURE_STREAM)
        with owner.transaction():
            original = _write("a", 1, 1, available=3, position=10)
            first = owner.publish(original)
            equal = owner.publish(_write("equal", 1, 4, position=14))
            assert equal == first
            assert equal.observation.observed_at == _time(1) and equal.available_at.time == _time(3)
            assert owner.publish(_write("older", 2, 6, position=12)) is None
            second = owner.publish(_write("b", 2, 5, position=15))
            third = owner.publish(_write("later-a", 1, 6, position=16))
            assert third.history_id != first.history_id
            assert third.predecessor_id == second.history_id
            assert owner.publish(replace(original, published=_time(9))) == first
            events = _key(fact="trade")
            earlier = owner.publish(_write("event1", 1, 3, available=7, source=events, kind=EvidenceKindV1.EVENT))
            later = owner.publish(_write("late-event", 1, 2, available=8, source=events, kind=EvidenceKindV1.EVENT))
            assert earlier.observation.content_digest != later.observation.content_digest
        with pytest.raises(EvidenceIntegrityErrorV1, match="READ_IDENTITY_CONFLICT"), owner.transaction():
            owner.publish(replace(original, content={"value": 8}))
        with pytest.raises(EvidenceIntegrityErrorV1, match="READ_IDENTITY_CONFLICT"), owner.transaction():
            owner.publish(_write("event1", 2, 3, available=9, source=events, kind=EvidenceKindV1.EVENT))
        assert owner.head().sequence == 7
        assert full_audit_v1(owner, owner.head(), {})["status"] == "MATCH"


def test_concurrent_identical_publishers_resolve_one_history(tmp_path):
    path = tmp_path / "source.db"
    with closing(_connect(path)) as db, EvidenceJournalV1(db, FEATURE_STREAM).transaction():
        pass
    barrier = Barrier(2, timeout=10)

    def write():
        with closing(sqlite3.connect(path)) as db:
            owner = EvidenceJournalV1(db, FEATURE_STREAM)
            barrier.wait()
            with owner.transaction():
                return owner.publish(_write("shared", 7, 1)).history_id

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(write) for _ in range(2)]
        assert len({future.result() for future in futures}) == 1
    with closing(_connect(path)) as db:
        assert EvidenceJournalV1(db, FEATURE_STREAM).head().sequence == 1


def test_bad_dependencies_and_duplicate_visible_final_roll_back_the_entire_batch(tmp_path):
    with closing(_connect(tmp_path / "feature.db")) as db:
        owner = EvidenceJournalV1(db, FEATURE_STREAM)
        with owner.transaction():
            leaf = owner.publish(_write("read", 7, 1))
            ref = leaf.reference("input")
            cut = owner.boundary(_time(2))
        bad = [
            ({"inputs": (EvidenceEdgeV1(replace(ref, record_id="bad"), _key()),)}, "DEPENDENCY_ID_FORMAT"),
            ({"inputs": (EvidenceEdgeV1(replace(ref, record_id="a" * 64), _key()),)}, "DEPENDENCY_MISSING"),
            ({"inputs": (EvidenceEdgeV1(replace(ref, expected_digest="a" * 64), _key()),)}, "DEPENDENCY_DIGEST"),
            ({"inputs": (EvidenceEdgeV1(ref, _key(chain="robinhood")),)}, "DEPENDENCY_SCOPE"),
            ({"inputs": (EvidenceEdgeV1(ref, _key(dataset="other")),)}, "DEPENDENCY_SCOPE"),
            ({"inputs": (EvidenceEdgeV1(replace(ref, role="wrong"), _key()),)}, "DEPENDENCY_ROLE"),
            ({"inputs": (EvidenceEdgeV1(ref, _key()),) * 2}, "DUPLICATE_DEPENDENCY_ROLE"),
            ({"cut": EvidenceBoundaryV1(_time(2), (EvidenceStreamPositionV1(FEATURE_STREAM, 0),))}, "DEPENDENCY_AFTER_PREFIX"),
            ({"cut": replace(cut, time=_time(0))}, "DEPENDENCY_AFTER_TIME"),
            ({"content": {"value": 8}}, "REDUCER_CONTENT"),
            ({"observed": _time(2)}, "REDUCER_OBSERVATION"),
        ]
        for changes, code in bad:
            with pytest.raises(EvidenceIntegrityErrorV1, match=code), owner.transaction():
                _project(owner, leaf, **changes)
            assert owner.head().sequence == 1
        with owner.transaction():
            first = _project(owner, leaf, final=True)
        with owner.transaction():
            assert _project(owner, leaf, final=True) == first
        with pytest.raises(EvidenceIntegrityErrorV1, match="FINAL_IDENTITY_CONFLICT"), owner.transaction():
            new_source = owner.publish(_write("new-read", 8, 2, source=_key(dataset="alternate")))
            _project(owner, new_source, identity="new-projection", final=True, content={"value": 8}, observed=_time(2))
        assert owner.head().sequence == 3
        assert full_audit_v1(owner, owner.head(), {})["status"] == "MATCH"


def test_cross_store_requires_durable_projection_and_independent_cut(tmp_path):
    with closing(_connect(tmp_path / "market.db")) as market_db, closing(_connect(tmp_path / "feature.db")) as feature_db:
        market = EvidenceJournalV1(market_db, MARKET_STREAM)
        feature = EvidenceJournalV1(feature_db, FEATURE_STREAM)
        projection = _publish_group(market)
        source = _key(fact="holder")
        output = replace(_write("component", 7, 1, source=source, kind=EvidenceKindV1.PROJECTION, available=4),
                         reducer="copy/v1", inputs=(
                             EvidenceEdgeV1(projection.reference("input"), projection.observation.source_key),
                         ), evaluated=market.boundary(_time(4)))
        with pytest.raises(EvidenceIntegrityErrorV1, match="DEPENDENCY_STORE_MISSING"), feature.transaction():
            feature.publish(output)
        with market.transaction():
            with pytest.raises(EvidenceIntegrityErrorV1, match="DEPENDENCY_UNCOMMITTED_STORE"), feature.transaction():
                feature.publish(output, journals={MARKET_STREAM: market})
        with feature.transaction():
            final = EvidenceFinalV1("plan", "holder", source, output.observed,
                                    output.schema.digest(output.content), _time(4))
            feature.publish(output, final=final, journals={MARKET_STREAM: market})
        assert full_audit_v1(feature, feature.head(), {MARKET_STREAM: market})["status"] == "MATCH"
        assert full_audit_v1(feature, feature.head(), {})["failure"]["code"] == "DEPENDENCY_STORE_MISSING"


def test_join_uses_oldest_leaf_and_delayed_position_cannot_supersede_unpositioned_head(tmp_path):
    with closing(_connect(tmp_path / "producer.db")) as db:
        owner = EvidenceJournalV1(db, FEATURE_STREAM)
        with owner.transaction():
            price = owner.publish(_write("slot10", 7, 1, source=_key(fact="price"), position=10))
            owner.publish(_write("unpositioned", 8, 30, source=price.observation.source_key))
            assert owner.publish(_write("delayed", 9, 20, available=31, source=price.observation.source_key,
                                        position=11)) is None
            volume = owner.publish(_write("later", 12, 45, source=_key(fact="volume")))
        source = _key(fact="join")
        values = {"price": 7, "volume": 12}
        with owner.transaction():
            write = EvidenceWriteV1(
                source, "join", EvidenceContentSchemaV1(EvidenceKindV1.PROJECTION, "join", 1, frozenset(values)),
                values, _time(45), _time(45), evaluated=owner.boundary(_time(45)), reducer="fields/v1",
                inputs=tuple(EvidenceEdgeV1(row.reference(row.observation.source_key.fact), row.observation.source_key)
                             for row in (price, volume)),
            )
            with pytest.raises(EvidenceIntegrityErrorV1, match="REDUCER_OBSERVATION"):
                owner.publish(write)
            stored = owner.publish(replace(write, observed=_time(1)))
            assert stored.available_at.time == _time(45)
        assert full_audit_v1(owner, owner.head(), {})["status"] == "MATCH"


def test_bridge_waits_for_cross_store_copy_after_restart(tmp_path):
    bridge_path = tmp_path / "bridge.db"
    with closing(_connect(tmp_path / "market.db")) as market_db, closing(_connect(tmp_path / "feature.db")) as feature_db:
        market = EvidenceJournalV1(market_db, MARKET_STREAM)
        feature = EvidenceJournalV1(feature_db, FEATURE_STREAM)
        _generated(market, PAGE_ROWS + 2)
        with market.transaction():
            leaf = market.publish(_write("dependency", 7, 1, available=50))
        journals = {MARKET_STREAM: market, FEATURE_STREAM: feature}
        with feature.transaction():
            _project(feature, leaf, final=True, cut=market.boundary(_time(50)), published=_time(50), journals=journals)
        with closing(_connect(bridge_path)) as db:
            bridge = EvidenceJournalV1(db, BRIDGE)
            assert bridge.intake_page(market, _time(49), market.head(), journals)["frontier"] == PAGE_ROWS
        with closing(_connect(bridge_path)) as db:
            bridge = EvidenceJournalV1(db, BRIDGE)
            assert bridge.intake_page(feature, _time(51), feature.head(), journals)["rows"] == 0
            assert bridge.outbox_page(0) == []
            assert bridge.state("reservation") is None
            assert bridge.intake_page(market, _time(51), market.head(), journals)["remaining"] == 0
            assert bridge.intake_page(feature, _time(51), feature.head(), journals)["remaining"] == 0
            assert len(bridge.outbox_page(0)) == 1
            assert full_audit_v1(bridge, bridge.head(), journals)["status"] == "MATCH"


def test_checkpoint_disk_accounting_excludes_comparison_artifacts(tmp_path):
    (tmp_path / "legacy.sqlite3").write_bytes(b" " * 813_793)
    baseline = _directory_bytes(tmp_path)
    with open_comparison_journal_v1(tmp_path / "legacy.sqlite3", FEATURE_STREAM) as journal:
        _publish_group(journal)
        reports = tmp_path / "reports"
        reports.mkdir()
        (reports / "provenance-comparison.json").write_bytes(b" " * 100_000)
        assert _directory_bytes(tmp_path) == baseline == 813_793
        assert sum(item.stat().st_size for item in tmp_path.rglob("*") if item.is_file()) > 864_659


def test_mutable_head_order_across_missing_positions_and_equal_reads(tmp_path):
    with closing(_connect(tmp_path / "source.db")) as db:
        owner = EvidenceJournalV1(db, MARKET_STREAM)
        with owner.transaction():
            owner.publish(_write("first", 1, 10, position=10))
            head = owner.publish(_write("next", 2, 30))
            assert owner.publish(_write("equal", 2, 40, position=11)) == head
            assert owner.publish(_write("older-positioned", 3, 20, available=41, position=12)) is None
            assert owner.publish(_write("older-unpositioned", 4, 35, available=42)) is None
            assert owner.publish(_write("lower-slot", 5, 43, position=10)) is None
            unpositioned = owner.publish(_write("later-unpositioned", 6, 44))
            assert unpositioned.predecessor_id == head.history_id
            assert owner.publish(_write("later-lower-slot", 7, 45, position=9)) is None
            latest = owner.publish(_write("later-positioned", 8, 45, position=11))
            assert latest.predecessor_id == unpositioned.history_id
            assert latest.observation.source_position == 11
            assert owner.publish(_write("same-time-lower-slot", 9, 45, position=10)) is None
        assert full_audit_v1(owner, owner.head(), {})["status"] == "MATCH"


def test_mutable_source_order_is_transitive_across_generated_reads():
    rng = random.Random(1977)
    with closing(sqlite3.connect(":memory:")) as db:
        owner = EvidenceJournalV1(db, MARKET_STREAM)
        for sequence in range(32):
            source = _key(dataset=f"source-{sequence}")
            slot_watermark, time_watermark = -1, -1
            accepted_ranks = []
            with owner.transaction():
                for index in range(24):
                    observed = max(0, index + rng.randrange(-4, 5))
                    slot = rng.choice((None, None, rng.randrange(20)))
                    effective_slot = slot_watermark if slot is None else slot
                    admissible = effective_slot >= slot_watermark and observed >= time_watermark
                    history = owner.publish(_write(str(index), index, observed, source=source,
                                                   available=index + 5, position=slot))
                    assert (history is not None) == admissible, (sequence, index, observed, slot)
                    if admissible:
                        rank = (effective_slot, observed, history.available_at.prefix[0].sequence)
                        assert all(earlier < rank for earlier in accepted_ranks)
                        accepted_ranks.append(rank)
                        slot_watermark, time_watermark = effective_slot, observed
        assert full_audit_v1(owner, owner.head(), {})["status"] == "MATCH"


def _generated(owner, count):
    rng = random.Random(1977)
    last_values = {}
    with owner.transaction():
        for index in range(count):
            scope = _key("solana" if index % 2 == 0 else "robinhood", dataset=f"source-{index % 5}")
            value = rng.randrange(4)
            result = owner.publish(_write(str(index), value, index, source=scope))
            if scope in last_values:
                old_value, old_id = last_values[scope]
                assert (old_value == value) == (old_id == result.history_id)
            last_values[scope] = (value, result.history_id)


def test_intake_defers_post_cut_rows_and_resumes_bounded_after_restart(tmp_path):
    source_path, bridge_path = tmp_path / "feature.db", tmp_path / "bridge.db"
    with closing(_connect(source_path)) as db, closing(_connect(bridge_path)) as consumer:
        source = EvidenceJournalV1(db, FEATURE_STREAM)
        bridge = EvidenceJournalV1(consumer, BRIDGE)
        _generated(source, 2 * PAGE_ROWS + 5)
        cut = source.head()
        report = bridge.intake_page(source, _time(4), cut, {FEATURE_STREAM: source})
        assert report == {"rows": 5, "scanned": PAGE_ROWS + 5, "frontier": 5, "remaining": cut.sequence - 5}
        assert bridge.state("reservation") is None
        assert bridge.at(2).payload()["status"] == "disposed"  # The other chain.
    with closing(_connect(source_path)) as db, closing(_connect(bridge_path)) as consumer:
        source = EvidenceJournalV1(db, FEATURE_STREAM)
        bridge = EvidenceJournalV1(consumer, BRIDGE)
        journals = {FEATURE_STREAM: source}
        assert bridge.intake_page(source, _time(3), cut, journals)["rows"] == 0
        assert bridge.intake_page(source, _time(100), cut, journals)["rows"] == PAGE_ROWS
        assert bridge.intake_page(source, _time(100), cut, journals)["rows"] == PAGE_ROWS
        assert bridge.intake_page(source, _time(100), cut, journals)["rows"] == 0
        assert full_audit_v1(bridge, bridge.head(), journals)["status"] == "MATCH"
        proof = checkpoint_v1(bridge, bridge, bridge.head(), journals)
        assert proof["status"] == "PENDING"
        assert checkpoint_v1(bridge, bridge, bridge.head(), journals)["status"] == "MATCH"
        with bridge.transaction():
            bridge.save("intake:feature", {})
        assert checkpoint_v1(bridge, bridge, bridge.head(), journals)["failure"]["code"] == "PROOF_INTAKE_CURSOR"


@pytest.mark.parametrize("fault", [None, "body", "gap", "rollback"])
def test_bounded_prefix_after_restart_matches_full_audit_on_generated_data(tmp_path, fault):
    producer = tmp_path / "producer.db"
    proof = tmp_path / "proof.db"
    with closing(_connect(producer)) as db, closing(_connect(proof)) as proof_db:
        owner = EvidenceJournalV1(db, FEATURE_STREAM)
        bridge = EvidenceJournalV1(proof_db, BRIDGE)
        _generated(owner, 5 * PAGE_ROWS + 5)
        cut = owner.head()
        first = checkpoint_v1(bridge, owner, cut, {})
        assert (first["rows"], first["pages"], first["status"]) == (PAGE_ROWS * PAGE_LIMIT, PAGE_LIMIT, "PENDING")
        if fault == "body":
            db.execute("UPDATE ep_v1_entry SET body='{}' WHERE sequence=?", (3 * PAGE_ROWS + 1,))
        elif fault == "gap":
            db.execute("DELETE FROM ep_v1_entry WHERE sequence=?", (3 * PAGE_ROWS + 1,))
        elif fault == "rollback":
            old = owner.at(cut.sequence - 4)
            db.execute("DELETE FROM ep_v1_entry WHERE sequence>?", (old.sequence,))
            owner.save("head", asdict(EvidenceHeadV1(old.sequence, old.digest)))
        db.commit()
    with closing(_connect(producer)) as db, closing(_connect(proof)) as proof_db:
        owner = EvidenceJournalV1(db, FEATURE_STREAM)
        bridge = EvidenceJournalV1(proof_db, BRIDGE)
        if fault == "rollback":
            assert checkpoint_v1(bridge, owner, owner.head(), {})["failure"]["code"] == "PROOF_HEAD_ROLLBACK"
            assert full_audit_v1(owner, cut, {})["status"] == "FAILED"
            return
        result = checkpoint_v1(bridge, owner, cut, {})
        assert result["rows"] <= PAGE_ROWS * PAGE_LIMIT and result["pages"] <= PAGE_LIMIT
        if result["status"] == "PENDING":
            assert result["head"]["sequence"] == PAGE_ROWS * PAGE_LIMIT * 2
            result = checkpoint_v1(bridge, owner, cut, {})
        audit = full_audit_v1(owner, cut, {})
        assert {key: result[key] for key in ("head", "status", "failure", "issues")} == {
            key: audit[key] for key in ("head", "status", "failure", "issues")
        }
        assert result["status"] == ("MATCH" if fault is None else "FAILED")
        if fault is None:
            db.execute("UPDATE ep_v1_entry SET body='{}' WHERE sequence=1")
            db.commit()
            assert checkpoint_v1(bridge, owner, cut, {})["status"] == "MATCH"
            assert full_audit_v1(owner, cut, {})["status"] == "FAILED"


def test_prefix_rejects_a_second_accepted_equal_state(tmp_path):
    with closing(_connect(tmp_path / "source.sqlite3")) as db, closing(_connect(tmp_path / "proof.sqlite3")) as proof_db:
        source = EvidenceJournalV1(db, FEATURE_STREAM)
        proof = EvidenceJournalV1(proof_db, BRIDGE)
        with source.transaction():
            original = source.publish(_write("first", 7, 1))
        assert checkpoint_v1(proof, source, source.head(), {})["status"] == "MATCH"
        same_content = _write("second", 7, 2)
        with source.transaction():
            draft = {"sample": same_content.sample(), "published": asdict(same_content.published), "evaluated": None}
            result, read_id, body, history = source._prepare(draft, source.head().sequence + 1, {})
            assert result == "equal" and body["accepted"] == original.history_id
            identity = history.history_id
            source._append("history", identity, {**body, "result": "accepted", "accepted": identity},
                           source_key=same_content.source.source_key, read_id=read_id)
        for report in (checkpoint_v1(proof, source, source.head(), {}), full_audit_v1(source, source.head(), {})):
            assert report["status"] == "FAILED"
            assert report["failure"] == {"id": identity, "code": "SOURCE_CONTINUITY"}


def test_comparison_hooks_publish_beside_unchanged_legacy_and_record_missing_lineage(tmp_path, monkeypatch):
    monkeypatch.delenv(COMPARISON_ENV, raising=False)
    monkeypatch.setenv("M3M3_SHADOW_ONLY", "1")
    market_path = tmp_path / "market.db"
    with closing(open_shadow_v1(market_path)) as market:
        for second, name, endpoint in (
            (0, "gmgn_v1_sol_discovery.json", "GMGN:market/trenches"),
            (30, "gmgn_v1_sol_token_info.json", "GMGN:token/info"),
        ):
            append_shadow_observation(market, normalize_gmgn_payload_v1(
                json.loads((FIXTURES / name).read_text(encoding="utf-8")),
                chain="sol", captured_at_utc=_time(second).at_utc, ingested_at_utc=_time(second).at_utc,
                endpoint=endpoint,
            ))
        market.commit()
        assert materialize_cycle(market).persisted == 1
        before = tuple(tuple(row) for row in market.execute("SELECT * FROM fused_v1_snapshots"))
        assert not market.execute("SELECT 1 FROM sqlite_master WHERE name='ep_v1_entry'").fetchone()
        monkeypatch.setenv(COMPARISON_ENV, "1")
        assert materialize_cycle(market).persisted == 0
        assert tuple(tuple(row) for row in market.execute("SELECT * FROM fused_v1_snapshots")) == before
        assert not market.execute("SELECT 1 FROM sqlite_master WHERE name='ep_v1_entry'").fetchone()
        with open_comparison_journal_v1(market_path, MARKET_STREAM, readonly=True) as owner:
            assert owner.head().sequence > 0

    with (
        FeatureEvidenceStoreV1(tmp_path / "feature.db") as feature,
        SignalSourceHistoryStoreV1(tmp_path / "legacy.db") as legacy,
        DecisionIntakeBridgeStateStoreV1(tmp_path / "bridge.db", policy_digest="p", risk_seed_digest="r") as bridge,
    ):
        acquirer = LiveFeatureEvidenceAcquirerV1(
            evidence_store=feature, source_history_store=legacy, clock=lambda: _time(4).at_utc,
        )
        activity = AcquiredComponentV1(
            {"value": 7}, {"value": 7}, "PARTIAL", 0.7, "fixture", "fixture", observed_at_utc=_time(1).at_utc,
            provenance=AcquiredProvenanceV1("copy/v1", (("input", _write("capture", 7, 1)),)),
        )
        unproven = replace(activity, provenance=None)
        candidate = EvidenceCandidateV1("solana", "mainnet", "MintAbC", _time(1).at_utc, "fused", "digest", {})
        rows = acquirer.acquire_candidate(candidate, component_inputs={"activity": activity, "holder": unproven})
        assert {row.component_name for row in rows if row.availability == "PARTIAL"} == {"activity", "holder"}
        with open_comparison_journal_v1(feature.path, FEATURE_STREAM, readonly=True) as journal:
            assert journal.head().sequence == 3
        assert legacy.latest_at_or_before(
            component="activity", chain="solana", network="mainnet", token_address="MintAbC",
            evaluated_at_utc=_time(4).at_utc,
        ) is not None
        report = compare_campaign_v1(feature, market_path, {"solana": SimpleNamespace(state=bridge)},
                                     lambda: datetime.now(timezone.utc).isoformat())
        assert report["mode"] == "COMPARISON"
        assert report["bridge"]["solana"]["proofs"]["feature"]["first_issue"]["code"] == "FEATURE_LINEAGE_UNAVAILABLE"
        with open_comparison_journal_v1(bridge.path, BRIDGE, readonly=True) as shadow:
            assert any(trigger["source_id"] == canonical_digest([rows[0].acquisition_id, "activity"])
                       for _, trigger in shadow.outbox_page(0))
        assert bridge.ordered_triggers() == ()
