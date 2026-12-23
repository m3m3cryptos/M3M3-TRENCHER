"""E2 item 4: skip ``PRAGMA integrity_check`` at open only after a verified clean close."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import sqlite3

import pytest

from m3m3.decision.shadow_decision_runtime_contract_v1 import ShadowDecisionRuntimePolicyV1
from m3m3.decision.signal_contract_v1 import canonical_digest
import m3m3.storage.decision_intake_bridge_state_v1 as bridge_state_module
import m3m3.storage.shadow_decision_runtime_state_v1 as runtime_state_module
from m3m3.storage.decision_intake_bridge_state_v1 import (
    DecisionIntakeBridgeStateErrorV1,
    DecisionIntakeBridgeStateStoreV1,
)
from m3m3.storage.shadow_decision_runtime_state_v1 import ShadowDecisionRuntimeStateStoreV1
from m3m3.storage.sqlite_clean_close_marker_v1 import (
    CLEAN_CLOSE_MARKER_SCHEMA_V1,
    clean_close_marker_path_v1,
)

from test_shadow_decision_runtime_v1 import T3, TOKEN_A, _populate, _runtime, _trigger
from test_durable_decision_intake_bridge_v1 import _bridge, _create_sources, _risk_seed
from m3m3.storage.signal_source_history_v1 import SignalSourceHistoryStoreV1


class _SpyConnection:
    """sqlite3.Connection is a C type; record statements through a delegating proxy."""

    def __init__(self, connection, log):
        object.__setattr__(self, "_inner", connection)
        object.__setattr__(self, "_log", log)

    def execute(self, sql, *args):
        self._log.append(sql)
        return self._inner.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def __setattr__(self, name, value):
        setattr(self._inner, name, value)


class _SqliteSpy:
    def __init__(self, log):
        self._log = log

    def connect(self, *args, **kwargs):
        return _SpyConnection(sqlite3.connect(*args, **kwargs), self._log)

    def __getattr__(self, name):
        return getattr(sqlite3, name)


def _bridge_store(path):
    return DecisionIntakeBridgeStateStoreV1(path, policy_digest="p", risk_seed_digest="r")


def _runtime_store(path):
    return ShadowDecisionRuntimeStateStoreV1(
        path, policy_fingerprint=canonical_digest({"test": "clean-close"}),
        runtime_policy=ShadowDecisionRuntimePolicyV1(),
    )


KINDS = {
    "bridge": (_bridge_store, bridge_state_module),
    "runtime": (_runtime_store, runtime_state_module),
}


@pytest.fixture(params=sorted(KINDS))
def kind(request):
    return KINDS[request.param]


def _open_spied(kind, path, monkeypatch):
    factory, module = kind
    log: list[str] = []
    monkeypatch.setattr(module, "sqlite3", _SqliteSpy(log))
    try:
        store = factory(path)
    finally:
        monkeypatch.setattr(module, "sqlite3", sqlite3)
    return store, any("integrity_check" in sql for sql in log)


def _clean_closed(kind, path):
    factory, _ = kind
    store = factory(path)
    assert store.integrity_check_mode == "FULL"
    store.close_clean()
    assert clean_close_marker_path_v1(path).is_file()


def test_clean_close_reopen_skips_the_check_and_consumes_the_marker(tmp_path, monkeypatch, kind):
    path = tmp_path / "state.sqlite3"
    _clean_closed(kind, path)
    marker = json.loads(clean_close_marker_path_v1(path).read_text(encoding="utf-8"))
    assert marker["schema_version"] == CLEAN_CLOSE_MARKER_SCHEMA_V1
    assert marker["db_size_bytes"] == path.stat().st_size
    assert marker["db_mtime_ns"] == path.stat().st_mtime_ns
    assert len(marker["header_sha256"]) == 32 and marker["closed_at_utc"].endswith("Z")
    assert not path.with_name(path.name + "-wal").exists() or \
        path.with_name(path.name + "-wal").stat().st_size == 0
    store, ran_check = _open_spied(kind, path, monkeypatch)
    try:
        assert ran_check is False
        assert store.integrity_check_mode == "SKIPPED_CLEAN_CLOSE"
        assert not clean_close_marker_path_v1(path).exists(), "marker consumed at open"
    finally:
        store.close()


def test_first_open_and_plain_close_run_the_full_check(tmp_path, monkeypatch, kind):
    path = tmp_path / "state.sqlite3"
    store, ran_check = _open_spied(kind, path, monkeypatch)
    assert ran_check is True and store.integrity_check_mode == "FULL"
    store.close()  # plain close never marks (exception / unknown paths)
    assert not clean_close_marker_path_v1(path).exists()
    store, ran_check = _open_spied(kind, path, monkeypatch)
    assert ran_check is True and store.integrity_check_mode == "FULL"
    store.close()


def test_a_marker_never_survives_two_opens(tmp_path, monkeypatch, kind):
    """Skip once, then crash: the next open must run the full check."""
    path = tmp_path / "state.sqlite3"
    _clean_closed(kind, path)
    store, ran_check = _open_spied(kind, path, monkeypatch)
    assert ran_check is False
    # Simulate a crash: the connection is abandoned, no clean close happens.
    store._connection.execute("CREATE TABLE IF NOT EXISTS crash_probe(x)")
    store._connection.execute("INSERT INTO crash_probe VALUES(1)")
    again, ran_check = _open_spied(kind, path, monkeypatch)
    assert ran_check is True and again.integrity_check_mode == "FULL"
    again.close()
    store._connection.close()


@pytest.mark.parametrize("tamper", ["append_byte", "touch_mtime"])
def test_tampered_database_after_clean_close_runs_the_full_check(tmp_path, monkeypatch, kind, tamper):
    path = tmp_path / "state.sqlite3"
    _clean_closed(kind, path)
    if tamper == "append_byte":
        with path.open("ab") as stream:
            stream.write(b"\x00")
    else:
        stat = path.stat()
        os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 5_000_000_000))
    try:
        store, ran_check = _open_spied(kind, path, monkeypatch)
    except (sqlite3.DatabaseError, DecisionIntakeBridgeStateErrorV1, RuntimeError):
        # A rejected file is fine; what matters is that it was not trusted.
        assert not clean_close_marker_path_v1(path).exists()
        return
    assert ran_check is True and store.integrity_check_mode == "FULL"
    assert not clean_close_marker_path_v1(path).exists()
    store.close()


def test_header_digest_mismatch_runs_the_full_check(tmp_path, monkeypatch, kind):
    path = tmp_path / "state.sqlite3"
    _clean_closed(kind, path)
    stat = path.stat()
    data = bytearray(path.read_bytes())
    data[28] ^= 0x01  # SQLite "database size in pages" field, inside the first 100 bytes
    path.write_bytes(bytes(data))
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))  # size + mtime restored
    try:
        store, ran_check = _open_spied(kind, path, monkeypatch)
    except (sqlite3.DatabaseError, DecisionIntakeBridgeStateErrorV1, RuntimeError):
        return
    assert ran_check is True and store.integrity_check_mode == "FULL"
    store.close()


def test_pending_wal_runs_the_full_check(tmp_path, monkeypatch, kind):
    path = tmp_path / "state.sqlite3"
    _clean_closed(kind, path)
    wal = path.with_name(path.name + "-wal")
    wal.write_bytes(b"\x00" * 64)
    try:
        store, ran_check = _open_spied(kind, path, monkeypatch)
    except (sqlite3.DatabaseError, DecisionIntakeBridgeStateErrorV1, RuntimeError):
        return
    assert ran_check is True and store.integrity_check_mode == "FULL"
    store.close()


@pytest.mark.parametrize("content", [b"{not json", b"[]", b'{"schema_version":"other"}', b""])
def test_unusable_marker_runs_the_full_check_and_is_removed(tmp_path, monkeypatch, kind, content):
    path = tmp_path / "state.sqlite3"
    _clean_closed(kind, path)
    clean_close_marker_path_v1(path).write_bytes(content)
    store, ran_check = _open_spied(kind, path, monkeypatch)
    try:
        assert ran_check is True and store.integrity_check_mode == "FULL"
        assert not clean_close_marker_path_v1(path).exists()
    finally:
        store.close()


def test_marker_for_a_different_schema_version_is_not_trusted(tmp_path, monkeypatch, kind):
    path = tmp_path / "state.sqlite3"
    _clean_closed(kind, path)
    marker_path = clean_close_marker_path_v1(path)
    document = json.loads(marker_path.read_text(encoding="utf-8"))
    document["db_schema_version"] = "someone-else/v9"
    marker_path.write_text(json.dumps(document), encoding="utf-8")
    store, ran_check = _open_spied(kind, path, monkeypatch)
    assert ran_check is True
    store.close()


def test_a_preserved_mtime_copy_in_another_directory_is_checked_fully(tmp_path, monkeypatch, kind):
    """Offline replay uses shutil.copy2/copytree (mtime preserved); the marker is path-bound."""
    path = tmp_path / "a" / "state.sqlite3"
    path.parent.mkdir()
    _clean_closed(kind, path)
    copy_dir = tmp_path / "b"
    shutil.copytree(path.parent, copy_dir)  # copies the sidecar marker too, like copytree in replay
    copy = copy_dir / path.name
    assert copy.stat().st_mtime_ns == path.stat().st_mtime_ns
    assert clean_close_marker_path_v1(copy).is_file()
    store, ran_check = _open_spied(kind, copy, monkeypatch)
    assert ran_check is True and store.integrity_check_mode == "FULL"
    store.close()
    # The original is untouched and still trusted.
    original, ran_check = _open_spied(kind, path, monkeypatch)
    assert ran_check is False
    original.close()


def test_marker_that_cannot_be_deleted_falls_back_to_the_full_check(tmp_path, monkeypatch, kind):
    path = tmp_path / "state.sqlite3"
    _clean_closed(kind, path)
    real_unlink = Path.unlink

    def refuse(self, *args, **kwargs):
        if self.name.endswith(".clean-close.json"):
            raise PermissionError(13, "denied")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", refuse)
    store, ran_check = _open_spied(kind, path, monkeypatch)
    monkeypatch.setattr(Path, "unlink", real_unlink)
    try:
        assert ran_check is True and store.integrity_check_mode == "FULL"
    finally:
        store.close()


def test_busy_checkpoint_writes_no_marker(tmp_path, kind):
    factory, _ = kind
    path = tmp_path / "state.sqlite3"
    store = factory(path)
    reader = sqlite3.connect(path)
    reader.execute("BEGIN")
    reader.execute("SELECT count(*) FROM sqlite_master").fetchall()
    store._connection.execute("CREATE TABLE IF NOT EXISTS busy_probe(x)")
    store._connection.execute("INSERT INTO busy_probe VALUES(1)")
    store.close_clean()  # reader pins the WAL: TRUNCATE cannot complete
    wal = path.with_name(path.name + "-wal")
    assert wal.exists() and wal.stat().st_size > 0, "reader must have pinned the WAL"
    assert not clean_close_marker_path_v1(path).exists()
    reader.close()


def test_real_corruption_after_clean_close_is_still_rejected(tmp_path, monkeypatch, kind):
    path = tmp_path / "state.sqlite3"
    _clean_closed(kind, path)
    data = bytearray(path.read_bytes())
    for offset in range(4096, min(len(data), 4096 * 3)):
        data[offset] ^= 0xFF
    path.write_bytes(bytes(data))  # mtime changes: the marker no longer matches
    with pytest.raises((sqlite3.DatabaseError, DecisionIntakeBridgeStateErrorV1, RuntimeError)):
        store, _ = _open_spied(kind, path, monkeypatch)
        store.close()


# --- wiring: only normal (exception-free) shutdowns mark ----------------------

def test_bridge_context_exit_marks_only_without_an_exception(tmp_path):
    paths = _create_sources(tmp_path / "sources")
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as bridge:
        state_db = bridge.paths.state_db
    assert clean_close_marker_path_v1(state_db).is_file()
    with pytest.raises(RuntimeError):
        with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as bridge:
            assert bridge.state.integrity_check_mode == "SKIPPED_CLEAN_CLOSE"
            assert not clean_close_marker_path_v1(state_db).exists()
            raise RuntimeError("boom")
    assert not clean_close_marker_path_v1(state_db).exists()
    with _bridge(tmp_path / "bridge", paths, risk_seed=_risk_seed()) as bridge:
        assert bridge.state.integrity_check_mode == "FULL"


def test_runtime_context_exit_marks_only_without_an_exception(tmp_path):
    history = SignalSourceHistoryStoreV1(tmp_path / "history.sqlite3")
    _populate(history, TOKEN_A)
    root = tmp_path / "runtime"
    try:
        with _runtime(root, history) as runtime:
            runtime.admit(_trigger(order=1, identity="clean-close-1"))
            runtime.process_cycle(now_utc=T3)
            state_db = runtime.paths.state_db
        assert clean_close_marker_path_v1(state_db).is_file()
        with pytest.raises(RuntimeError):
            with _runtime(root, history) as runtime:
                assert runtime.state.integrity_check_mode == "SKIPPED_CLEAN_CLOSE"
                raise RuntimeError("boom")
        assert not clean_close_marker_path_v1(state_db).exists()
        with _runtime(root, history) as runtime:
            assert runtime.state.integrity_check_mode == "FULL"
    finally:
        history.close()
