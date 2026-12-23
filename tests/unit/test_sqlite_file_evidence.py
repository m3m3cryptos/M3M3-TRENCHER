from contextlib import closing
import hashlib
from pathlib import Path
import sqlite3
import subprocess
import sys

from m3m3.campaign import prospective_evidence_capture_v1 as capture
from m3m3.storage.sqlite_file_evidence import file_fingerprint, sqlite_header_and_size


def test_physical_evidence_preserves_the_active_sqlite_writer_lock(tmp_path: Path) -> None:
    path = tmp_path / "market.sqlite3"
    with closing(sqlite3.connect(path)) as setup:
        setup.execute("CREATE TABLE market (price INTEGER)")
    # Read the reference bytes before opening the connection under test.
    expected = path.read_bytes()
    stat = path.stat()
    with closing(sqlite3.connect(path)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        assert sqlite_header_and_size(path) == (expected[:100], len(expected))
        assert file_fingerprint(path) == {
            "path": str(path), "size_bytes": len(expected), "mtime_ns": stat.st_mtime_ns,
            "sha256": hashlib.sha256(expected).hexdigest(),
        }
        contender = """
import sqlite3
import sys

db = sqlite3.connect(sys.argv[1], timeout=0)
try:
    db.execute("BEGIN IMMEDIATE")
except sqlite3.OperationalError as error:
    print(error.sqlite_errorname)
finally:
    db.close()
"""
        result = subprocess.check_output([sys.executable, "-c", contender, str(path)], text=True)
        assert result.strip() == "SQLITE_BUSY"


def test_capture_can_fingerprint_a_store_when_the_last_writer_removes_the_wal(tmp_path, monkeypatch):
    path = tmp_path / "market.sqlite3"
    wal = Path(f"{path}-wal")
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE market (price INTEGER)")
        assert wal.is_file()

        def fingerprint(candidate):
            if candidate == wal:
                db.close()
                assert not wal.exists()
            return file_fingerprint(candidate)

        monkeypatch.setattr(capture, "file_fingerprint", fingerprint)
        result = capture._sqlite_fingerprint(path)
        assert result["database"]["path"] == str(path)
        assert result["wal"] is None
