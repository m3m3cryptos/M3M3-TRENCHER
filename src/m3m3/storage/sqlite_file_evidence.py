"""Physical file evidence for SQLite stores that may have open connections."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any


def _inspect(path: Path, operation: str) -> dict[str, Any]:
    with path.open("rb") as stream:
        stat = os.fstat(stream.fileno())
        if operation == "header":
            return {"size_bytes": stat.st_size, "header": stream.read(100).hex()}
        return {
            "path": str(path), "size_bytes": stat.st_size, "mtime_ns": stat.st_mtime_ns,
            "sha256": hashlib.file_digest(stream, "sha256").hexdigest(),
        }


def _inspect_without_unlocking(path: Path, operation: str) -> dict[str, Any]:
    if os.name != "posix":
        return _inspect(path, operation)
    # Closing a raw descriptor on POSIX drops this process's SQLite locks on
    # the same inode. A separate interpreter can read and close it safely.
    output = subprocess.check_output([sys.executable, "-I", __file__, operation, str(path)])
    result = json.loads(output)
    if "errno" in result:
        raise OSError(result["errno"], result["message"], str(path))
    return result


def file_fingerprint(path: Path) -> dict[str, Any]:
    return _inspect_without_unlocking(path, "fingerprint")


def sqlite_header_and_size(path: Path) -> tuple[bytes, int]:
    result = _inspect_without_unlocking(path, "header")
    return bytes.fromhex(result["header"]), result["size_bytes"]


if __name__ == "__main__":
    operation, filename = sys.argv[1:]
    try:
        result = _inspect(Path(filename), operation)
    except OSError as error:
        result = {"errno": error.errno, "message": error.strerror}
    print(json.dumps(result))
