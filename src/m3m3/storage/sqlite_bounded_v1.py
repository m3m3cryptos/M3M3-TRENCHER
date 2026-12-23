"""Bounded SQL parameter lists for variable-length ``IN (...)`` lookups.

SQLite rejects a statement that binds more than ``SQLITE_LIMIT_VARIABLE_NUMBER``
parameters (32766 on current builds, 999 on builds before 3.32) with
``sqlite3.OperationalError: too many SQL variables``.  Any lookup whose key
collection grows with run length or corpus size must therefore be split into
fixed-size statements.  This module only splits sequences; it opens no
connection, starts no transaction and never reorders its input, so callers keep
full control of determinism and of the connection that executes the chunks.
"""
from __future__ import annotations

from typing import Iterator, Sequence, TypeVar

#: Conservative per-statement bind budget, far below every SQLite default
#: (including the pre-3.32 limit of 999) and leaving room for extra parameters.
SQLITE_IN_CHUNK_SIZE_V1 = 500

_T = TypeVar("_T")


def bounded_chunks_v1(
    values: Sequence[_T], size: int | None = None,
) -> Iterator[tuple[_T, ...]]:
    """Yield consecutive tuples of at most ``size`` items, preserving order.

    ``size`` defaults to :data:`SQLITE_IN_CHUNK_SIZE_V1`, read at call time.

    Empty input yields nothing.  Callers that need a canonical result must pass
    an already sorted sequence; the chunk boundaries are then a pure function of
    the input and ``size``.
    """
    if size is None:
        size = SQLITE_IN_CHUNK_SIZE_V1
    if type(size) is not int or size < 1:
        raise ValueError("chunk size must be a positive integer")
    items = tuple(values)
    for start in range(0, len(items), size):
        yield items[start:start + size]


def placeholders_v1(count: int) -> str:
    """Return ``?,?,...`` for ``count`` parameters (``count`` must be positive)."""
    if type(count) is not int or count < 1:
        raise ValueError("placeholder count must be a positive integer")
    return ",".join("?" * count)


__all__ = ["SQLITE_IN_CHUNK_SIZE_V1", "bounded_chunks_v1", "placeholders_v1"]
