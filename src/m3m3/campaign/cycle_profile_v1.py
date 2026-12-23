"""Bounded, exception-safe cycle profile for the prospective campaign manager.

The manager runs every stage sequentially in one thread and the cost of a
cycle used to be invisible.  This module records, per manager cycle and per
checkpoint, how long each stage took and what the queues and resources looked
like, into ``reports/cycle-profile.jsonl`` under the campaign root.

Design rules (all pinned by tests):

* **Observation only.**  Nothing here changes what a stage does, reads or
  writes in a campaign database.  The profiler opens no SQLite connection and
  only ``stat``s ``*-wal`` files.  It is not part of the campaign contract and
  of no digest; ledger contents are byte-identical with and without it.
* **Exception safe.**  A failure inside the profiler is counted and swallowed.
  An exception raised by the *profiled stage* always propagates unchanged:
  every context manager here returns ``False`` from ``__exit__``.
* **Bounded.**  One compact line per record, a hard line cap, and a file cap
  with one rotation (current plus one rotated file).  Per-decision memory is a
  fixed-size ring buffer.  No value that needs a full-table scan is collected.
* **O(1) in run length.**  Everything sampled per cycle is a constant number of
  ``stat``/``psutil``/in-memory reads.
"""
from __future__ import annotations

import math
import os
import shutil
import threading
import time
from collections import deque
from contextlib import AbstractContextManager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

import json

from m3m3.core.atomic_replace_v1 import replace_with_retry

CYCLE_PROFILE_SCHEMA_V1 = "m3m3-cycle-profile/v1"
CYCLE_PROFILE_FILENAME = "cycle-profile.jsonl"
DEFAULT_MAX_FILE_BYTES = 20 * 1024 * 1024
MINIMUM_MAX_FILE_BYTES = 1024
MAXIMUM_LINE_BYTES = 16 * 1024
DEFAULT_RING_SIZE = 2048
# Process-level switches.  They are deliberately environment knobs and not
# CampaignPolicyV1 fields: they are not part of the campaign contract digest.
ENV_DISABLE = "M3M3_CYCLE_PROFILE_DISABLED"
ENV_MAX_BYTES = "M3M3_CYCLE_PROFILE_MAX_BYTES"

_MAX_DEPTH = 6
_MAX_ITEMS = 96
_MAX_TEXT = 160


def _wall_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _clean(value: Any, depth: int = 0) -> Any:
    """Reduce ``value`` to bounded, finite, JSON-safe data."""
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return round(value, 6) if math.isfinite(value) else None
    if isinstance(value, str):
        return value if len(value) <= _MAX_TEXT else value[:_MAX_TEXT]
    if depth >= _MAX_DEPTH:
        return None
    if isinstance(value, Mapping):
        return {
            str(key)[:_MAX_TEXT]: _clean(item, depth + 1)
            for key, item in list(value.items())[:_MAX_ITEMS]
        }
    if isinstance(value, (list, tuple, set, frozenset, deque)):
        return [_clean(item, depth + 1) for item in list(value)[:_MAX_ITEMS]]
    return None


def percentile(sorted_values: list[float], quantile: float) -> float:
    """Nearest-rank percentile of an ascending list (``0.0`` when empty)."""
    if not sorted_values:
        return 0.0
    rank = max(1, math.ceil(quantile * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def summarize_values(values: Iterable[float], *, count: int | None = None,
                     maximum: float | None = None) -> dict[str, Any]:
    """``count``/``p50``/``p95``/``max`` of ``values`` (rounded, finite only)."""
    ordered = sorted(
        float(item) for item in values
        if isinstance(item, (int, float)) and not isinstance(item, bool)
        and math.isfinite(item)
    )
    total = len(ordered) if count is None else int(count)
    top = ordered[-1] if ordered else 0.0
    if maximum is not None and math.isfinite(maximum):
        top = max(top, float(maximum))
    return {
        "count": total,
        "p50": round(percentile(ordered, 0.50), 4),
        "p95": round(percentile(ordered, 0.95), 4),
        "max": round(top, 4),
    }


class BoundedJsonlFileV1:
    """Append-only JSONL file with a size cap and a single rotated sibling.

    The size is read with ``stat`` on every append, so an externally truncated
    or rotated file is handled and nothing is held open between writes (which
    matters for Windows readers).  When the next line would exceed
    ``max_bytes`` the current file replaces ``<name>.1`` through
    ``replace_with_retry`` and a fresh file starts.  If the rotation itself
    fails the line is dropped, so the cap holds even then.
    """

    def __init__(self, path: Path, *, max_bytes: int = DEFAULT_MAX_FILE_BYTES) -> None:
        if type(max_bytes) is not int or max_bytes < MINIMUM_MAX_FILE_BYTES:
            raise ValueError("max_bytes must be an integer of at least 1024")
        self.path = Path(path)
        self.rotated_path = self.path.with_name(self.path.name + ".1")
        self.max_bytes = max_bytes
        self.rotations = 0
        self.dropped = 0

    def _size(self) -> int:
        try:
            return self.path.stat().st_size
        except FileNotFoundError:
            return 0

    def append_line(self, line: str) -> bool:
        data = (line + "\n").encode("utf-8")
        if len(data) > self.max_bytes:
            self.dropped += 1
            return False
        if self._size() + len(data) > self.max_bytes:
            try:
                replace_with_retry(self.path, self.rotated_path)
                self.rotations += 1
            except OSError:
                self.dropped += 1
                return False
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("ab") as stream:
            stream.write(data)
        return True


class StageLapV1:
    """Sequential lap timer made of plain ``perf_counter`` arithmetic.

    ``mark(name)`` stores the time since the previous mark.  It cannot raise,
    which lets hot code call it without a guard and without re-indenting.
    """

    __slots__ = ("_clock", "_last", "_started", "seconds")

    def __init__(self, clock: Callable[[], float] = time.perf_counter) -> None:
        self._clock = clock
        self._started = self._last = clock()
        self.seconds: dict[str, float] = {}

    def mark(self, name: str) -> None:
        now = self._clock()
        self.seconds[name] = self.seconds.get(name, 0.0) + (now - self._last)
        self._last = now

    def add(self, name: str, seconds: float) -> None:
        """Account time measured by the caller (does not move the lap)."""
        self.seconds[name] = self.seconds.get(name, 0.0) + seconds

    def total(self) -> float:
        return self._clock() - self._started

    def snapshot(self) -> dict[str, float]:
        return {key: round(value, 6) for key, value in self.seconds.items()}


class DecisionTimingRecorderV1:
    """Per-decision latency samples kept in bounded ring buffers.

    The runtime calls :meth:`record_decision` once a decision is linked to the
    ledger and :meth:`drain` once per cycle (the aggregate goes into the
    runtime telemetry and the cycle profile).  Nothing here is written to the
    ledger.  Memory is ``len(SERIES) * ring_size`` floats; ``count`` and
    ``max`` stay exact even when the ring has wrapped (``sampled`` is true then
    and the percentiles describe the newest ``ring_size`` samples).

    Series, all in seconds and all computed from timestamps the runtime
    already holds (no extra database read):

    ``event_to_receipt``
        trigger ``evaluated_at_utc`` (the source event time when the source
        was on time, otherwise the intake boundary) to the runtime
        ``first_seen_at_utc`` (item admission time).
    ``receipt_to_decision``
        ``first_seen_at_utc`` to the ledger entry ``created_at_utc``.
    ``event_to_decision``
        trigger ``evaluated_at_utc`` to the ledger ``created_at_utc``.
    ``receipt_to_commit_wall``
        ``first_seen_at_utc`` to the wall clock at the ledger link commit
        (ledger ``created_at_utc`` is the cycle boundary, so this one also
        sees the queueing inside a cycle).
    ``evidence_age_newest`` / ``evidence_age_oldest``
        decision time T (trigger ``evaluated_at_utc``) minus the newest and
        oldest ``observed_at_utc`` among the materialised source components.
    """

    SERIES = (
        "event_to_receipt", "receipt_to_decision", "event_to_decision",
        "receipt_to_commit_wall", "evidence_age_newest", "evidence_age_oldest",
    )

    def __init__(self, ring_size: int = DEFAULT_RING_SIZE) -> None:
        if type(ring_size) is not int or ring_size < 1:
            raise ValueError("ring_size must be a positive integer")
        self.ring_size = ring_size
        self.errors = 0
        self._lock = threading.Lock()
        self._reset_locked()

    def _reset_locked(self) -> None:
        self._rings: dict[str, deque[float]] = {
            name: deque(maxlen=self.ring_size) for name in self.SERIES
        }
        self._counts = {name: 0 for name in self.SERIES}
        self._maxima = {name: 0.0 for name in self.SERIES}

    def observe(self, series: str, seconds: float) -> None:
        try:
            if not math.isfinite(seconds):
                return
            with self._lock:
                self._rings[series].append(float(seconds))
                self._counts[series] += 1
                if seconds > self._maxima[series]:
                    self._maxima[series] = float(seconds)
        except Exception:  # noqa: BLE001 - the recorder must never fail a decision
            self.errors += 1

    def record_decision(
        self, *, parse: Callable[[str], datetime], evaluated_at_utc: str,
        first_seen_at_utc: str, ledger_created_at_utc: str,
        committed_at_utc: str | None = None,
        evidence_observed_at_utc: Iterable[str | None] = (),
    ) -> None:
        """Derive and store every series for one committed decision."""
        try:
            evaluated = parse(evaluated_at_utc)
            first_seen = parse(first_seen_at_utc)
            created = parse(ledger_created_at_utc)
            self.observe("event_to_receipt", (first_seen - evaluated).total_seconds())
            self.observe("receipt_to_decision", (created - first_seen).total_seconds())
            self.observe("event_to_decision", (created - evaluated).total_seconds())
            if committed_at_utc is not None:
                self.observe(
                    "receipt_to_commit_wall",
                    (parse(committed_at_utc) - first_seen).total_seconds(),
                )
            ages = [
                (evaluated - parse(observed)).total_seconds()
                for observed in evidence_observed_at_utc if observed
            ]
            if ages:
                self.observe("evidence_age_newest", min(ages))
                self.observe("evidence_age_oldest", max(ages))
        except Exception:  # noqa: BLE001
            self.errors += 1

    def drain(self) -> dict[str, Any]:
        """Aggregate and reset.  Empty series are omitted."""
        try:
            with self._lock:
                result: dict[str, Any] = {}
                for name in self.SERIES:
                    count = self._counts[name]
                    if not count:
                        continue
                    summary = summarize_values(
                        self._rings[name], count=count, maximum=self._maxima[name],
                    )
                    if count > self.ring_size:
                        summary["sampled"] = True
                    result[name] = summary
                self._reset_locked()
                return result
        except Exception:  # noqa: BLE001
            self.errors += 1
            return {}


class _NullContext(AbstractContextManager):
    def __exit__(self, *_exc: object) -> bool:
        return False


_NULL_CONTEXT = _NullContext()


class NullCycleProfilerV1:
    """Drop-in profiler that does nothing (tests, disabled, absent attribute)."""

    enabled = False
    errors = 0
    dropped = 0

    def record(self, kind: str, **fields: Any) -> AbstractContextManager:
        return _NULL_CONTEXT

    def stage(self, name: str) -> AbstractContextManager:
        return _NULL_CONTEXT

    def set(self, **values: Any) -> None:
        return None

    def add_seconds(self, name: str, seconds: float) -> None:
        return None

    def safe(self, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        return None


NULL_PROFILER = NullCycleProfilerV1()


class _Record:
    __slots__ = ("kind", "fields", "stages", "counts", "detail", "t0_wall", "t0_mono",
                 "owner")

    def __init__(self, kind: str, fields: dict[str, Any], t0_wall: str,
                 t0_mono: float, owner: int) -> None:
        self.kind = kind
        self.fields = fields
        self.stages: dict[str, float] = {}
        self.counts: dict[str, int] = {}
        self.detail: dict[str, Any] = {}
        self.t0_wall = t0_wall
        self.t0_mono = t0_mono
        self.owner = owner


class _RecordContext(AbstractContextManager):
    def __init__(self, profiler: "CycleProfilerV1", kind: str, fields: dict[str, Any]) -> None:
        self._profiler = profiler
        self._kind = kind
        self._fields = fields
        self._record: _Record | None = None

    def __enter__(self) -> "_RecordContext":
        self._record = self._profiler._begin(self._kind, self._fields)
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> bool:
        self._profiler._finish(self._record, exc_type)
        return False  # never swallow the profiled code's exception


class _StageContext(AbstractContextManager):
    def __init__(self, profiler: "CycleProfilerV1", name: str) -> None:
        self._profiler = profiler
        self._name = name
        self._record: _Record | None = None
        self._started = 0.0

    def __enter__(self) -> "_StageContext":
        try:
            self._record = self._profiler._current()
            self._started = self._profiler._clock()
        except Exception:  # noqa: BLE001
            self._profiler.errors += 1
            self._record = None
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> bool:
        try:
            if self._record is not None:
                elapsed = self._profiler._clock() - self._started
                self._profiler._add_stage(self._record, self._name, elapsed)
        except Exception:  # noqa: BLE001
            self._profiler.errors += 1
        return False


class CycleProfilerV1:
    """Writes one compact JSON line per ``record`` block.

    ``record(kind)`` opens a record; ``stage(name)`` blocks inside it add their
    monotonic duration to it (repeated names accumulate and are counted);
    ``set(...)`` adds structured detail.  ``stage``/``set`` called with no open
    record, or from another thread than the record's owner, are no-ops, so the
    same instrumented code runs unchanged from the checkpoint drain, the
    finalization drain or a replay worker.

    ``resource_sampler`` is an optional zero-argument callable whose (small)
    mapping is attached as ``res`` to the record kinds in ``sampled_kinds``.
    """

    enabled = True

    def __init__(
        self, path: Path, *, max_bytes: int = DEFAULT_MAX_FILE_BYTES,
        clock: Callable[[], float] = time.monotonic,
        wall: Callable[[], str] = _wall_iso,
        resource_sampler: Callable[[], Mapping[str, Any]] | None = None,
        sampled_kinds: Iterable[str] = ("cycle", "checkpoint"),
    ) -> None:
        self._file = BoundedJsonlFileV1(path, max_bytes=max_bytes)
        self._clock = clock
        self._wall = wall
        self._resource_sampler = resource_sampler
        self._sampled_kinds = frozenset(sampled_kinds)
        self._stack: list[_Record] = []
        self._sequence = 0
        self._pid = os.getpid()
        self.errors = 0
        self.last_error: str | None = None

    @property
    def path(self) -> Path:
        return self._file.path

    @property
    def dropped(self) -> int:
        return self._file.dropped

    @property
    def rotations(self) -> int:
        return self._file.rotations

    def _fail(self, error: BaseException) -> None:
        self.errors += 1
        self.last_error = type(error).__name__

    def _current(self) -> _Record | None:
        if self._stack and self._stack[-1].owner == threading.get_ident():
            return self._stack[-1]
        return None

    def _add_stage(self, record: _Record, name: str, seconds: float) -> None:
        record.stages[name] = record.stages.get(name, 0.0) + seconds
        record.counts[name] = record.counts.get(name, 0) + 1

    def record(self, kind: str, **fields: Any) -> AbstractContextManager:
        return _RecordContext(self, kind, fields)

    def stage(self, name: str) -> AbstractContextManager:
        return _StageContext(self, name)

    def set(self, **values: Any) -> None:
        try:
            record = self._current()
            if record is not None:
                record.detail.update(values)
        except Exception as error:  # noqa: BLE001
            self._fail(error)

    def add_seconds(self, name: str, seconds: float) -> None:
        try:
            record = self._current()
            if record is not None:
                self._add_stage(record, name, float(seconds))
        except Exception as error:  # noqa: BLE001
            self._fail(error)

    def safe(self, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Run profiler-side helper code; a failure is counted, never raised."""
        try:
            return function(*args, **kwargs)
        except Exception as error:  # noqa: BLE001
            self._fail(error)
            return None

    def _begin(self, kind: str, fields: dict[str, Any]) -> _Record | None:
        try:
            record = _Record(kind, fields, self._wall(), self._clock(), threading.get_ident())
            self._stack.append(record)
            return record
        except Exception as error:  # noqa: BLE001
            self._fail(error)
            return None

    def _finish(self, record: _Record | None, exc_type: Any) -> None:
        if record is None:
            return
        try:
            if record in self._stack:
                while self._stack and self._stack.pop() is not record:
                    pass
            mono = self._clock() - record.t0_mono
            t1 = self._wall()
            line: dict[str, Any] = {
                "v": 1, "schema": CYCLE_PROFILE_SCHEMA_V1, "kind": record.kind,
                "seq": self._sequence, "pid": self._pid,
                "t0": record.t0_wall, "t1": t1, "mono_s": round(mono, 4),
                "outcome": "ok" if exc_type is None else f"error:{exc_type.__name__}",
                "stages": {key: round(value, 4) for key, value in record.stages.items()},
            }
            repeated = {key: value for key, value in record.counts.items() if value > 1}
            if repeated:
                line["n"] = repeated
            line.update(record.fields)
            if record.detail:
                line["detail"] = record.detail
            if self._resource_sampler is not None and record.kind in self._sampled_kinds:
                try:
                    line["res"] = dict(self._resource_sampler())
                except Exception as error:  # noqa: BLE001
                    self._fail(error)
            line["pe"] = self.errors
            self._sequence += 1
            text = json.dumps(_clean(line), separators=(",", ":"), allow_nan=False)
            if len(text.encode("utf-8")) > MAXIMUM_LINE_BYTES:
                text = json.dumps(_clean({
                    key: line[key] for key in (
                        "v", "schema", "kind", "seq", "pid", "t0", "t1", "mono_s",
                        "outcome", "stages", "pe",
                    )
                } | {"truncated": True}), separators=(",", ":"), allow_nan=False)
            self._file.append_line(text)
        except Exception as error:  # noqa: BLE001
            self._fail(error)


def resource_sampler_v1(
    *, repository_root: Path, wal_files: Mapping[str, Path],
) -> Callable[[], dict[str, Any]]:
    """Build the per-record resource sampler.

    Reads only: process RSS/threads/handles (psutil is a project dependency and
    is already used for ``rss_bytes``), ``statvfs`` free space and ``stat`` of
    ``<db>-wal`` files.  No database is opened or checkpointed.
    """
    import psutil

    process = psutil.Process()
    root = Path(repository_root)
    wals = dict(wal_files)

    def sample() -> dict[str, Any]:
        result: dict[str, Any] = {}
        try:
            result["rss"] = process.memory_info().rss
        except Exception:  # noqa: BLE001
            pass
        try:
            result["threads"] = process.num_threads()
        except Exception:  # noqa: BLE001
            pass
        try:
            counter = getattr(process, "num_handles", None) or getattr(process, "num_fds", None)
            if counter is not None:
                result["handles"] = int(counter())
        except Exception:  # noqa: BLE001
            pass
        try:
            result["disk_free"] = shutil.disk_usage(root).free
        except Exception:  # noqa: BLE001
            pass
        sizes: dict[str, int] = {}
        for label, path in wals.items():
            try:
                size = Path(f"{path}-wal").stat().st_size
            except OSError:
                continue
            if size:
                sizes[label] = size
        result["wal_total"] = sum(sizes.values())
        if sizes:
            result["wal"] = sizes
        return result

    return sample


def provider_snapshot_v1(acquirer: Any) -> dict[str, Any]:
    """Cheap per-provider counters from the providers' in-memory ``status()``.

    Requests currently inside the budget window (60 s for these providers),
    budget rejections, requests started and the longest cooldown remaining.
    A provider that does not expose a field simply omits it.
    """
    result: dict[str, Any] = {}
    for label in ("solana_rpc", "gmgn"):
        provider = getattr(acquirer, label, None)
        status_method = getattr(provider, "status", None)
        if not callable(status_method):
            continue
        try:
            status = status_method()
            health = status.get("health", {}) or {}
            budget = status.get("budget", {}) or {}
            window = int(budget.get("requests_in_window") or 0)
            for operation in (status.get("operation_budgets") or {}).values():
                window += int(operation.get("requests_in_window") or 0)
            cooldown = float(status.get("cooldown_seconds_remaining") or 0.0)
            for item in (status.get("cooldowns") or {}).values():
                cooldown = max(cooldown, float(item.get("seconds_remaining") or 0.0))
            entry: dict[str, Any] = {
                "req_window": window,
                "window_s": budget.get("window_seconds"),
                "budget_rejected": health.get("budget_rejected"),
                "started": health.get("requests_started"),
                "rate_limited": health.get("rate_limited"),
                "cooldown_s": round(cooldown, 3),
            }
            result[label] = {key: value for key, value in entry.items() if value is not None}
        except Exception:  # noqa: BLE001 - provider introspection must never matter
            result[label] = {"error": True}
    return result


def profiler_enabled_by_environment() -> bool:
    return os.environ.get(ENV_DISABLE, "").strip().lower() not in {"1", "true", "yes", "on"}


def max_bytes_from_environment() -> int:
    raw = os.environ.get(ENV_MAX_BYTES, "").strip()
    if not raw:
        return DEFAULT_MAX_FILE_BYTES
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_MAX_FILE_BYTES
    return value if value >= MINIMUM_MAX_FILE_BYTES else DEFAULT_MAX_FILE_BYTES


__all__ = [
    "CYCLE_PROFILE_FILENAME", "CYCLE_PROFILE_SCHEMA_V1", "BoundedJsonlFileV1",
    "CycleProfilerV1", "DecisionTimingRecorderV1", "NULL_PROFILER",
    "NullCycleProfilerV1", "StageLapV1", "max_bytes_from_environment", "percentile",
    "profiler_enabled_by_environment", "provider_snapshot_v1", "resource_sampler_v1",
    "summarize_values",
]
