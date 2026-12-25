"""Inventory sealed campaign evidence without following paths supplied by receipts."""
from fnmatch import fnmatchcase
from functools import lru_cache
import hashlib
import json
import stat

from m3m3.campaign.prospective_close_seal_v1 import close_input_digest
from m3m3.decision.signal_contract_v1 import canonical_digest


MANIFEST = "reports/close-manifest.json"
INTENT = "reports/close-publication.pending.json"
JOURNAL = "lifecycle.jsonl"
PUBLICATION = "reports/close-publication.json"
CARRIERS = ("lifecycle.json", "reports/finalization.json", "reports/final-report.json")
BUDGET = "reports/finalization-budget.json"
# Only at the campaign root. Sibling data trees (including their process
# records) remain sealed. The terminal journal contains the receipt too.
OPERATIONAL = frozenset({"logs", "control"})
# The manager appends its exit via atomic replacement. Writer acquisition
# and release can also change the lock marker, gate and stale markers.
OPERATIONAL_PROCESS = ("manager.json", ".manager.json.*.tmp", "campaign-state.json", "*.writer.lock*")
OUTPUTS = frozenset((*CARRIERS, JOURNAL, PUBLICATION, INTENT, MANIFEST, "classification.json"))


@lru_cache(maxsize=4)
def _decode(raw):
    # Key by actual bytes, never by stat or a caller-provided digest. Treat
    # the cached map as read-only. Same-size, restored-mtime edits miss.
    files = json.loads(raw)
    if not isinstance(files, dict):
        raise ValueError("INVALID_MANIFEST")
    return files


def load(root):
    return _decode((root / MANIFEST).read_bytes())


def campaign_paths(root):
    from m3m3.campaign.prospective_calibration_campaign_v1 import CampaignPathsV1

    paths = CampaignPathsV1.create(root.name, root.parents[4])
    if paths.root != root:
        raise ValueError("INVALID_CAMPAIGN_ROOT")
    return paths


def _live_stat(path, stat_file):
    """Size a file while the reference worker may still commit.

    Its rollback journals vanish between listing and stat. Any other missing
    file is an error, even in an estimate.
    """
    try:
        return stat_file()
    except FileNotFoundError:
        if path.name.endswith(".sqlite3-journal"):
            return None
        raise


def _walk(directory, *, skip=(), live=False):
    # iterdir propagates enumeration errors, unlike glob on some platforms.
    for path in directory.iterdir():
        info = _live_stat(path, path.lstat) if live else path.lstat()
        if info is None:
            continue
        if stat.S_ISLNK(info.st_mode) or getattr(info, "st_reparse_tag", 0):
            raise ValueError(f"REDIRECTED_EVIDENCE:{path.name}")
        if stat.S_ISDIR(info.st_mode):
            if path.name not in skip:
                yield from _walk(path, live=live)
        elif stat.S_ISREG(info.st_mode):
            yield path
        else:
            raise ValueError(f"INVALID_EVIDENCE:{path.name}")


def _files(paths, *, live=False):
    for directory in (paths.root, *paths.data_roots()):
        if directory.resolve() != directory:
            raise ValueError(f"REDIRECTED_EVIDENCE:{directory.name}")
        try:
            directory.stat()
        except FileNotFoundError:
            continue
        for path in _walk(directory, skip=OPERATIONAL if directory == paths.root else (), live=live):
            if directory == paths.root:
                key = path.relative_to(directory).as_posix()
                if path.parent == directory / "process" and any(
                        fnmatchcase(path.name, pattern) for pattern in OPERATIONAL_PROCESS):
                    continue
                if (key in OUTPUTS or (path.parent == directory / "reports"
                                      and path.match(".close-publication.json.*.tmp"))):
                    continue
            yield path


def evidence_bytes(paths):
    # Only an estimate: it runs before the reference worker stops. capture()
    # and check() run without writers and stay strict.
    # The receipt-bearing journal is read for intent and publication.
    journal = paths.root / JOURNAL
    journal_bytes = journal.stat().st_size if journal.is_file() else 0
    sizes = (_live_stat(path, path.stat) for path in _files(paths, live=True))
    return sum(info.st_size for info in sizes if info is not None) + 2 * journal_bytes


def _metadata(path):
    info = path.stat()
    return {"size": info.st_size, "mtime_ns": info.st_mtime_ns}


def _entry(path, check_budget):
    before = _metadata(path)
    digest = close_input_digest(path, sqlite=False, check_budget=check_budget)
    if _metadata(path) != before:
        raise ValueError(f"EVIDENCE_CHANGED_DURING_HASH:{path.name}")
    return {**before, "sha256": digest}


def capture(root, *, check_budget=lambda: None, defer_budget=False):
    paths = campaign_paths(root)
    return {path.relative_to(paths.repository_root).as_posix(): _entry(path, check_budget)
            for path in _files(paths) if not defer_budget or path != root / BUDGET}


def finish(root, entries, *, path=None):
    path = path or root / BUDGET
    return {**entries, path.relative_to(campaign_paths(root).repository_root).as_posix(): _entry(path, lambda: None)}


def intent(root, lifecycle, line):
    """Commit to exact carrier bytes before CLOSED becomes observable."""
    journal = root / JOURNAL
    digest = hashlib.sha256()
    if journal.exists():
        with journal.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024**2), b""):
                digest.update(chunk)
    digest.update(line.encode("utf-8"))
    raw = json.dumps(lifecycle, sort_keys=True, indent=2, allow_nan=False) + "\n"
    hashes = {name: _entry(root / name, lambda: None)["sha256"] for name in CARRIERS[1:]}
    hashes.update({CARRIERS[0]: hashlib.sha256(raw.encode("utf-8")).hexdigest(), JOURNAL: digest.hexdigest()})
    return {"receipt_digest": lifecycle["certification"]["digest"], "sha256": hashes}


def matches_intent(root, pending, envelope):
    paths = campaign_paths(root)
    hashes = {name: envelope["files"][(root / name).relative_to(paths.repository_root).as_posix()]["sha256"]
              for name in (*CARRIERS, JOURNAL)}
    return pending == {"receipt_digest": envelope["receipt_digest"], "sha256": hashes}


def publication(root, receipt):
    # These documents contain the receipt itself. Bind their exact final
    # bytes in a detached inventory after CLOSED, avoiding a recursive hash.
    paths = campaign_paths(root)
    files = {(root / name).relative_to(paths.repository_root).as_posix(): _entry(root / name, lambda: None)
             for name in (*CARRIERS, JOURNAL)}
    value = {"receipt_digest": receipt["digest"], "files": files}
    return {**value, "digest": canonical_digest(value)}


def check(root, expected, *, full, carriers=False):
    paths = campaign_paths(root)
    files = (root / name for name in (*CARRIERS, JOURNAL)) if carriers else _files(paths)
    inventory = {path.relative_to(paths.repository_root).as_posix(): path for path in files}
    if not isinstance(expected, dict) or not expected:
        return "MISSING_MANIFEST"
    if inventory.keys() != expected.keys():
        return "FILE_SET:" + min(inventory.keys() ^ expected.keys())
    for name, path in inventory.items():
        row = expected[name]
        if not isinstance(row, dict) or set(row) != {"size", "mtime_ns", "sha256"}:
            return f"INVALID_ENTRY:{name}"
        for field, value in _metadata(path).items():
            if type(row[field]) is not int or (row[field] != value and (not full or field != "mtime_ns")):
                return f"{field.upper()}:{name}"
        digest = row["sha256"]
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            return f"INVALID_SHA256:{name}"
        if full and _entry(path, lambda: None)["sha256"] != digest:
            return f"SHA256:{name}"
    return None
