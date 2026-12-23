#!/usr/bin/env python3
"""M3M3 Trencher data repository audit/preparation tool.

Default: DRY RUN. No source files are moved or deleted.
Apply: python scripts/prepare_data_repository.py --apply

Raw GMGN snapshots are identified structurally by JSON content plus filename.
Metadata compatibility supports both the original root-level schema and the
adapter's enriched schema where address is stored under raw.address and chain
is implied by the sol_/robinhood_ filename prefix.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
REPORT = DATA / "repository_audit"
MANIFEST = REPORT / "data_manifest.json"
AUDIT = REPORT / "data_audit_report.txt"
SECRETS = REPORT / "possible_secrets.txt"
RAW_PREFIXES = ("sol_", "robinhood_")

SECRET_PATTERNS = [
    re.compile(r"(?i)(?:api[_-]?key|secret[_-]?key|access[_-]?token|private[_-]?key)\s*[:=]\s*['\"]?[A-Za-z0-9_\-]{16,}"),
    re.compile(r"(?i)\bbearer\s+[A-Za-z0-9_\-.]{20,}\b"),
    re.compile(r"(?i)\bsk-[A-Za-z0-9_\-]{20,}\b"),
]
TEXT_EXTENSIONS = {".json", ".txt", ".csv", ".md", ".yaml", ".yml", ".toml", ".ini", ".cfg", ".env"}


def now():
    return datetime.now(timezone.utc).isoformat()


def size(n):
    v = float(n)
    for u in ("B", "KB", "MB", "GB", "TB"):
        if v < 1024 or u == "TB":
            return f"{v:.2f} {u}"
        v /= 1024


def sha256(p):
    h = hashlib.sha256()
    with p.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def rel(p):
    return str(p.relative_to(ROOT)).replace("\\", "/")


def _filename_chain(p):
    name = p.name.lower()
    for prefix in RAW_PREFIXES:
        if name.startswith(prefix):
            return prefix[:-1]
    return None


def _filename_address(p):
    """Return an address from the filename only when it looks like a full address.

    Some historical snapshots use short token identifiers such as sol_Lyi47med.json.
    Those identifiers must not be compared against the JSON address.
    """
    name = p.name
    match = re.match(r"^(?:sol_|robinhood_)([^_]+?)(?:_\d{8}_\d{6})?\.json$", name, re.IGNORECASE)
    if not match:
        return None
    candidate = match.group(1)
    if re.fullmatch(r"0x[a-fA-F0-9]{40}", candidate):
        return candidate
    if re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}", candidate):
        return candidate
    return None


def read_json_metadata(p):
    """Return normalized snapshot metadata across supported adapter schemas."""
    if p.suffix.lower() != ".json" or not p.name.lower().startswith(RAW_PREFIXES):
        return None
    try:
        with p.open("r", encoding="utf-8") as f:
            obj = json.load(f)
        if not isinstance(obj, dict):
            return None

        timestamp = obj.get("timestamp")
        raw = obj.get("raw") if isinstance(obj.get("raw"), dict) else {}
        address = obj.get("address") or raw.get("address")
        chain = obj.get("chain") or raw.get("chain") or _filename_chain(p)

        if not timestamp or not chain or not address:
            return None

        filename_address = _filename_address(p)
        if filename_address and str(address).lower() != filename_address.lower():
            return None

        date = str(timestamp)[:10]
        try:
            datetime.fromisoformat(str(timestamp).replace("Z", "+00:00"))
        except ValueError:
            return None

        return {
            "timestamp": str(timestamp),
            "date": date,
            "chain": str(chain),
            "address": str(address),
        }
    except (OSError, ValueError, TypeError):
        return None


def is_raw_snapshot(p):
    return read_json_metadata(p) is not None


def category(p):
    n = p.name.lower()
    e = p.suffix.lower()
    if e == ".json" and n.startswith(RAW_PREFIXES) and is_raw_snapshot(p):
        return "raw_gmgn_snapshot"
    if n.startswith("batch_validation"):
        return "validation_output"
    if n == "outcome_validation_v1_9.csv":
        return "validation_output"
    if e in {".db", ".sqlite", ".sqlite3"}:
        return "database"
    if e == ".joblib":
        return "ml_model"
    if e in {".parquet", ".feather", ".arrow"}:
        return "large_binary"
    if e == ".csv":
        return "csv_dataset_or_report"
    if e == ".json":
        return "json_dataset_or_metadata"
    if e in {".md", ".txt"}:
        return "documentation"
    return "other"


def secrets_in(p):
    if p.suffix.lower() not in TEXT_EXTENSIONS:
        return []
    try:
        if p.stat().st_size > 10 * 1024 * 1024:
            return []
        text = p.read_text(encoding="utf-8", errors="ignore")
    except Exception:
        return []
    text_without_urls = re.sub(r"https?://[^\s\"'<>]+", " ", text)
    matches = []
    for pattern in SECRET_PATTERNS:
        if pattern.search(text_without_urls):
            matches.append(pattern.pattern)
    return matches


def audit():
    if not DATA.exists():
        raise SystemExit(f"ERROR: data directory does not exist: {DATA}")

    files = [p for p in DATA.rglob("*") if p.is_file() and REPORT not in p.parents]
    cats = Counter()
    exts = Counter()
    cat_bytes = defaultdict(int)
    ext_bytes = defaultdict(int)
    dbs = []
    models = []
    secrets = []
    raw_by_date = Counter()
    raw_by_chain = Counter()
    raw_count = raw_bytes = val_count = val_bytes = total = 0
    invalid_raw_candidates = []

    for p in files:
        n = p.stat().st_size
        c = category(p)
        e = p.suffix.lower() or "<no_extension>"
        cats[c] += 1
        exts[e] += 1
        cat_bytes[c] += n
        ext_bytes[e] += n
        total += n

        if c == "raw_gmgn_snapshot":
            raw_count += 1
            raw_bytes += n
            meta = read_json_metadata(p)
            raw_by_date[meta["date"]] += 1
            raw_by_chain[meta["chain"]] += 1
        elif p.suffix.lower() == ".json" and p.name.lower().startswith(RAW_PREFIXES):
            invalid_raw_candidates.append(rel(p))

        if c == "validation_output":
            val_count += 1
            val_bytes += n
        if c == "database":
            dbs.append({"path": rel(p), "size": n, "sha256": sha256(p)})
        if c == "ml_model":
            models.append({"path": rel(p), "size": n, "sha256": sha256(p)})

        m = secrets_in(p)
        if m:
            secrets.append({"path": rel(p), "patterns": m})

    return {
        "schema": "m3m3.data.manifest.v3",
        "generated_at": now(),
        "project_root": ROOT.name,
        "summary": {
            "files": len(files),
            "total_bytes": total,
            "total_size_human": size(total),
        },
        "categories": {
            k: {"files": v, "bytes": cat_bytes[k], "size_human": size(cat_bytes[k])}
            for k, v in sorted(cats.items())
        },
        "extensions": {
            k: {"files": exts[k], "bytes": ext_bytes[k], "size_human": size(ext_bytes[k])}
            for k in sorted(exts)
        },
        "raw_gmgn": {
            "files": raw_count,
            "bytes": raw_bytes,
            "size_human": size(raw_bytes),
            "identification": {
                "filename_prefixes": list(RAW_PREFIXES),
                "required_json_fields": ["timestamp"],
                "address_sources": ["JSON.address", "JSON.raw.address", "filename when it contains a full address"],
                "chain_sources": ["JSON.chain", "JSON.raw.chain", "filename prefix"],
                "date_source": "JSON.timestamp",
                "filename_json_address_must_match": "only when filename contains a full address",
            },
            "by_date": dict(sorted(raw_by_date.items())),
            "by_chain": dict(sorted(raw_by_chain.items())),
            "invalid_prefixed_json": invalid_raw_candidates,
        },
        "validation_outputs": {
            "files": val_count,
            "bytes": val_bytes,
            "size_human": size(val_bytes),
        },
        "databases": dbs,
        "ml_models": models,
        "possible_secrets": secrets,
        "recommendation": {
            "raw_gmgn": "git_lfs_or_external_archive",
            "datasets": "git",
            "validation_outputs": "review_before_commit",
            "models": "review_before_commit",
            "databases": "do_not_commit_to_normal_git",
        },
    }


def write_reports(m):
    REPORT.mkdir(parents=True, exist_ok=True)
    MANIFEST.write_text(json.dumps(m, indent=2, ensure_ascii=False), encoding="utf-8")

    lines = [
        "=" * 80,
        "M3M3 TRENCHER - DATA REPOSITORY AUDIT",
        "=" * 80,
        "",
        f"Generated: {m['generated_at']}",
        "",
        "SUMMARY",
        "-" * 80,
        f"Files:       {m['summary']['files']:,}",
        f"Total size:  {m['summary']['total_size_human']}",
        "",
        "CATEGORIES",
        "-" * 80,
    ]
    for k, v in m["categories"].items():
        lines.append(f"{k:32} {v['files']:8,} files   {v['size_human']:>12}")

    lines += ["", "EXTENSIONS", "-" * 80]
    for k, v in m["extensions"].items():
        lines.append(f"{k:16} {v['files']:8,} files   {v['size_human']:>12}")

    lines += [
        "",
        "RAW GMGN SNAPSHOTS",
        "-" * 80,
        f"Files: {m['raw_gmgn']['files']:,}",
        f"Size:  {m['raw_gmgn']['size_human']}",
        "Identification: JSON files with sol_/robinhood_ prefix and timestamp; address/chain support root, raw, and filename fallback",
        "Date source: JSON.timestamp",
        "",
        "BY DATE",
    ]
    for date, count in m["raw_gmgn"]["by_date"].items():
        lines.append(f"{date}: {count:,}")

    lines += ["", "BY CHAIN"]
    for chain, count in m["raw_gmgn"]["by_chain"].items():
        lines.append(f"{chain}: {count:,}")

    lines += ["", "INVALID RAW-PREFIX CANDIDATES"]
    if m["raw_gmgn"]["invalid_prefixed_json"]:
        lines.extend(m["raw_gmgn"]["invalid_prefixed_json"])
    else:
        lines.append("None.")

    lines += [
        "",
        "VALIDATION OUTPUTS",
        "-" * 80,
        f"Files: {m['validation_outputs']['files']:,}",
        f"Size:  {m['validation_outputs']['size_human']}",
        "",
        "DATABASES",
        "-" * 80,
    ]
    for x in m["databases"]:
        lines.append(f"{x['path']} | {size(x['size'])} | SHA256 {x['sha256']}")

    lines += ["", "ML MODELS", "-" * 80]
    for x in m["ml_models"]:
        lines.append(f"{x['path']} | {size(x['size'])} | SHA256 {x['sha256']}")

    lines += ["", "POSSIBLE SECRETS", "-" * 80]
    if m["possible_secrets"]:
        lines.append("WARNING: possible credentials/secrets detected.")
        for x in m["possible_secrets"]:
            lines.append(x["path"])
    else:
        lines.append("No obvious secret patterns detected.")

    lines += [
        "",
        "=" * 80,
        "NO SOURCE FILES WERE DELETED OR MOVED BY THIS AUDIT",
        "=" * 80,
    ]
    AUDIT.write_text("\n".join(lines), encoding="utf-8")

    if m["possible_secrets"]:
        SECRETS.write_text(json.dumps(m["possible_secrets"], indent=2, ensure_ascii=False), encoding="utf-8")
    elif SECRETS.exists():
        SECRETS.unlink()


def write_apply_metadata(m):
    (DATA / "README.md").write_text(
        f'''# M3M3 Trencher Data\n\nRepository data layers: `raw/`, `raw_archive/`, `normalized/`, `dataset/`, `training/`, `scored/`, `validation/`, `db_backups/`.\n\nGenerated: `{m["generated_at"]}`\n\n- Total files: `{m["summary"]["files"]:,}`\n- Total size: `{m["summary"]["total_size_human"]}`\n- Raw GMGN snapshots: `{m["raw_gmgn"]["files"]:,}`\n- Raw GMGN size: `{m["raw_gmgn"]["size_human"]}`\n- Snapshot date source: JSON `timestamp`\n- Snapshot metadata compatibility: root fields, `raw.*`, and deterministic filename fallbacks\n\nRaw snapshots should normally use Git LFS or an external archive. Archives must be reproducible and accompanied by a manifest/checksum. Never commit secrets, API keys, tokens, private keys or `.env` files.\n''',
        encoding="utf-8",
    )
    (ROOT / ".gitattributes.m3m3-proposal").write_text(
        '''# M3M3 Trencher LFS proposal\ndata/**/*.joblib filter=lfs diff=lfs merge=lfs -text\ndata/**/*.db filter=lfs diff=lfs merge=lfs -text\ndata/**/*.sqlite filter=lfs diff=lfs merge=lfs -text\ndata/**/*.sqlite3 filter=lfs diff=lfs merge=lfs -text\ndata/**/*.tar.gz filter=lfs diff=lfs merge=lfs -text\ndata/**/*.zip filter=lfs diff=lfs merge=lfs -text\n''',
        encoding="utf-8",
    )
    (ROOT / ".gitignore.m3m3-proposal").write_text(
        '''# M3M3 Trencher local/generated artifacts\n.env\n.env.*\n!.env.example\n__pycache__/\n*.py[cod]\n*.egg-info/\ndata/repository_audit/\ndata/**/*.db\ndata/**/*.sqlite\ndata/**/*.sqlite3\ndata/**/*.joblib\n''',
        encoding="utf-8",
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    args = ap.parse_args()

    print("M3M3 TRENCHER DATA REPOSITORY PREPARATION")
    print(f"Mode: {'APPLY' if args.apply else 'DRY RUN'}")
    m = audit()
    write_reports(m)
    print(f"Files: {m['summary']['files']:,}")
    print(f"Total: {m['summary']['total_size_human']}")
    print(f"Raw GMGN snapshots: {m['raw_gmgn']['files']:,} / {m['raw_gmgn']['size_human']}")
    print(f"Validation outputs: {m['validation_outputs']['files']:,} / {m['validation_outputs']['size_human']}")
    print(f"Databases: {len(m['databases'])} | Models: {len(m['ml_models'])} | Possible secrets: {len(m['possible_secrets'])}")
    print(f"Report: {AUDIT}")
    print(f"Manifest: {MANIFEST}")
    if args.apply:
        write_apply_metadata(m)
        print("Apply metadata created. No source data moved or deleted.")
    else:
        print("DRY RUN: no source files changed.")


if __name__ == "__main__":
    main()
