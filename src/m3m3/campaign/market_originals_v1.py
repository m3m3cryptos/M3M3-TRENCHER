"""Opt-in pools/multi evidence. Only the reference writer and offline review use this table."""
from dataclasses import dataclass
from hashlib import sha256
from http.client import HTTPException, IncompleteRead
import json
from math import ceil
import re
from urllib.parse import urlsplit

from m3m3.campaign.outcome_reference_v1 import (
    BASE_URL, MAX_RESPONSE_BYTES, SOURCE, pool_endpoint, pool_http_error, pool_marks,
)


LEGACY_VERSION = "geckoterminal-pools-multi/v1"
VERSION = "geckoterminal-pools-multi/v2"
STORE_MAX_BYTES = 512 * 1024**2
TABLE = "reference_market_originals_v1"
INTERRUPTIONS = "reference_market_interruptions_v1"
SCHEMA = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    request_id INTEGER PRIMARY KEY REFERENCES responses(request_id),
    source TEXT NOT NULL, endpoint_path TEXT NOT NULL, started_at TEXT NOT NULL,
    observed_at TEXT NOT NULL, available_at TEXT NOT NULL, http_code INTEGER,
    content_type TEXT, capture_version TEXT NOT NULL, sha256 TEXT NOT NULL,
    byte_length INTEGER NOT NULL, body BLOB NOT NULL,
    CHECK(typeof(body)='blob' AND length(body)=byte_length AND length(sha256)=64)
);
CREATE INDEX IF NOT EXISTS reference_market_sha256_v1 ON {TABLE}(sha256);
CREATE TABLE IF NOT EXISTS {INTERRUPTIONS} (
    request_id INTEGER PRIMARY KEY REFERENCES requests(id),
    http_code INTEGER, byte_length INTEGER NOT NULL, reason TEXT NOT NULL
);
"""
OMISSIONS = "reference_market_omissions_v1"
NON_JSON = "NON_JSON_MARKET_ORIGINAL"
OMISSION_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS {OMISSIONS} (
    request_id INTEGER PRIMARY KEY REFERENCES responses(request_id),
    sha256 TEXT NOT NULL, byte_length INTEGER NOT NULL, content_type TEXT,
    http_code INTEGER NOT NULL, reason TEXT NOT NULL
);
"""
# Public names, symbols and error text are untrusted free text, never headers.
_CREDENTIAL_KEY = re.compile(
    r"authorization|proxy[-_]?authorization|set[-_]?cookie|cookie|(?:x[-_]?)?api[-_]?key|"
    r"access[-_]?token|refresh[-_]?token|client[-_]?secret|password|private[-_]?key|secret|"
    r"token|signature|auth|session[-_]?id|credentials?", re.IGNORECASE,
)
_MEDIA = re.compile(r"[a-zA-Z0-9.+-]+/[a-zA-Z0-9.+-]+")


class CapacityError(ValueError):
    """The planned capture would consume the reference store's safety margin."""


def check_capacity(duration_seconds, requests_per_hour):
    """Admission only. Never reinterpret a frozen contract during replay or close."""
    # The largest 30 resources from 220149 packed into 51,470 bytes. Allow
    # 64 KiB with path, metadata, index and page rounding. The shared store
    # already used 64 MiB/day (~46 KiB per price request) without originals.
    starts = ceil(duration_seconds * requests_per_hour / 3600)
    originals = starts * 64 * 1024
    existing = max(ceil(duration_seconds * 64 * 1024**2 / 86400), starts * 64 * 1024)
    safe_bytes = STORE_MAX_BYTES * 3 // 4
    if originals + existing > safe_bytes:
        raise CapacityError(
            f"REFERENCE_STORE_CAPACITY: --capture-market-originals projects {originals + existing} bytes "
            f"for {starts} starts, exceeding {safe_bytes} bytes (75% of the reference store)"
        )


def endpoint_path(pools):
    if any(not re.fullmatch(r"[a-zA-Z0-9_-]+", pool) for pool in pools):
        raise ValueError("UNSAFE_MARKET_ENDPOINT")
    return urlsplit(BASE_URL).path + pool_endpoint(pools)


class IncompleteOriginal(RuntimeError):
    """Distinguish a failed entity read from a pre-response transport error."""


class UnsafeOriginal(ValueError):
    """A complete body that must not enter the store."""


def _check_keys(pairs):
    # Inspect every decoded key, including duplicates, at every nesting level.
    if any(_CREDENTIAL_KEY.fullmatch(key) for key, _ in pairs):
        raise UnsafeOriginal("UNSAFE_MARKET_ORIGINAL")


def _invalid_constant(value):
    # Python's default decoder accepts NaN and Infinity, which are not JSON.
    raise json.JSONDecodeError("Invalid constant", value, 0)


def _check_body(body, *, legacy=False):
    if len(body) > MAX_RESPONSE_BYTES:
        raise UnsafeOriginal("MARKET_ORIGINAL_TOO_LARGE")
    try:
        json.loads(body, object_pairs_hook=_check_keys, parse_int=str,
                   parse_constant=None if legacy else _invalid_constant)
    except (json.JSONDecodeError, UnicodeError):
        return False
    except RecursionError:
        raise UnsafeOriginal("UNSAFE_MARKET_ORIGINAL") from None
    return True


@dataclass
class Original:
    # Transport failures have no HTTP response. Distinguish them from a
    # zero-length HTTP entity by the absent status and retained response error.
    version: str = VERSION
    body: bytes = b""
    status: int | None = None
    content_type: str | None = None
    omitted: bool = False

    def read(self, response):
        self.status = response.status
        try:
            self.body = response.read(MAX_RESPONSE_BYTES + 1)
        except (OSError, HTTPException) as exc:
            if isinstance(exc, IncompleteRead):
                self.body = exc.partial
            # The server responded. Never reclassify a failed body read as
            # a pre-response transport error with a synthetic empty body.
            raise IncompleteOriginal("INCOMPLETE_MARKET_ORIGINAL") from None
        headers = response.headers or {}
        media = headers.get("Content-Type", "").partition(";")[0].strip()
        self.content_type = media if _MEDIA.fullmatch(media) else None
        length = headers.get("Content-Length")
        declared = (length or "").strip().lstrip("0")
        if len(self.body) > MAX_RESPONSE_BYTES or (
            declared.isascii() and declared.isdigit() and (len(declared) > 10 or int(declared) > MAX_RESPONSE_BYTES)
        ):
            raise IncompleteOriginal("MARKET_ORIGINAL_TOO_LARGE")
        if length is not None and length.strip() != str(len(self.body)):
            raise IncompleteOriginal("INCOMPLETE_MARKET_ORIGINAL")
        return self.body

    def validate(self, error):
        if self.status is None:
            if self.body or error not in ("TIMEOUT", "TRANSPORT_ERROR"):
                # urlopen can reject a malformed redirect before delivering an entity.
                raise IncompleteOriginal("MISSING_MARKET_ORIGINAL")
            return
        if self.version == LEGACY_VERSION:
            # The frozen v1 contract retained complete non-JSON entities too.
            _check_body(self.body, legacy=True)
            return
        if not _check_body(self.body):
            # A permissive projection can parse non-standard numeric constants.
            # Never persist marks that cannot be linked to a retained body.
            if error is None:
                raise UnsafeOriginal(NON_JSON)
            self.omitted = True

    def insert(self, db, request, pools, started, observed, available):
        if self.omitted:
            db.execute(f"INSERT INTO {OMISSIONS} VALUES(?,?,?,?,?,?)", (
                request, sha256(self.body).hexdigest(), len(self.body), self.content_type, self.status, NON_JSON,
            ))
            return
        db.execute(f"INSERT INTO {TABLE} VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", (
            request, SOURCE, endpoint_path(pools), started, observed, available, self.status, self.content_type,
            self.version, sha256(self.body).hexdigest(), len(self.body), self.body,
        ))


def capture_history(db, *, version):
    """Rebuild worker diagnostics in price request order without reading payloads."""
    # A request alone (e.g. a crash in flight) says nothing about the entity.
    query = f"""
        SELECT request_id,http_code,byte_length,NULL FROM {TABLE}
        UNION ALL SELECT request_id,http_code,byte_length,reason FROM {INTERRUPTIONS}
    """
    if version == VERSION:
        query += f" UNION ALL SELECT request_id,http_code,byte_length,reason FROM {OMISSIONS}"
    return db.execute(query + " ORDER BY request_id")


def verify_market_originals(db, *, version=VERSION):
    """Stream the complete one-to-one link on a quiescent, read-only reference DB."""
    if db.execute(f"""SELECT 1 FROM {TABLE} o LEFT JOIN responses s USING(request_id)
                      WHERE s.request_id IS NULL LIMIT 1""").fetchone():
        raise ValueError("ORPHAN_MARKET_ORIGINAL")
    # Omitted entities have no payload to rehash. Require exactly one evidence
    # row per response and allow only the corresponding empty error projection.
    omissions = {}
    if version == VERSION:
        for request, checksum, length, media, status, reason in db.execute(
            f"SELECT request_id,sha256,byte_length,content_type,http_code,reason FROM {OMISSIONS}"
        ):
            if (reason != NON_JSON or not isinstance(checksum, str) or not re.fullmatch("[0-9a-f]{64}", checksum)
                    or type(length) is not int or not 0 <= length <= MAX_RESPONSE_BYTES
                    or type(status) is not int or not 100 <= status <= 599
                    or (media is not None and (not isinstance(media, str) or not _MEDIA.fullmatch(media)))):
                raise ValueError(f"MARKET_ORIGINAL_OMISSION:{request}")
            omissions[request] = status
    elif version != LEGACY_VERSION:
        raise ValueError("INVALID_MARKET_ORIGINALS_VERSION")
    checked = 0
    for row in db.execute(f"""
        SELECT s.request_id,r.pools_json,r.started_at,s.observed_at,s.available_at,
               s.data_json,s.digest,s.error,s.http_code,o.source,o.endpoint_path,o.started_at,
               o.observed_at,o.available_at,o.http_code,o.content_type,o.capture_version,
               o.sha256,o.byte_length,o.body
        FROM responses s LEFT JOIN requests r ON r.id=s.request_id
        LEFT JOIN {TABLE} o USING(request_id) ORDER BY s.request_id
    """):
        (request, addresses, started, observed, available, raw, digest, error, code, source, path,
         start, seen, ready, status, media, recorded_version, checksum, length, body) = row
        if request in omissions:
            if source is not None or not addresses or not started:
                raise ValueError(f"MARKET_ORIGINAL_OMISSION:{request}")
            status = omissions.pop(request)
            derived = ({}, "INVALID_RESPONSE", None) if 200 <= status < 300 else pool_http_error(status)
        else:
            if not isinstance(body, bytes) or len(body) != length or sha256(body).hexdigest() != checksum:
                raise ValueError(f"MARKET_ORIGINAL_INTEGRITY:{request}")
            valid_json = _check_body(body, legacy=version == LEGACY_VERSION)
            if not valid_json and status is not None and version == VERSION:
                raise ValueError(f"MARKET_ORIGINAL_NON_JSON:{request}")
            pools = json.loads(addresses) if addresses else []
            if (not pools or (source, path, start, seen, ready, recorded_version) !=
                    (SOURCE, endpoint_path(pools), started, observed, available, version)
                    or (media is not None and not _MEDIA.fullmatch(media))):
                raise ValueError(f"MARKET_ORIGINAL_METADATA:{request}")
            if status is None:
                if body or media or error not in ("TIMEOUT", "TRANSPORT_ERROR"):
                    raise ValueError(f"MARKET_ORIGINAL_TRANSPORT:{request}")
                derived = {}, error, None
            elif 200 <= status < 300:
                derived = pool_marks(body, pools)
            else:
                derived = pool_http_error(status)
        data, cause, http_code = derived
        expected = json.dumps(data, sort_keys=True, separators=(",", ":"))
        if (raw, digest, error, code) != (expected, sha256(expected.encode()).hexdigest(), cause, http_code):
            raise ValueError(f"MARKET_ORIGINAL_LINK:{request}")
        checked += 1
    if omissions:
        raise ValueError("ORPHAN_MARKET_ORIGINAL_OMISSION")
    return checked
