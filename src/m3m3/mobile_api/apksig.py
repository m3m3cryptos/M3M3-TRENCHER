"""Pure-Python reader for the APK Signing Block (v2 / v3): extracts the signer certificate.

This does NOT verify signatures.  It only locates the first signer's first X.509 certificate so
``publish-apk`` can compare its SHA-256 with the pinned fingerprint.  Android itself verifies the
signature and refuses an update signed with a different key.  Every parse problem raises
``ApkSignatureError`` (fail closed).
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import struct
from typing import BinaryIO

MAGIC = b"APK Sig Block 42"
V2_BLOCK_ID = 0x7109871A
V3_BLOCK_ID = 0xF05368C0
EOCD_SIG = b"PK\x05\x06"
EOCD_MIN = 22
MAX_SIGNING_BLOCK = 16 * 1024 * 1024


class ApkSignatureError(ValueError):
    """The APK signing block is missing, malformed or unsupported."""


class _Reader:
    """Bounds-checked little-endian reader over a bytes object."""

    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    def u32(self) -> int:
        if self.pos + 4 > len(self.data):
            raise ApkSignatureError("truncated signing block")
        value = struct.unpack_from("<I", self.data, self.pos)[0]
        self.pos += 4
        return value

    def chunk(self) -> bytes:
        """A u32 length-prefixed byte string."""
        length = self.u32()
        if length > len(self.data) - self.pos:
            raise ApkSignatureError("truncated signing block")
        value = self.data[self.pos:self.pos + length]
        self.pos += length
        return value

    def at_end(self) -> bool:
        return self.pos >= len(self.data)


def _locate_signing_block(handle: BinaryIO, file_size: int) -> bytes:
    """Return the raw pair area of the APK Signing Block."""
    if file_size < EOCD_MIN + 24:
        raise ApkSignatureError("file too small to be an APK")
    tail_len = min(file_size, 0xFFFF + EOCD_MIN)
    handle.seek(file_size - tail_len)
    tail = handle.read(tail_len)
    eocd = None
    index = len(tail) - EOCD_MIN
    while index >= 0:
        index = tail.rfind(EOCD_SIG, 0, index + 4)
        if index < 0:
            break
        comment_len = struct.unpack_from("<H", tail, index + 20)[0]
        if index + EOCD_MIN + comment_len == len(tail):
            eocd = index
            break
        index -= 1
    if eocd is None:
        raise ApkSignatureError("ZIP end of central directory not found")
    cd_size, cd_offset = struct.unpack_from("<II", tail, eocd + 12)
    eocd_pos = file_size - tail_len + eocd
    if cd_offset == 0xFFFFFFFF or cd_size == 0xFFFFFFFF:
        raise ApkSignatureError("ZIP64 archives are not supported")
    if cd_offset + cd_size != eocd_pos:
        raise ApkSignatureError("central directory is not directly before the end record")
    if cd_offset < 24:
        raise ApkSignatureError("APK Signing Block not found")
    handle.seek(cd_offset - 24)
    footer = handle.read(24)
    if len(footer) != 24 or footer[8:] != MAGIC:
        raise ApkSignatureError("APK Signing Block not found")
    size_footer = struct.unpack_from("<Q", footer, 0)[0]
    if size_footer < 24 or size_footer > MAX_SIGNING_BLOCK or size_footer + 8 > cd_offset:
        raise ApkSignatureError("APK Signing Block has an invalid size")
    block_start = cd_offset - size_footer - 8
    handle.seek(block_start)
    block = handle.read(size_footer + 8)
    if len(block) != size_footer + 8:
        raise ApkSignatureError("truncated signing block")
    if struct.unpack_from("<Q", block, 0)[0] != size_footer:
        raise ApkSignatureError("APK Signing Block sizes disagree")
    return block[8:-24]


def _iter_pairs(area: bytes) -> list[tuple[int, bytes]]:
    pairs: list[tuple[int, bytes]] = []
    pos = 0
    while pos < len(area):
        if pos + 8 > len(area):
            raise ApkSignatureError("truncated signing block")
        length = struct.unpack_from("<Q", area, pos)[0]
        pos += 8
        if length < 4 or length > len(area) - pos:
            raise ApkSignatureError("signing block pair is malformed")
        block_id = struct.unpack_from("<I", area, pos)[0]
        pairs.append((block_id, area[pos + 4:pos + length]))
        pos += length
    return pairs


def _first_certificate(value: bytes) -> bytes:
    """First signer -> signed data -> first certificate (same prefix layout in v2 and v3)."""
    signers = _Reader(_Reader(value).chunk())
    if signers.at_end():
        raise ApkSignatureError("signing block has no signer")
    signer = _Reader(signers.chunk())
    signed_data = _Reader(signer.chunk())
    signed_data.chunk()  # digests
    certificates = _Reader(signed_data.chunk())
    if certificates.at_end():
        raise ApkSignatureError("signer has no certificate")
    der = certificates.chunk()
    _check_der_sequence(der)
    return der


def _check_der_sequence(der: bytes) -> None:
    """The certificate must be a single, exactly-sized DER SEQUENCE."""
    if len(der) < 4 or der[0] != 0x30:
        raise ApkSignatureError("certificate is not DER")
    first = der[1]
    if first < 0x80:
        header, body = 2, first
    else:
        count = first & 0x7F
        if count == 0 or count > 4 or len(der) < 2 + count:
            raise ApkSignatureError("certificate is not DER")
        header, body = 2 + count, int.from_bytes(der[2:2 + count], "big")
    if header + body != len(der):
        raise ApkSignatureError("certificate is not DER")


def signing_certificate_sha256_from_file(handle: BinaryIO) -> str:
    """SHA-256 (lowercase hex) of the first signer's first certificate, read from an open file."""
    try:
        handle.seek(0, os.SEEK_END)
        area = _locate_signing_block(handle, handle.tell())
    except OSError:
        raise ApkSignatureError("cannot read the APK") from None
    found: dict[int, bytes] = {}
    for block_id, value in _iter_pairs(area):
        if block_id in (V2_BLOCK_ID, V3_BLOCK_ID) and block_id not in found:
            found[block_id] = _first_certificate(value)
    if not found:
        raise ApkSignatureError("no v2/v3 signature found in the signing block")
    fingerprints = {hashlib.sha256(der).hexdigest() for der in found.values()}
    if len(fingerprints) != 1:
        raise ApkSignatureError("v2 and v3 signatures carry different certificates")
    return next(iter(fingerprints))


def signing_certificate_sha256(apk_path: str | Path) -> str:
    """Same as ``signing_certificate_sha256_from_file`` for a path; fail closed."""
    try:
        with open(apk_path, "rb") as handle:
            return signing_certificate_sha256_from_file(handle)
    except OSError:
        raise ApkSignatureError("cannot read the APK") from None


__all__ = ["ApkSignatureError", "signing_certificate_sha256", "signing_certificate_sha256_from_file", "V2_BLOCK_ID", "V3_BLOCK_ID", "MAGIC"]
