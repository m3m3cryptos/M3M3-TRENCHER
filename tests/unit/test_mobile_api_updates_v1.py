"""Android self-update: routes, streaming, caps, storage, CLI and signing-block parsing."""
from __future__ import annotations

import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import socket
import struct
import threading
import time
import zipfile

import pytest

from m3m3.mobile_api import cli
from m3m3.mobile_api import server as server_module
from m3m3.mobile_api import updates as updates_module
from m3m3.mobile_api.apksig import ApkSignatureError, signing_certificate_sha256
from m3m3.mobile_api.filelock import InterProcessLock
from m3m3.mobile_api.updates import UpdateError, UpdateStore, version_code_for
from tests.unit.test_mobile_api_v1 import PASSWORD, Api, _raw

# Two self-signed P-256 test certificates (DER, generated once with openssl; no private keys kept).
CERT_A = bytes.fromhex("3082018330820129a003020102021409ad4c7ce3b737bf003caa89e651b826a229c0de300a06082a8648ce3d04030230163114301206035504030c0b6d336d332d746573742d613020170d3236313131333135323033375a180f32313236313032303135323033375a30163114301206035504030c0b6d336d332d746573742d613059301306072a8648ce3d020106082a8648ce3d030107034200044b7b1b7ed799683ebfa03dc99027f2f8508f059473b6b133125cffe248bd6dba1a3445fdc3a2d9559378cb22e1c1fe205841fe62f57bc7268b546b7f883d24fca3533051301d0603551d0e04160414e4f9d8c9302d9097a1d68955d1b2a49324985903301f0603551d23041830168014e4f9d8c9302d9097a1d68955d1b2a49324985903300f0603551d130101ff040530030101ff300a06082a8648ce3d0403020348003045022012d3eee1e3d059ba785d3535f345254b07c7a49c85c3d7ac7f0f1c589ef3f61802210096dedaca1a360675245862f77f5a9d57b7414ee80c0ebcc684f071ad9098e9eb")
CERT_B = bytes.fromhex("3082018430820129a003020102021465cd6ddaa3b4e308e01a211ae5dde9c4f92842c4300a06082a8648ce3d04030230163114301206035504030c0b6d336d332d746573742d623020170d3236313131333135323033375a180f32313236313032303135323033375a30163114301206035504030c0b6d336d332d746573742d623059301306072a8648ce3d020106082a8648ce3d03010703420004986721dca158300bff0a0f8715bf87605fa889d2071d32d3380ccd01f9dddda6e13e27b1675c2cc014b9e4b4f2ce6f2539a041711a6cd388adb5b5b3308a0ca4a3533051301d0603551d0e04160414de2cef259af7aaf426d42d62fd2f9a191bdbdf89301f0603551d23041830168014de2cef259af7aaf426d42d62fd2f9a191bdbdf89300f0603551d130101ff040530030101ff300a06082a8648ce3d0403020349003046022100f4bf554ddaac10a15821605ac6b5e7fb0e9c8517edb28cfa8b4f6f75766c5614022100c06efed1a6d1a3c7ad57c9b5c2110b2cc5d362a1b6c64f335fd16466f43da89c")
FP_A = hashlib.sha256(CERT_A).hexdigest()
FP_B = hashlib.sha256(CERT_B).hexdigest()
MAGIC = b"APK Sig Block 42"


# ---- synthetic APK helpers ------------------------------------------------------------------
def _chunk(data: bytes) -> bytes:
    return struct.pack("<I", len(data)) + data


def _signer_value(der: bytes, v3: bool) -> bytes:
    certs = _chunk(_chunk(der))
    tail = (struct.pack("<II", 24, 0x7FFFFFFF) if v3 else b"") + _chunk(b"")
    signed_data = _chunk(b"") + certs + tail
    signer = _chunk(signed_data) + _chunk(b"sig") + _chunk(b"pub")
    return _chunk(_chunk(signer))


def _pair(block_id: int, value: bytes) -> bytes:
    return struct.pack("<QI", len(value) + 4, block_id) + value


def signing_block(pairs: bytes) -> bytes:
    size = len(pairs) + 24
    return struct.pack("<Q", size) + pairs + struct.pack("<Q", size) + MAGIC


def build_apk(
    cert: bytes | None = CERT_A, *, ids=("v2",), payload: bytes = b"", entries=("AndroidManifest.xml", "classes.dex"),
    mutate=None,
) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        for name in entries:
            archive.writestr(name, b"data-" + name.encode() + payload)
    data = buf.getvalue()
    eocd = data.rfind(b"PK\x05\x06")
    cd_offset = struct.unpack_from("<I", data, eocd + 16)[0]
    pairs = b""
    if cert is not None:
        if "v2" in ids:
            pairs += _pair(0x7109871A, _signer_value(cert, False))
        if "v3" in ids:
            pairs += _pair(0xF05368C0, _signer_value(cert, True))
        pairs += _pair(0x42726577, b"\0" * 8)  # unrelated padding pair
    block = signing_block(pairs) if cert is not None else b""
    if mutate:
        block = mutate(block)
    out = bytearray(data[:cd_offset] + block + data[cd_offset:])
    struct.pack_into("<I", out, eocd + len(block) + 16, cd_offset + len(block))
    return bytes(out)


def write_apk(tmp_path: Path, name: str = "app.apk", **kwargs) -> tuple[Path, str]:
    path = tmp_path / name
    data = build_apk(**kwargs)
    path.write_bytes(data)
    return path, hashlib.sha256(data).hexdigest()


# ---- signing block parser ------------------------------------------------------------------
@pytest.mark.parametrize("ids", [("v2",), ("v3",), ("v2", "v3")])
def test_signing_certificate_extracted_from_v2_and_v3(tmp_path, ids):
    path, _ = write_apk(tmp_path, ids=ids)
    assert signing_certificate_sha256(path) == FP_A
    other, _ = write_apk(tmp_path, "b.apk", cert=CERT_B, ids=ids)
    assert signing_certificate_sha256(other) == FP_B != FP_A


def test_signing_block_missing_is_refused(tmp_path):
    path, _ = write_apk(tmp_path, cert=None)
    with pytest.raises(ApkSignatureError):
        signing_certificate_sha256(path)


def test_signing_block_without_v2_v3_is_refused(tmp_path):
    path, _ = write_apk(tmp_path, ids=())
    with pytest.raises(ApkSignatureError):
        signing_certificate_sha256(path)


@pytest.mark.parametrize("name, mutate", [
    ("bad magic", lambda b: b[:-16] + b"APK Sig Block 43"),
    ("size mismatch", lambda b: struct.pack("<Q", 7777) + b[8:]),
    ("size too large", lambda b: b[:-24] + struct.pack("<Q", 1 << 40) + b[-16:]),
    ("truncated pair", lambda b: signing_block(b[8:-24][:-30])),
    ("truncated signer", lambda b: signing_block(_pair(0x7109871A, _signer_value(CERT_A, False)[:-40]))),
    ("pair length lies", lambda b: signing_block(struct.pack("<QI", 10 ** 6, 0x7109871A) + b"x" * 10)),
    ("cert not DER", lambda b: signing_block(_pair(0x7109871A, _signer_value(b"not a certificate", False)))),
    ("empty signers", lambda b: signing_block(_pair(0x7109871A, _chunk(b"")))),
])
def test_malformed_signing_block_is_refused(tmp_path, name, mutate):
    path, _ = write_apk(tmp_path, mutate=mutate)
    with pytest.raises(ApkSignatureError):
        signing_certificate_sha256(path)


def test_v2_and_v3_with_different_certificates_are_refused(tmp_path):
    pairs = _pair(0x7109871A, _signer_value(CERT_A, False)) + _pair(0xF05368C0, _signer_value(CERT_B, True))
    path, _ = write_apk(tmp_path, mutate=lambda b: signing_block(pairs))
    with pytest.raises(ApkSignatureError):
        signing_certificate_sha256(path)


def test_garbage_and_missing_files_are_refused(tmp_path):
    junk = tmp_path / "junk.apk"
    junk.write_bytes(b"x" * 500)
    for target in (junk, tmp_path / "missing.apk"):
        with pytest.raises(ApkSignatureError):
            signing_certificate_sha256(target)


# ---- version rule -------------------------------------------------------------------------------
def test_version_code_rule_matches_tag_script():
    assert version_code_for("1.2.3") == 10203 and version_code_for("0.2.0") == 200
    assert version_code_for("99.99.99") == 999999
    for bad in ("1.2", "01.2.3", "1.2.3-dev", "v1.2.3", "1.100.0", "1.2.3.4", ""):
        with pytest.raises(UpdateError):
            version_code_for(bad)


# ---- publish via CLI ----------------------------------------------------------------------------
def run_cli(tmp_path, capsys, *args):
    code = cli.main([*args, "--repository-root", str(tmp_path)])
    out = capsys.readouterr()
    return code, out.out, out.err


def publish_args(apk, sha, name="0.1.0", code=100, *extra):
    return ["publish-apk", str(apk), "--version-name", name, "--version-code", str(code), "--sha256", sha, *extra]


def updates_dir(tmp_path) -> Path:
    return tmp_path / "config" / "local" / "mobile_api" / "updates"


def test_cli_publish_happy_path(tmp_path, capsys):
    apk, sha = write_apk(tmp_path)
    code, out, err = run_cli(
        tmp_path, capsys, *publish_args(apk, sha, "0.1.0", 100, "--pin-cert", FP_A, "--notes", "first"),
        "--minimum-version-code", "50",
    )
    assert (code, err) == (0, "") and out.count("\n") == 1 and out.startswith("published 0.1.0 code=100")
    folder = updates_dir(tmp_path)
    assert (folder / "m3m3-android-0.1.0.apk").read_bytes() == apk.read_bytes()
    manifest = json.loads((folder / "manifest.json").read_text())
    release = manifest["releases"][0]
    assert release["sha256"] == sha and release["size_bytes"] == apk.stat().st_size
    assert release["signing_cert_sha256"] == FP_A and release["mandatory"] is False
    assert release["minimum_version_code"] == 50 and release["release_notes"] == "first"
    assert release["file"] == "m3m3-android-0.1.0.apk" and release["published_at_utc"].endswith("Z")
    assert json.loads((folder / "policy.json").read_text()) == {"signing_cert_sha256": FP_A}
    assert not [p for p in folder.iterdir() if p.name.endswith(".tmp")]
    # second release: pin already stored, mandatory flag and sha256 file format
    apk2, sha2 = write_apk(tmp_path, "two.apk", payload=b"v2")
    sha_file = tmp_path / "two.apk.sha256"
    sha_file.write_text(f"{sha2.upper()}  two.apk\n")
    code, out, err = run_cli(
        tmp_path, capsys, "publish-apk", str(apk2), "--version-name", "0.2.0", "--version-code", "200",
        "--sha256-file", str(sha_file), "--mandatory",
    )
    assert code == 0 and "mandatory=yes" in out and err == ""
    code, out, _ = run_cli(tmp_path, capsys, "updates", "list")
    assert code == 0 and [l.split("\t")[0] for l in out.splitlines()] == ["100", "200"]


def _fails(tmp_path, capsys, args, fragment):
    code, out, err = run_cli(tmp_path, capsys, *args)
    assert code == 1 and out == "", (out, err)
    assert err.startswith("error: ") and fragment in err and err.count("\n") == 1
    assert "Traceback" not in err and str(tmp_path) not in err and "/tmp" not in err
    return err


def test_cli_publish_refusals(tmp_path, capsys):
    apk, sha = write_apk(tmp_path)
    folder = updates_dir(tmp_path)
    # no pin and no --pin-cert
    _fails(tmp_path, capsys, publish_args(apk, sha), "--pin-cert")
    # wrong sha256
    _fails(tmp_path, capsys, publish_args(apk, "0" * 64, "0.1.0", 100, "--pin-cert", FP_A), "SHA-256")
    _fails(tmp_path, capsys, publish_args(apk, "abc", "0.1.0", 100, "--pin-cert", FP_A), "64 hex")
    # cert mismatch against the supplied pin
    _fails(tmp_path, capsys, publish_args(apk, sha, "0.1.0", 100, "--pin-cert", FP_B), "pinned fingerprint")
    assert not (folder / "manifest.json").exists() and not (folder / "policy.json").exists()
    # semver / code mismatch
    _fails(tmp_path, capsys, publish_args(apk, sha, "0.1", 100, "--pin-cert", FP_A), "version name")
    _fails(tmp_path, capsys, publish_args(apk, sha, "0.1.0", 101, "--pin-cert", FP_A), "does not match")
    _fails(tmp_path, capsys, publish_args(apk, sha, "0.1.0", 100, "--pin-cert", FP_A, "--notes", "x" * 2001), "2000")
    _fails(tmp_path, capsys, publish_args(apk, sha, "0.1.0", 100, "--pin-cert", FP_A, "--minimum-version-code", "101"), "minimum")
    # missing file
    _fails(tmp_path, capsys, publish_args(tmp_path / "nope.apk", sha, "0.1.0", 100, "--pin-cert", FP_A), "not found")
    # not a zip / missing entries / unsigned
    junk = tmp_path / "junk.apk"
    junk.write_bytes(b"not a zip" * 100)
    _fails(tmp_path, capsys, publish_args(junk, hashlib.sha256(junk.read_bytes()).hexdigest(), "0.1.0", 100, "--pin-cert", FP_A), "ZIP")
    nodex, nsha = write_apk(tmp_path, "nodex.apk", entries=("AndroidManifest.xml",))
    _fails(tmp_path, capsys, publish_args(nodex, nsha, "0.1.0", 100, "--pin-cert", FP_A), "classes.dex")
    unsigned, usha = write_apk(tmp_path, "unsigned.apk", cert=None)
    _fails(tmp_path, capsys, publish_args(unsigned, usha, "0.1.0", 100, "--pin-cert", FP_A), "signing certificate")
    # sha file malformed
    bad = tmp_path / "bad.sha256"
    bad.write_text("nothex  x.apk\n")
    _fails(tmp_path, capsys, ["publish-apk", str(apk), "--version-name", "0.1.0", "--version-code", "100",
                              "--sha256-file", str(bad), "--pin-cert", FP_A], "SHA-256 file")
    assert not (folder / "manifest.json").exists()


def test_cli_publish_pin_and_ordering_rules(tmp_path, capsys):
    apk, sha = write_apk(tmp_path)
    assert run_cli(tmp_path, capsys, *publish_args(apk, sha, "0.2.0", 200, "--pin-cert", FP_A))[0] == 0
    # same and lower codes are refused
    other, osha = write_apk(tmp_path, "o.apk", payload=b"o")
    _fails(tmp_path, capsys, publish_args(other, osha, "0.2.0", 200), "greater than every")
    _fails(tmp_path, capsys, publish_args(other, osha, "0.1.0", 100), "greater than every")
    # certificate signed by another key is refused once pinned (pin is not needed again)
    wrong, wsha = write_apk(tmp_path, "w.apk", cert=CERT_B)
    _fails(tmp_path, capsys, publish_args(wrong, wsha, "0.3.0", 300), "does not match the pinned")
    # --pin-cert cannot silently change the pin
    _fails(tmp_path, capsys, publish_args(wrong, wsha, "0.3.0", 300, "--pin-cert", FP_B), "differs")
    assert json.loads((updates_dir(tmp_path) / "policy.json").read_text())["signing_cert_sha256"] == FP_A
    assert [r["version_code"] for r in UpdateStore(tmp_path / "config/local/mobile_api").releases()] == [200]


def test_cli_withdraw(tmp_path, capsys):
    for name, code, payload in (("0.1.0", 100, b"a"), ("0.2.0", 200, b"b")):
        apk, sha = write_apk(tmp_path, f"{name}.apk", payload=payload)
        assert run_cli(tmp_path, capsys, *publish_args(apk, sha, name, code, "--pin-cert", FP_A))[0] == 0
    folder = updates_dir(tmp_path)
    assert run_cli(tmp_path, capsys, "updates", "withdraw", "200")[0] == 0
    assert (folder / "m3m3-android-0.2.0.apk").exists()  # kept by default
    assert [r["version_code"] for r in json.loads((folder / "manifest.json").read_text())["releases"]] == [100]
    _fails(tmp_path, capsys, ["updates", "withdraw", "200"], "no published release")
    code, out, _ = run_cli(tmp_path, capsys, "updates", "withdraw", "100", "--delete-file")
    assert code == 0 and "deleted" in out and not (folder / "m3m3-android-0.1.0.apk").exists()
    assert json.loads((folder / "manifest.json").read_text())["releases"] == []
    # a withdrawn highest code can be published again
    apk, sha = write_apk(tmp_path, "again.apk", payload=b"b")
    assert run_cli(tmp_path, capsys, *publish_args(apk, sha, "0.2.0", 200))[0] == 0


def test_manifest_and_policy_are_published_atomically_under_the_lock(tmp_path, monkeypatch, capsys):
    apk, sha = write_apk(tmp_path)
    calls = []
    real = updates_module.replace_with_retry
    state_lock = tmp_path / "config/local/mobile_api/sessions.lock"

    def spy(source, target, **kwargs):
        probe = InterProcessLock(state_lock, timeout=0.05)
        try:
            probe.acquire()
            held = False
            probe.release()
        except Exception:
            held = True
        calls.append((Path(target).name, held, Path(source).name.endswith(".tmp")))
        return real(source, target, **kwargs)

    monkeypatch.setattr(updates_module, "replace_with_retry", spy)
    assert run_cli(tmp_path, capsys, *publish_args(apk, sha, "0.1.0", 100, "--pin-cert", FP_A))[0] == 0
    names = {c[0]: c for c in calls}
    assert {"manifest.json", "policy.json", "m3m3-android-0.1.0.apk"} <= set(names)
    assert all(held and tmp for _, held, tmp in calls), calls  # lock held, temp file replaced


def test_publish_fails_closed_when_lock_is_held(tmp_path, capsys):
    apk, sha = write_apk(tmp_path)
    lock_path = tmp_path / "config/local/mobile_api/sessions.lock"
    lock_path.parent.mkdir(parents=True)
    holder = InterProcessLock(lock_path, timeout=1)
    holder.acquire()
    try:
        store = UpdateStore(lock_path.parent, lock_timeout=0.2)
        with pytest.raises(UpdateError):
            store.publish(apk, version_name="0.1.0", version_code=100, sha256=sha, pin_cert=FP_A)
        with pytest.raises(UpdateError):
            store.withdraw(100)
    finally:
        holder.release()
    assert not (updates_dir(tmp_path) / "manifest.json").exists()
    assert not [p for p in updates_dir(tmp_path).iterdir() if p.name.endswith(".apk")]


def test_failed_manifest_write_keeps_old_manifest_and_removes_new_file(tmp_path, monkeypatch, capsys):
    apk, sha = write_apk(tmp_path)
    assert run_cli(tmp_path, capsys, *publish_args(apk, sha, "0.1.0", 100, "--pin-cert", FP_A))[0] == 0
    before = (updates_dir(tmp_path) / "manifest.json").read_bytes()
    apk2, sha2 = write_apk(tmp_path, "t.apk", payload=b"t")
    real = updates_module.replace_with_retry

    def failing(source, target, **kwargs):
        if Path(target).name == "manifest.json":
            raise PermissionError(13, "denied")
        return real(source, target, **kwargs)

    monkeypatch.setattr(updates_module, "replace_with_retry", failing)
    code, _, err = run_cli(tmp_path, capsys, *publish_args(apk2, sha2, "0.2.0", 200))
    assert code == 1 and err.startswith("error: ") and "Traceback" not in err and str(tmp_path) not in err
    assert (updates_dir(tmp_path) / "manifest.json").read_bytes() == before
    assert not (updates_dir(tmp_path) / "m3m3-android-0.2.0.apk").exists()
    assert not [p for p in updates_dir(tmp_path).iterdir() if p.name.endswith(".tmp")]


# ---- server ---------------------------------------------------------------------------------------
def publish_release(root: Path, name="0.2.0", code=200, payload=b"", **kwargs):
    store = UpdateStore(root / "config/local/mobile_api")
    path, sha = write_apk(root, f"{name}.apk", payload=payload)
    pin = None if store.pinned_certificate() else FP_A
    release = store.publish(path, version_name=name, version_code=code, sha256=sha, pin_cert=pin, **kwargs)
    return release, path.read_bytes()


def apk_request(api, method, version, token, headers=None, retry_busy=True):
    """Request an APK; a slot may still be closing after the previous transfer, so retry briefly."""
    for _ in range(40):
        result = api.request(method, f"/api/v1/mobile/android/apk/{version}", token=token, headers=headers)
        if not retry_busy or result[0] != 429 or result[1] != {"error": "DOWNLOAD_BUSY"}:
            return result
        time.sleep(0.05)
    return result


def test_both_routes_require_bearer_and_are_advertised(api):
    for method, path in (
        ("GET", "/api/v1/mobile/android/update?current_version_code=1"),
        ("GET", "/api/v1/mobile/android/apk/200"), ("HEAD", "/api/v1/mobile/android/apk/200"),
    ):
        status, body, response = api.request(method, path)
        assert status == 401 and response.getheader("WWW-Authenticate") == "Bearer", path
        assert status == 401 and (method == "HEAD" or body == {"error": "UNAUTHORIZED"})
    caps = api.request("GET", "/api/v1/capabilities")[1]["capabilities"]
    assert caps["android_updates"] == "READ_ONLY"


@pytest.fixture()
def api(tmp_path):
    instance = Api(tmp_path)
    yield instance
    instance.close()


def update_url(current):
    return f"/api/v1/mobile/android/update?current_version_code={current}"


def test_update_check_nothing_published(api):
    token = api.tokens()["access_token"]
    status, body, _ = api.request("GET", update_url(100), token=token)
    assert status == 200 and body == {
        "schema_version": "m3m3.mobile.android_update.v1", "package": "com.m3m3.trencher",
        "available": False, "current_version_code": 100, "latest": None, "download_path": None,
    }


def test_update_check_available_and_not_available(api):
    release, _ = publish_release(api.root, notes="notes", mandatory=True, minimum_version_code=150)
    token = api.tokens()["access_token"]
    status, body, response = api.request("GET", update_url(100), token=token)
    assert status == 200 and response.getheader("Cache-Control") == "no-store"
    assert body["available"] is True and body["download_path"] == "/api/v1/mobile/android/apk/200"
    assert body["current_version_code"] == 100 and body["package"] == "com.m3m3.trencher"
    assert body["latest"] == {
        "version_name": "0.2.0", "version_code": 200, "sha256": release["sha256"],
        "size_bytes": release["size_bytes"], "signing_cert_sha256": FP_A, "mandatory": True,
        "minimum_version_code": 150, "release_notes": "notes", "published_at_utc": release["published_at_utc"],
    }
    for current in (200, 5000):
        body = api.request("GET", update_url(current), token=token)[1]
        assert body["available"] is False and body["download_path"] is None
        assert body["latest"]["version_code"] == 200 and body["current_version_code"] == current


def test_update_check_picks_highest_published(api):
    publish_release(api.root, "0.1.0", 100, payload=b"1")
    publish_release(api.root, "0.3.0", 300, payload=b"3")
    token = api.tokens()["access_token"]
    body = api.request("GET", update_url(100), token=token)[1]
    assert body["latest"]["version_code"] == 300 and body["download_path"].endswith("/300")


@pytest.mark.parametrize("query", [
    "", "?current_version_code=", "?current_version_code=abc", "?current_version_code=-1",
    "?current_version_code=0", "?current_version_code=1.5", "?current_version_code=99999999999",
    "?current_version_code=1&current_version_code=2", "?other=1", "?current_version_code=%20",
])
def test_invalid_current_version_code_is_400(api, query):
    token = api.tokens()["access_token"]
    status, body, _ = api.request("GET", "/api/v1/mobile/android/update" + query, token=token)
    assert (status, body) == (400, {"error": "INVALID_VERSION_CODE"})


def test_update_route_rejects_other_methods(api):
    token = api.tokens()["access_token"]
    assert api.request("POST", "/api/v1/mobile/android/update", {"a": 1}, token=token)[0] == 405
    assert api.request("HEAD", "/api/v1/mobile/android/update?current_version_code=1", token=token)[0] == 405
    assert api.request("POST", "/api/v1/mobile/android/apk/200", {"a": 1}, token=token)[0] == 405


def test_download_full_matches_sha_and_headers(api):
    release, data = publish_release(api.root, payload=os.urandom(300_000))
    token = api.tokens()["access_token"]
    status, body, response = apk_request(api, "GET", 200, token)
    assert status == 200 and hashlib.sha256(body).hexdigest() == release["sha256"] == hashlib.sha256(data).hexdigest()
    assert body == data and len(body) == release["size_bytes"]
    assert response.getheader("Content-Type") == "application/vnd.android.package-archive"
    assert response.getheader("Content-Length") == str(len(data))
    assert response.getheader("ETag") == f'"{release["sha256"]}"'
    assert response.getheader("Cache-Control") == "no-store"
    assert response.getheader("Accept-Ranges") == "bytes"
    assert response.getheader("Content-Disposition") == 'attachment; filename="m3m3-android-0.2.0.apk"'


def test_head_returns_headers_only(api):
    release, data = publish_release(api.root)
    token = api.tokens()["access_token"]
    answer = _raw(api.port, f"HEAD /api/v1/mobile/android/apk/200 HTTP/1.0\r\nAuthorization: Bearer {token}\r\n\r\n".encode())
    head, _, body = answer.partition(b"\r\n\r\n")
    assert b" 200 " in head.split(b"\r\n")[0] and body == b""
    assert f"Content-Length: {len(data)}".encode() in head and release["sha256"].encode() in head
    status, _, response = apk_request(api, "HEAD", 999, token)
    assert status == 404


def test_range_206_and_resume_reassembles_file(api):
    release, data = publish_release(api.root, payload=os.urandom(400_000))
    token = api.tokens()["access_token"]
    status, body, response = apk_request(api, "GET", 200, token, {"Range": "bytes=1000-1999"})
    size = len(data)
    assert status == 206 and body == data[1000:2000]
    assert response.getheader("Content-Range") == f"bytes 1000-1999/{size}"
    assert response.getheader("Content-Length") == "1000"
    # resume after an interrupted download
    first = data[:150_000]
    status, rest, response = apk_request(api, "GET", 200, token, {"Range": f"bytes={len(first)}-"})
    assert status == 206 and response.getheader("Content-Range") == f"bytes {len(first)}-{size - 1}/{size}"
    assert hashlib.sha256(first + rest).hexdigest() == release["sha256"]
    # last byte, and If-Range with a stale validator serves the full file
    assert apk_request(api, "GET", 200, token, {"Range": f"bytes={size - 1}-"})[1] == data[-1:]
    status, full, _ = apk_request(api, "GET", 200, token, {"Range": "bytes=5-", "If-Range": '"stale"'})
    assert status == 200 and full == data
    status, part, _ = apk_request(api, "GET", 200, token, {"Range": "bytes=5-9", "If-Range": f'"{release["sha256"]}"'})
    assert status == 206 and part == data[5:10]


@pytest.mark.parametrize("header", [
    "bytes=0-1,5-6", "bytes=-5", "bytes=abc", "bytes=", "bytes=5", "bytes=9-3", "items=0-1",
    "bytes=999999999-", "bytes=0-999999999", "bytes= 0-1", "bytes=0--1", "bytes=1-2-3", "garbage",
])
def test_bad_ranges_416(api, header):
    release, data = publish_release(api.root)
    token = api.tokens()["access_token"]
    status, body, response = apk_request(api, "GET", 200, token, {"Range": header})
    assert status == 416 and body == {"error": "RANGE_NOT_SATISFIABLE"}
    assert response.getheader("Content-Range") == f"bytes */{len(data)}"
    assert apk_request(api, "GET", 200, token)[0] == 200  # server unaffected


def test_range_start_at_size_is_416(api):
    _, data = publish_release(api.root)
    token = api.tokens()["access_token"]
    assert apk_request(api, "GET", 200, token, {"Range": f"bytes={len(data)}-"})[0] == 416


@pytest.mark.parametrize("version", ["999", "1", "10000000"])
def test_unknown_version_404(api, version):
    publish_release(api.root)
    token = api.tokens()["access_token"]
    status, body, _ = apk_request(api, "GET", version, token)
    assert (status, body) == (404, {"error": "APK_NOT_FOUND"})


@pytest.mark.parametrize("segment", ["0", "-1", "abc", "007", "10000001", "99999999999", "1.5", "200/", "200/x", "", "%32%30%30x"])
def test_bad_version_segment_404(api, segment):
    publish_release(api.root)
    token = api.tokens()["access_token"]
    status, body, _ = api.request("GET", f"/api/v1/mobile/android/apk/{segment}", token=token)
    assert (status, body) == (404, {"error": "NOT_FOUND"})


def test_withdrawn_release_is_gone_even_if_file_is_kept(api):
    publish_release(api.root)
    token = api.tokens()["access_token"]
    assert apk_request(api, "GET", 200, token)[0] == 200
    UpdateStore(api.root / "config/local/mobile_api").withdraw(200)
    assert apk_request(api, "GET", 200, token)[1] == {"error": "APK_NOT_FOUND"}
    assert api.request("GET", update_url(1), token=token)[1]["latest"] is None


def test_manifest_read_errors_are_503_busy(api, monkeypatch):
    publish_release(api.root)
    token = api.tokens()["access_token"]
    manifest = updates_dir(api.root) / "manifest.json"
    real_read = Path.read_text
    state = {"fail": 2}

    def flaky(self, *args, **kwargs):
        if self.name == "manifest.json" and state["fail"]:
            state["fail"] -= 1
            raise PermissionError(13, "denied")
        return real_read(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", flaky)
    assert api.request("GET", update_url(1), token=token)[0] == 200  # transient: retried
    state["fail"] = 10 ** 6
    for path in (update_url(1), "/api/v1/mobile/android/apk/200"):
        status, body, response = api.request("GET", path, token=token)
        assert (status, body) == (503, {"error": "BUSY"}) and response.getheader("Retry-After")
    monkeypatch.setattr(Path, "read_text", real_read)
    manifest.write_text("{not json")
    assert api.request("GET", update_url(1), token=token)[0] == 503
    manifest.write_text(json.dumps({"releases": [{"version_code": "x"}]}))
    assert api.request("GET", update_url(1), token=token)[0] == 503


def test_tampered_manifest_cannot_escape_updates_dir(api):
    release, _ = publish_release(api.root)
    token = api.tokens()["access_token"]
    manifest = updates_dir(api.root) / "manifest.json"
    data = json.loads(manifest.read_text())
    data["releases"][0]["file"] = "../sessions.json"
    manifest.write_text(json.dumps(data))
    assert apk_request(api, "GET", 200, token)[0] == 503


def test_missing_or_resized_apk_file_fails_closed(api):
    publish_release(api.root)
    token = api.tokens()["access_token"]
    apk = updates_dir(api.root) / "m3m3-android-0.2.0.apk"
    apk.write_bytes(apk.read_bytes()[:-5])
    assert apk_request(api, "GET", 200, token)[0] == 503
    apk.unlink()
    assert apk_request(api, "GET", 200, token) [:2] == (404, {"error": "APK_NOT_FOUND"})


# ---- big-file, timing and cap tests ---------------------------------------------------------------
def write_big_release(root: Path, megabytes: int = 40) -> int:
    folder = root / "config/local/mobile_api/updates"
    folder.mkdir(parents=True, exist_ok=True)
    size = megabytes * 1024 * 1024
    (folder / "m3m3-android-0.9.0.apk").write_bytes(b"\0" * size)
    release = {
        "version_name": "0.9.0", "version_code": 900, "sha256": "ab" * 32, "size_bytes": size,
        "signing_cert_sha256": FP_A, "mandatory": False, "minimum_version_code": 1,
        "release_notes": "", "published_at_utc": "2026-11-13T15:00:00Z", "file": "m3m3-android-0.9.0.apk",
    }
    (folder / "manifest.json").write_text(json.dumps({"releases": [release]}))
    return size


def open_stalled_download(api, token, version=900):
    """Start a download and read almost nothing, so the server blocks on a full socket buffer."""
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    sock.settimeout(5)
    sock.connect(("127.0.0.1", api.port))
    sock.sendall(
        f"GET /api/v1/mobile/android/apk/{version} HTTP/1.0\r\nAuthorization: Bearer {token}\r\n\r\n".encode())
    first = sock.recv(512)
    assert b" 200 " in first.split(b"\r\n")[0], first[:80]
    return sock


def new_token(api):
    return api.tokens()["access_token"]


def wait_for(predicate, seconds=10.0):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return False


def audit_events(api, name):
    path = api.state / "audit.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    return [r for r in rows if r["event"] == name]


def test_download_caps_two_global_one_per_session(tmp_path):
    api = Api(tmp_path)
    write_big_release(tmp_path)
    held = []
    try:
        tokens = [new_token(api) for _ in range(3)]
        held.append(open_stalled_download(api, tokens[0]))
        # same session, second download -> 429
        status, body, response = api.request("GET", "/api/v1/mobile/android/apk/900", token=tokens[0])
        assert (status, body) == (429, {"error": "DOWNLOAD_BUSY"}) and response.getheader("Retry-After")
        held.append(open_stalled_download(api, tokens[1]))
        # global cap reached for a third session
        status, body, response = api.request("GET", "/api/v1/mobile/android/apk/900", token=tokens[2])
        assert (status, body) == (429, {"error": "DOWNLOAD_BUSY"}) and response.getheader("Retry-After")
        # other routes and HEAD still work while downloads are in flight
        assert api.request("GET", update_url(1), token=tokens[2])[0] == 200
        assert apk_request(api, "HEAD", 900, tokens[2])[0] == 200
        assert api.request("GET", "/api/v1/runs", token=tokens[2])[0] == 200
        for sock in held:
            sock.close()
        held.clear()
        # slots are released once the clients are gone
        ok = wait_for(lambda: apk_request(api, "GET", 900, tokens[2], {"Range": "bytes=0-9"})[0] == 206)
        assert ok
        assert wait_for(lambda: len(audit_events(api, "apk_download")) >= 3)
    finally:
        [s.close() for s in held]
        api.close()


def test_slow_reader_is_dropped_by_idle_write_timeout(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "DOWNLOAD_WRITE_TIMEOUT", 1.0)
    api = Api(tmp_path)
    size = write_big_release(tmp_path)
    try:
        token = new_token(api)
        sock = open_stalled_download(api, token)
        started = time.monotonic()
        assert wait_for(lambda: audit_events(api, "apk_download"), seconds=15)
        assert time.monotonic() - started < 12
        event = audit_events(api, "apk_download")[0]
        assert event["completed"] is False and 0 < event["bytes_sent"] < size
        assert event["version_code"] == 900 and event["range_start"] == 0
        # the server is not hung and the slot is free again
        assert api.request("GET", "/api/v1/capabilities")[0] == 200
        assert apk_request(api, "GET", 900, token, {"Range": "bytes=0-4"})[0] == 206
        sock.close()
    finally:
        api.close()


def test_slow_but_steady_reader_completes_a_download(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "DOWNLOAD_WRITE_TIMEOUT", 2.0)
    monkeypatch.setattr(server_module, "REQUEST_DEADLINE", 0.5)  # must not cut a long response
    api = Api(tmp_path)
    size = write_big_release(tmp_path, 12)
    try:
        token = new_token(api)
        sock = open_stalled_download(api, token)
        time.sleep(1.2)  # longer than the request deadline
        total = 0
        sock.settimeout(5)
        while True:
            chunk = sock.recv(1 << 20)
            if not chunk:
                break
            total += len(chunk)
        assert total > size  # headers + body
        assert wait_for(lambda: audit_events(api, "apk_download"))
        event = audit_events(api, "apk_download")[0]
        assert event["completed"] is True and event["bytes_sent"] == size
        sock.close()
    finally:
        api.close()


def test_downloads_do_not_touch_login_limits(tmp_path):
    api = Api(tmp_path, auth_kwargs={"ip_login_rate": (2, 60.0), "login_rate": (3, 60.0)})
    publish_release(tmp_path)
    try:
        token = new_token(api)  # login 1
        for _ in range(30):
            assert apk_request(api, "GET", 200, token, {"Range": "bytes=0-9"})[0] == 206
        assert api.login()[0] == 200  # login 2: budget untouched by downloads
        assert api.login()[0] == 429  # the budget is real (ip limit 2/min)
    finally:
        api.close()


def test_login_throttling_does_not_block_downloads(tmp_path):
    api = Api(tmp_path, auth_kwargs={"ip_login_rate": (2, 60.0)})
    publish_release(tmp_path)
    try:
        token = new_token(api)
        api.login()
        assert api.login()[0] == 429
        assert apk_request(api, "GET", 200, token)[0] == 200
    finally:
        api.close()


def test_download_counts_as_one_request_in_session_rate(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "SESSION_RATE", (4, 60.0))
    api = Api(tmp_path)
    publish_release(tmp_path, payload=os.urandom(200_000))
    try:
        token = new_token(api)
        for _ in range(4):
            assert apk_request(api, "GET", 200, token)[0] == 200  # a full download is one hit
        status, body, response = apk_request(api, "GET", 200, token)
        assert (status, body) == (429, {"error": "RATE_LIMITED"}) and response.getheader("Retry-After")
    finally:
        api.close()


def test_audit_events_carry_no_tokens(tmp_path):
    api = Api(tmp_path)
    release, _ = publish_release(tmp_path)
    try:
        tokens = api.tokens()
        token = tokens["access_token"]
        api.request("GET", update_url(100), token=token)
        apk_request(api, "GET", 200, token, {"Range": "bytes=10-"})
        assert wait_for(lambda: audit_events(api, "apk_download"))
        check = audit_events(api, "update_check")[0]
        assert check["current_version_code"] == 100 and check["latest_version_code"] == 200
        assert check["available"] is True and len(check["session"]) <= 8
        dl = audit_events(api, "apk_download")[0]
        assert dl["version_code"] == 200 and dl["range_start"] == 10 and dl["completed"] is True
        assert dl["bytes_sent"] == release["size_bytes"] - 10
        text = (api.state / "audit.jsonl").read_text()
        for secret in (token, tokens["refresh_token"], PASSWORD, "Bearer"):
            assert secret not in text
    finally:
        api.close()


def test_updates_routes_do_not_leak_paths(tmp_path):
    api = Api(tmp_path)
    publish_release(tmp_path, notes=f"built in {tmp_path}/secret/dir done")
    try:
        token = new_token(api)
        text = json.dumps(api.request("GET", update_url(1), token=token)[1])
        assert str(tmp_path) not in text and "/secret/dir" not in text
        assert "/api/v1/mobile/android/apk/200" in text
    finally:
        api.close()


# ---- audit follow-up fixes ----------------------------------------------------------------------
def test_publish_checks_and_publishes_the_private_copy_not_the_source(tmp_path, monkeypatch):
    """The source is swapped after the checks ran: what is published must still match the manifest."""
    source, sha = write_apk(tmp_path, payload=b"original")
    original = source.read_bytes()
    real = updates_module.signing_certificate_sha256_from_file

    def swap_then_check(handle):
        result = real(handle)
        source.write_bytes(build_apk(cert=CERT_B, payload=b"swapped"))  # attacker swaps the source
        return result

    monkeypatch.setattr(updates_module, "signing_certificate_sha256_from_file", swap_then_check)
    store = UpdateStore(tmp_path / "config/local/mobile_api")
    release = store.publish(source, version_name="0.1.0", version_code=100, sha256=sha, pin_cert=FP_A)
    published = (updates_dir(tmp_path) / "m3m3-android-0.1.0.apk").read_bytes()
    assert published == original
    assert hashlib.sha256(published).hexdigest() == release["sha256"] == sha
    assert release["size_bytes"] == len(original) and release["signing_cert_sha256"] == FP_A


def test_publish_source_swapped_before_copy_fails_the_sha_check(tmp_path):
    source, sha = write_apk(tmp_path)
    source.write_bytes(build_apk(payload=b"different"))
    store = UpdateStore(tmp_path / "config/local/mobile_api")
    with pytest.raises(UpdateError, match="SHA-256"):
        store.publish(source, version_name="0.1.0", version_code=100, sha256=sha, pin_cert=FP_A)
    assert not list(updates_dir(tmp_path).glob("*.apk"))


def test_concurrent_first_publish_pins_exactly_one_certificate(tmp_path, monkeypatch):
    state = tmp_path / "config/local/mobile_api"
    apk_a, sha_a = write_apk(tmp_path, "a.apk", cert=CERT_A)
    apk_b, sha_b = write_apk(tmp_path, "b.apk", cert=CERT_B)
    barrier = threading.Barrier(2, timeout=10)
    real = updates_module.signing_certificate_sha256_from_file

    def both_checked_before_either_locks(handle):
        result = real(handle)
        barrier.wait()  # both pass the early (unlocked) pin check
        return result

    monkeypatch.setattr(updates_module, "signing_certificate_sha256_from_file", both_checked_before_either_locks)
    outcomes = {}

    def run(key, apk, sha, name, code, pin):
        try:
            UpdateStore(state).publish(apk, version_name=name, version_code=code, sha256=sha, pin_cert=pin)
            outcomes[key] = "ok"
        except UpdateError as error:
            outcomes[key] = str(error)

    threads = [
        threading.Thread(target=run, args=("a", apk_a, sha_a, "0.1.0", 100, FP_A)),
        threading.Thread(target=run, args=("b", apk_b, sha_b, "0.2.0", 200, FP_B)),
    ]
    [t.start() for t in threads]
    [t.join(20) for t in threads]
    assert sorted(v == "ok" for v in outcomes.values()) == [False, True], outcomes
    winner = "a" if outcomes["a"] == "ok" else "b"
    fingerprint = FP_A if winner == "a" else FP_B
    store = UpdateStore(state)
    assert store.pinned_certificate() == fingerprint
    releases = store.releases()
    assert len(releases) == 1 and releases[0]["signing_cert_sha256"] == fingerprint
    assert sorted(p.name for p in updates_dir(tmp_path).glob("*.apk")) == [releases[0]["file"]]


def test_pin_is_rolled_back_when_the_manifest_write_fails(tmp_path, monkeypatch, capsys):
    apk, sha = write_apk(tmp_path)
    real = updates_module.replace_with_retry

    def failing(source, target, **kwargs):
        if Path(target).name == "manifest.json":
            raise PermissionError(13, "denied")
        return real(source, target, **kwargs)

    monkeypatch.setattr(updates_module, "replace_with_retry", failing)
    code, _, err = run_cli(tmp_path, capsys, *publish_args(apk, sha, "0.1.0", 100, "--pin-cert", FP_A))
    assert code == 1 and err.startswith("error: ") and str(tmp_path) not in err
    folder = updates_dir(tmp_path)
    assert not (folder / "policy.json").exists() and not (folder / "manifest.json").exists()
    assert not list(folder.glob("*.apk")) and not [p for p in folder.iterdir() if p.name.endswith(".tmp")]
    # a later publish can pin a different certificate: nothing stale was left behind
    monkeypatch.setattr(updates_module, "replace_with_retry", real)
    other, osha = write_apk(tmp_path, "o.apk", cert=CERT_B)
    assert run_cli(tmp_path, capsys, *publish_args(other, osha, "0.1.0", 100, "--pin-cert", FP_B))[0] == 0
    assert UpdateStore(tmp_path / "config/local/mobile_api").pinned_certificate() == FP_B


@pytest.mark.parametrize("value", [
    "2026-11-13 15:00:00", "2026-11-13T15:00:00", "2026-11-13T15:00:00+00:00", "2026-13-13T15:00:00Z",
    "2026-11-13T25:00:00Z", "26-11-13T15:00:00Z", "2026-11-13T15:00:00.5Z", "yesterday", "", None, 5,
])
def test_invalid_published_at_fails_closed(api, value):
    publish_release(api.root)
    token = api.tokens()["access_token"]
    manifest = updates_dir(api.root) / "manifest.json"
    data = json.loads(manifest.read_text())
    data["releases"][0]["published_at_utc"] = value
    manifest.write_text(json.dumps(data))
    for path in (update_url(1), "/api/v1/mobile/android/apk/200"):
        status, body, _ = api.request("GET", path, token=token)
        assert (status, body) == (503, {"error": "BUSY"})


def test_symlinked_apk_is_refused_without_leaking_paths(api, tmp_path):
    publish_release(api.root, "0.1.0", 100, payload=b"1")
    publish_release(api.root, "0.2.0", 200, payload=b"2")
    token = api.tokens()["access_token"]
    folder = updates_dir(api.root)
    target = folder / "m3m3-android-0.2.0.apk"
    outside = tmp_path / "outside.apk"
    outside.write_bytes(target.read_bytes())
    for destination in (outside, folder / "m3m3-android-0.1.0.apk"):
        target.unlink()
        try:
            target.symlink_to(destination)
        except (OSError, NotImplementedError):
            pytest.skip("symlinks are not available")
        status, body, _ = apk_request(api, "GET", 200, token)
        assert (status, body) == (503, {"error": "BUSY"})
        assert str(tmp_path) not in json.dumps(body)
    target.unlink()
    assert apk_request(api, "GET", 200, token)[1] == {"error": "APK_NOT_FOUND"}


def test_cross_release_file_name_is_refused(api):
    publish_release(api.root, "0.1.0", 100, payload=b"1")
    publish_release(api.root, "0.2.0", 200, payload=b"2")
    token = api.tokens()["access_token"]
    manifest = updates_dir(api.root) / "manifest.json"
    data = json.loads(manifest.read_text())
    for release in data["releases"]:
        if release["version_code"] == 200:
            release["file"] = "m3m3-android-0.1.0.apk"  # well-formed name, but another release's file
    manifest.write_text(json.dumps(data))
    status, body, _ = apk_request(api, "GET", 200, token)
    assert (status, body) == (503, {"error": "BUSY"})
    assert apk_request(api, "GET", 100, token)[0] == 200  # the other release is unaffected
    assert api.request("GET", update_url(1), token=token)[0] == 200  # update check still works


def _read_slowly(port, token, version, delay, per_read, total_seconds):
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    sock.settimeout(5)
    sock.connect(("127.0.0.1", port))
    sock.sendall(f"GET /api/v1/mobile/android/apk/{version} HTTP/1.0\r\nAuthorization: Bearer {token}\r\n\r\n".encode())
    received, deadline = 0, time.monotonic() + total_seconds
    try:
        while time.monotonic() < deadline:
            chunk = sock.recv(per_read)
            if not chunk:
                break
            received += len(chunk)
            time.sleep(delay)
    except (OSError, socket.timeout):
        pass
    finally:
        sock.close()
    return received


def test_trickling_reader_is_dropped_by_minimum_rate(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "DOWNLOAD_RATE_GRACE", 0.5)
    monkeypatch.setattr(server_module, "DOWNLOAD_MIN_RATE", 10.0 ** 9)  # nobody can keep this rate
    api = Api(tmp_path)
    size = write_big_release(tmp_path)
    try:
        token = new_token(api)
        _read_slowly(api.port, token, 900, delay=0.02, per_read=4096, total_seconds=15)
        assert wait_for(lambda: audit_events(api, "apk_download"))
        event = audit_events(api, "apk_download")[0]
        assert event["completed"] is False and 0 < event["bytes_sent"] < size
        assert api.request("GET", "/api/v1/capabilities")[0] == 200
        assert apk_request(api, "GET", 900, token, {"Range": "bytes=0-4"})[0] == 206  # slot free
    finally:
        api.close()


def test_download_is_dropped_at_the_total_deadline(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "DOWNLOAD_MAX_SECONDS", 1.0)
    monkeypatch.setattr(server_module, "DOWNLOAD_MIN_RATE", 0.0)
    api = Api(tmp_path)
    size = write_big_release(tmp_path)
    try:
        token = new_token(api)
        started = time.monotonic()
        _read_slowly(api.port, token, 900, delay=0.02, per_read=4096, total_seconds=15)
        assert time.monotonic() - started < 12
        assert wait_for(lambda: audit_events(api, "apk_download"))
        event = audit_events(api, "apk_download")[0]
        assert event["completed"] is False and 0 < event["bytes_sent"] < size
    finally:
        api.close()


def test_fast_reader_is_unaffected_by_rate_and_deadline_rules(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "DOWNLOAD_RATE_GRACE", 0.0)
    monkeypatch.setattr(server_module, "DOWNLOAD_MIN_RATE", 1024.0)
    api = Api(tmp_path)
    release, data = publish_release(tmp_path, payload=os.urandom(2_000_000))
    try:
        token = new_token(api)
        status, body, _ = apk_request(api, "GET", 200, token)
        assert status == 200 and body == data
    finally:
        api.close()


def test_read_error_mid_download_just_closes_the_connection(tmp_path, monkeypatch):
    api = Api(tmp_path)
    size = write_big_release(tmp_path, 8)
    real_open = UpdateStore.open_apk

    class Flaky:
        def __init__(self, handle):
            self.handle, self.reads = handle, 0

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.handle.close()

        def fileno(self):
            return self.handle.fileno()

        def seek(self, *args):
            return self.handle.seek(*args)

        def read(self, count):
            self.reads += 1
            if self.reads == 3:
                raise OSError(5, "injected read error")
            return self.handle.read(count)

    monkeypatch.setattr(UpdateStore, "open_apk", lambda self, release: Flaky(real_open(self, release)))
    try:
        token = new_token(api)
        raw = _raw(api.port, f"GET /api/v1/mobile/android/apk/900 HTTP/1.0\r\nAuthorization: Bearer {token}\r\n\r\n".encode(), timeout=10)
        head, _, body = raw.partition(b"\r\n\r\n")
        assert b" 200 " in head.split(b"\r\n")[0]
        assert 0 < len(body) < size and set(body) == {0}  # only file bytes, no JSON error in the stream
        assert b"error" not in body
        assert wait_for(lambda: audit_events(api, "apk_download"))
        assert audit_events(api, "apk_download")[0]["completed"] is False
        monkeypatch.undo()
        assert apk_request(api, "GET", 900, token, {"Range": "bytes=0-4"})[0] == 206
    finally:
        api.close()
