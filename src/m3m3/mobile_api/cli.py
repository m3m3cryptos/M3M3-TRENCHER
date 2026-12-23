"""Command line: serve the API and administer users and sessions."""
from __future__ import annotations

import argparse
import getpass
import re
from pathlib import Path
import ssl
import sys

from ..dashboard.fixture_v1 import FixtureReadModelV1
from ..dashboard.read_model_v1 import DashboardReadModelV1
from .auth import AuthService, StateError, state_dir_for
from .sanitize import PathSanitizer
from .updates import UpdateError, UpdateStore
from .server import DEFAULT_HOST, DEFAULT_PORT, make_server


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="m3m3-mobile-api")
    sub = parser.add_subparsers(dest="command", required=True)
    root_args = argparse.ArgumentParser(add_help=False)
    root_args.add_argument("--repository-root", type=Path, default=Path.cwd())

    serve = sub.add_parser("serve", parents=[root_args], help="run the read-only API in the foreground")
    serve.add_argument("--mode", choices=("real", "fixture"), default="real")
    serve.add_argument("--run-id")
    serve.add_argument("--fixture", type=Path)
    serve.add_argument("--host", default=DEFAULT_HOST)
    serve.add_argument("--port", type=int, default=DEFAULT_PORT)
    serve.add_argument("--tls-cert", type=Path)
    serve.add_argument("--tls-key", type=Path)

    user = sub.add_parser("user", help="manage API users")
    usub = user.add_subparsers(dest="user_command", required=True)
    for name in ("add", "passwd", "disable", "enable"):
        p = usub.add_parser(name, parents=[root_args])
        p.add_argument("username")
    usub.add_parser("list", parents=[root_args])

    sessions = sub.add_parser("sessions", help="inspect or revoke sessions")
    ssub = sessions.add_subparsers(dest="sessions_command", required=True)
    ssub.add_parser("list", parents=[root_args])
    revoke = ssub.add_parser("revoke", parents=[root_args])
    revoke.add_argument("prefix", nargs="?")
    revoke.add_argument("--all", action="store_true", dest="everything")

    publish = sub.add_parser("publish-apk", parents=[root_args], help="publish a signed Android APK for self-update")
    publish.add_argument("apk", type=Path)
    publish.add_argument("--version-name", required=True)
    publish.add_argument("--version-code", required=True, type=int)
    digest = publish.add_mutually_exclusive_group(required=True)
    digest.add_argument("--sha256")
    digest.add_argument("--sha256-file", type=Path, help="release .sha256 file: '<hex>  <name>'")
    publish.add_argument("--mandatory", action="store_true")
    publish.add_argument("--minimum-version-code", type=int)
    publish.add_argument("--notes", default="")
    publish.add_argument("--pin-cert", help="pin the signing certificate SHA-256 (first publish only)")

    updates = sub.add_parser("updates", help="inspect or withdraw published Android releases")
    usub2 = updates.add_subparsers(dest="updates_command", required=True)
    usub2.add_parser("list", parents=[root_args])
    withdraw = usub2.add_parser("withdraw", parents=[root_args])
    withdraw.add_argument("version_code", type=int)
    withdraw.add_argument("--delete-file", action="store_true")
    return parser


def _read_sha256_file(path: Path) -> str:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        raise UpdateError("cannot read the SHA-256 file") from None
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    token = lines[0].split()[0] if lines else ""
    if len(lines) != 1 or not re.fullmatch(r"[0-9a-fA-F]{64}", token):
        raise UpdateError("SHA-256 file must hold one line: <64 hex>  <name>")
    return token.lower()


def _updates_command(args: argparse.Namespace) -> int:
    store = UpdateStore(state_dir_for(args.repository_root))
    if args.command == "publish-apk":
        digest = args.sha256 if args.sha256 is not None else _read_sha256_file(args.sha256_file)
        release = store.publish(
            args.apk, version_name=args.version_name, version_code=args.version_code,
            sha256=digest.strip(), mandatory=args.mandatory,
            minimum_version_code=args.minimum_version_code, notes=args.notes, pin_cert=args.pin_cert,
        )
        print(
            f"published {release['version_name']} code={release['version_code']} "
            f"size={release['size_bytes']} sha256={release['sha256']} "
            f"mandatory={'yes' if release['mandatory'] else 'no'} "
            f"minimum_version_code={release['minimum_version_code']}"
        )
        return 0
    if args.updates_command == "list":
        for row in store.releases():
            print("\t".join((
                str(row["version_code"]), row["version_name"], str(row["size_bytes"]),
                "mandatory" if row["mandatory"] else "optional", str(row["minimum_version_code"]),
                row["published_at_utc"], row["sha256"],
            )))
        return 0
    row = store.withdraw(args.version_code, delete_file=args.delete_file)
    print(f"withdrawn {row['version_name']} code={row['version_code']} file={'deleted' if args.delete_file else 'kept'}")
    return 0


def _prompt_new_password() -> str:
    first = getpass.getpass("Password: ")
    second = getpass.getpass("Repeat password: ")
    if first != second:
        raise StateError("passwords do not match")
    return first


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command in ("publish-apk", "updates"):
            return _updates_command(args)
        auth = AuthService(state_dir_for(args.repository_root))
        if args.command == "serve":
            return _serve(args, auth)
        if args.command == "user":
            if args.user_command == "add":
                print(f"user added: {auth.add_user(args.username, _prompt_new_password())}")
            elif args.user_command == "passwd":
                auth.set_password(args.username, _prompt_new_password())
                print("password changed; sessions revoked")
            elif args.user_command == "disable":
                auth.set_disabled(args.username, True)
                print("user disabled; sessions revoked")
            elif args.user_command == "enable":
                auth.set_disabled(args.username, False)
                print("user enabled")
            else:
                for row in auth.list_users():
                    print(f"{row['username']}\t{'disabled' if row['disabled'] else 'active'}\t{row['created_at']}")
            return 0
        if args.sessions_command == "list":
            for row in auth.list_sessions():
                print("\t".join((row["session_id"], row["username"], row["state"], row["created_at"], row["refresh_expires_at"])))
            return 0
        if bool(args.prefix) == bool(args.everything):
            raise StateError("give either a session id prefix or --all")
        print(f"revoked: {auth.revoke_sessions(args.prefix, everything=args.everything)}")
        return 0
    except StateError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    except OSError as error:  # never a traceback or a local path
        print(f"error: cannot access state files: {error.strerror or type(error).__name__}", file=sys.stderr)
        return 1


def _serve(args: argparse.Namespace, auth: AuthService) -> int:
    root = args.repository_root.resolve()
    if bool(args.tls_cert) != bool(args.tls_key):
        raise StateError("--tls-cert and --tls-key must be given together")
    for label, path in (("certificate", args.tls_cert), ("key", args.tls_key)):
        if path is not None and not path.is_file():
            raise StateError(f"TLS {label} file not found or not a file")
    model = (
        FixtureReadModelV1(args.fixture) if args.mode == "fixture"
        else DashboardReadModelV1(root, args.run_id)
    )
    try:
        server = make_server(
            model, auth, args.host, args.port, tls_cert=args.tls_cert, tls_key=args.tls_key,
            sanitizer=PathSanitizer([root]),
        )
    except ssl.SSLError as error:
        raise StateError(f"cannot load TLS certificate/key: {error.reason or error}") from None
    except OSError as error:
        raise StateError(f"cannot bind {args.host}:{args.port}: {error.strerror or type(error).__name__}") from None
    scheme = "https" if args.tls_cert else "http"
    print(
        f"M3M3 mobile API mode={args.mode} instance_id={auth.instance_id()} "
        f"tls={'on' if args.tls_cert else 'off'} url={scheme}://{args.host}:{server.server_port}",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
