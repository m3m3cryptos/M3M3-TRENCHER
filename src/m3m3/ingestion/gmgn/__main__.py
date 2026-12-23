"""CLI for canonical GMGN discovery and initial acquisition."""
from __future__ import annotations

import argparse

from .acquisition import acquire_all
from .discovery import CHAINS


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--chain", choices=CHAINS, action="append")
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--raw-dir", default=None)
    args = parser.parse_args(argv)
    if args.limit < 1:
        parser.error("--limit must be >= 1")

    chains = tuple(args.chain or CHAINS)
    total = 0
    for chain in chains:
        try:
            result = acquire_all(
                chains=(chain,),
                limit=args.limit,
                raw_dir=args.raw_dir,
            )[chain]
            total += result.persisted
            print(f"[{chain.upper()}] Tokens recibidos: {result.discovered}")
            print(f"[{chain.upper()}] Normalizados: {result.normalized}")
            print(f"[{chain.upper()}] Guardados en SQLite: {result.persisted}")
            print(f"[{chain.upper()}] Duplicados: {result.duplicate}")
            print(f"[{chain.upper()}] Inválidos: {result.invalid}")
            print(f"[{chain.upper()}] RAW: {result.raw_file}")
        except Exception as exc:
            print(f"[{chain.upper()}] ERROR: {exc}")
            continue
    print(f"Acquisition completada: {total} snapshots nuevos")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
