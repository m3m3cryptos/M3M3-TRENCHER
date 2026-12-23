"""Compatibility entrypoint for the canonical ML training boundary."""
from __future__ import annotations
import sys
from m3m3.ml.training import train

if __name__ == "__main__":
    raise SystemExit(train(*sys.argv[1:]))
