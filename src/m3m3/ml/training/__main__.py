from __future__ import annotations

import sys

from .trainer import train


if __name__ == "__main__":
    raise SystemExit(train(*sys.argv[1:]))
