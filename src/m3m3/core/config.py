"""Canonical runtime configuration boundary.

Environment parsing and runtime paths live here. Legacy ``scanner.config``
remains a compatibility facade so existing entrypoints keep working while new
modules have one stable configuration home.
"""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_DIR = Path(__file__).resolve().parents[3]
ENV_FILE = PROJECT_DIR / ".env"


def _load_local_env() -> bool:
    """Load only the repository-root .env, preserving the process environment."""
    return load_dotenv(dotenv_path=ENV_FILE, override=False)


_load_local_env()

DATA_DIR = PROJECT_DIR / "data"
DB_PATH = Path(os.getenv("M3M3_DB_PATH", str(DATA_DIR / "trenches.db")).strip()).expanduser()
RAW_DIR = DATA_DIR / "raw"
DATASET_DIR = DATA_DIR / "dataset"
VALIDATION_DIR = DATA_DIR / "validation"
TRAINING_DIR = DATA_DIR / "training"
ANALYSIS_DIR = TRAINING_DIR / "analysis"
PERFORMANCE_DIR = DATA_DIR / "performance"
FEATURES_DIR = DATA_DIR / "features"
NORMALIZED_DIR = DATA_DIR / "normalized"
SCORED_DIR = DATA_DIR / "scored"
SIGNALS_DIR = DATA_DIR / "signals"
BACKTEST_DIR = DATA_DIR / "backtest"

GMGN_CLI = os.getenv("GMGN_CLI", "gmgn-cli.cmd")
GMGN_API_KEY = os.getenv("GMGN_API_KEY", "")
SOLANA_RPC_URL = os.getenv("SOLANA_RPC_URL", "")
ROBINHOOD_RPC_URL = os.getenv("ROBINHOOD_RPC_URL", "")

TRACKING_HOURS = int(os.getenv("TRACKING_HOURS", "24"))
CYCLE_INTERVAL_SECONDS = int(os.getenv("CYCLE_INTERVAL_SECONDS", "60"))
REQUEST_DELAY_SECONDS = float(os.getenv("REQUEST_DELAY_SECONDS", "2.0"))
MAX_TOKENS_PER_CYCLE = int(os.getenv("MAX_TOKENS_PER_CYCLE", "20"))

MIN_TRACKING_MARKET_CAP = float(os.getenv("MIN_TRACKING_MARKET_CAP", "6000"))
MAX_TRENCHER_MARKET_CAP = float(os.getenv("MAX_TRENCHER_MARKET_CAP", "2000000"))

VERY_YOUNG_MINUTES = int(os.getenv("VERY_YOUNG_MINUTES", "2"))
YOUNG_MINUTES = int(os.getenv("YOUNG_MINUTES", "10"))
MEDIUM_MINUTES = int(os.getenv("MEDIUM_MINUTES", "30"))
OLD_MINUTES = int(os.getenv("OLD_MINUTES", "360"))

VERY_YOUNG_INTERVAL = int(os.getenv("VERY_YOUNG_INTERVAL", "5"))
YOUNG_INTERVAL = int(os.getenv("YOUNG_INTERVAL", "20"))
MEDIUM_INTERVAL = int(os.getenv("MEDIUM_INTERVAL", "60"))
OLD_INTERVAL = int(os.getenv("OLD_INTERVAL", "300"))

VERY_YOUNG_BUDGET = int(os.getenv("VERY_YOUNG_BUDGET", "9"))
YOUNG_BUDGET = int(os.getenv("YOUNG_BUDGET", "5"))
MEDIUM_BUDGET = int(os.getenv("MEDIUM_BUDGET", "3"))
OLD_BUDGET = int(os.getenv("OLD_BUDGET", "2"))
ANCIENT_BUDGET = int(os.getenv("ANCIENT_BUDGET", "1"))
ANCIENT_INTERVAL = int(os.getenv("ANCIENT_INTERVAL", "3600"))


def subprocess_environment() -> dict[str, str]:
    """Return environment for external acquisition processes."""
    env = os.environ.copy()
    for key, value in {
        "GMGN_API_KEY": GMGN_API_KEY,
        "SOLANA_RPC_URL": SOLANA_RPC_URL,
        "ROBINHOOD_RPC_URL": ROBINHOOD_RPC_URL,
    }.items():
        if value:
            env[key] = value
    return env
