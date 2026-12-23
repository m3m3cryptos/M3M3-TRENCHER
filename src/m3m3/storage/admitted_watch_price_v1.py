"""Read-only point-in-time access to target prices kept out of decision intake."""

from contextlib import closing
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
import sqlite3

from m3m3.decision.outcome_observation_contract_v1 import WATCH_SOURCE_V1, OutcomeEvidencePointV1
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc
from m3m3.market_watch.admitted_v1 import COINGECKO_DEMO_PROVIDER, FIXTURE_PROVIDER, WatchedPriceV1, WatchedTokenV1


class AdmittedWatchPriceReaderV1:
    def __init__(self, path: Path, *, immutable: bool = False):
        self.path = path
        options = "?mode=ro&immutable=1" if immutable else "?mode=ro"
        self.db = sqlite3.connect(path.resolve().as_uri() + options, uri=True, timeout=1)
        try:
            self.db.execute("SELECT available_at FROM admitted_watch_price_v1 LIMIT 0")
            self.provider = FIXTURE_PROVIDER
            if self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='admitted_watch_provider_v1'",
            ).fetchone():
                row = self.db.execute(
                    "SELECT provider FROM admitted_watch_provider_v1 WHERE singleton=1",
                ).fetchone()
                if row is None or row[0] not in (FIXTURE_PROVIDER, COINGECKO_DEMO_PROVIDER):
                    raise ValueError("ADMITTED_WATCH_PROVIDER_IDENTITY_INVALID")
                self.provider = row[0]
        except BaseException:
            self.db.close()
            raise

    def first_at_or_after(
        self, *, chain: str, network: str, token_address: str, at_utc: str,
        tolerance_seconds: int, available_through_utc: str,
    ) -> OutcomeEvidencePointV1 | None:
        start = canonical_utc(at_utc)
        boundary = canonical_utc(available_through_utc)
        upper = canonical_utc((parse_utc(start) + timedelta(seconds=tolerance_seconds)).isoformat())
        row = self.db.execute("""
            SELECT observed_at,available_at,price_usd,source_digest
            FROM admitted_watch_price_v1
            WHERE chain=? AND network=? AND address=? AND observed_at BETWEEN ? AND ? AND available_at<=?
              AND observed_at<=available_at
            ORDER BY observed_at LIMIT 1
        """, (chain, network, token_address, start, upper, boundary)).fetchone()
        if row is None:
            return None
        observed, available, price, raw_digest = row
        validated = WatchedPriceV1(WatchedTokenV1(chain, network, token_address), observed,
                                   Decimal(price), raw_digest)
        digest = canonical_digest([WATCH_SOURCE_V1, self.provider, chain, network, token_address,
                                   observed, available, price, raw_digest])
        return OutcomeEvidencePointV1(
            digest, WATCH_SOURCE_V1, self.provider, digest, chain, network, token_address,
            observed, validated.price_usd, None, None,
        )

    def changes_after(self, rowid: int, boundary: str, *, limit: int):
        # Writer reservations prevent backward-clock publication. Stop at the
        # first unavailable row so an earlier capture boundary can resume it.
        with closing(self.db.execute("""
            SELECT rowid,chain,network,address,observed_at,available_at
            FROM admitted_watch_price_v1 WHERE rowid>? ORDER BY rowid LIMIT ?
        """, (rowid, limit))) as rows:
            changes = []
            for sequence, chain, network, address, observed, available in rows:
                if available > boundary:
                    break
                changes.append((sequence, chain, network, address, observed, available))
        return changes

    def close(self) -> None:
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()
