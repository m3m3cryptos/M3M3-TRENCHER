"""Best-effort shadow telemetry, outside the decision journals and replay proofs."""
from dataclasses import dataclass
import json
import os
from pathlib import Path

from m3m3.decision.signal_contract_v1 import parse_utc


LOG_ENV = "M3M3_CHANNEL_BYTES_DIR"
GECKO = "geckoterminal_discovery"
GMGN = "gmgn_discovery"
PRICE = "geckoterminal_price_reference"
LIQUIDITY = "geckoterminal_liquidity_verification"
DISCARDED = {
    GECKO: "Canonical full payload on persisted observations. Wire formatting and unpersisted reads are lost.",
    GMGN: "Only canonical tokens. Envelope, other categories, rejected rows and rows past the local cap can be lost.",
    PRICE: "Baseline projection drops volume, transactions, changes, valuation, other relationships and extra pools.",
    LIQUIDITY: "Full decoded UTF-8 page retained. Failed or oversized reads can be lost.",
}
FIELDS = ("requests_made", "bytes_received", "original_bytes_kept", "additional_original_bytes",
          "exact_body_append_bytes", "new_original_bytes_kept", "mirrored_bytes")


def _path(directory, channel):
    return directory / f"channel-bytes-v1-{channel}.jsonl"


@dataclass
class Transfer:
    """One live read. The owning writer publishes counts only after its transaction."""
    directory: Path
    channel: str
    requests: int = 0
    received: int = 0
    kept: int = 0
    mirrored: int = 0

    def append(self, *, committed=False, full_payload=False):
        if not self.requests:
            return  # cache hit, skipped poll or denied shared permit
        kept = self.kept if committed else 0
        mirror = self.mirrored if committed else 0
        # Compare with pre-option retention. A separate exact archive would
        # also need Gecko discovery bodies already represented as canonical JSON.
        additional = 0 if committed and full_payload else self.received
        exact = additional if self.channel == LIQUIDITY else self.received
        added = self.received if committed and self.channel == PRICE else 0
        values = (self.requests, self.received, kept, additional, exact, added, mirror)
        try:
            self.directory.mkdir(exist_ok=True, parents=True)
            with _path(self.directory, self.channel).open("ab") as stream:
                stream.write((json.dumps(dict(zip(FIELDS, values))) + "\n").encode())
        except OSError:
            # A diagnostic write must never roll back evidence or change backoff.
            pass


def discovery_transfer(channel):
    directory = os.getenv(LOG_ENV)
    return Transfer(Path(directory), channel) if directory else None


def summary(root, start, cutoff):
    """Project measured rates over wall time. Missing/corrupt logs are not zero demand."""
    try:
        seconds = (parse_utc(cutoff) - parse_utc(start)).total_seconds()
    except (TypeError, ValueError, AttributeError, OverflowError):
        seconds = None
    channels = {}
    for channel, discarded in DISCARDED.items():
        counts = dict.fromkeys(FIELDS, 0)
        status = "NO_RECORDS"
        try:
            with _path(root / "logs", channel).open("rb") as stream:
                while line := stream.readline(1024):
                    if not line.endswith(b"\n"):
                        raise ValueError("partial or oversized transfer")
                    row = json.loads(line)
                    if (not isinstance(row, dict) or row.keys() != counts.keys()
                            or any(type(n) is not int or not 0 <= n < 2**63 for n in row.values())):
                        raise ValueError("invalid transfer")
                    for key in counts:
                        counts[key] += row[key]
                    status = "MEASURED"
        except FileNotFoundError:
            status = "NO_RECORDS"
        except (OSError, ValueError, RecursionError):
            status = "INCOMPLETE"
        projections = {}
        if status == "MEASURED" and seconds and seconds > 0:
            for label, hours in (("24h", 24), ("7d", 168)):
                projections[label] = {k: round(n * hours * 3600 / seconds) for k, n in counts.items()}
        channels[channel] = {"status": status, **counts, "baseline_discarded": discarded,
                             "estimates": projections}
    return {"version": "channel-bytes/v1", "elapsed_seconds": seconds, "channels": channels}
