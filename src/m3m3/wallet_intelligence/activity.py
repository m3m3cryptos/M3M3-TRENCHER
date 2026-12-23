"""Deterministic observed flows, never inferred balances or wallet scores."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, localcontext
from typing import Iterable

from m3m3.events import CanonicalWalletEventV1


def activity_timeline(events: Iterable[CanonicalWalletEventV1], *, chain: str | None = None,
                      wallet: str | None = None, token: str | None = None) -> tuple[CanonicalWalletEventV1, ...]:
    """Deduplicate exact replays; reject conflicting observations of an identity."""
    unique: dict[str, CanonicalWalletEventV1] = {}
    for event in events:
        if ((chain is not None and event.chain != chain)
                or (wallet is not None and event.wallet_address != wallet)
                or (token is not None and event.token_address != token)):
            continue
        previous = unique.get(event.event_id)
        if previous is not None and previous != event:
            raise ValueError("conflicting observations require explicit resolution")
        unique[event.event_id] = event
    return tuple(sorted(unique.values(), key=lambda e: (e.block_timestamp_utc, e.event_id)))


def _sum(values: list[Decimal | None]) -> Decimal | None:
    if any(value is None for value in values):
        return None
    known = [value for value in values if value is not None]
    if not known:
        return Decimal(0)
    # Exact sum independent of the caller's decimal precision.
    with localcontext() as context:
        context.prec = max(1, max(v.adjusted() for v in known) - min(v.as_tuple().exponent for v in known)
                           + len(str(len(known))) + 3)
        return sum(known, Decimal(0))


@dataclass(frozen=True)
class WalletActivityV1:
    chain: str
    wallet: str
    token: str | None
    buy_volume_usd: Decimal | None
    sell_volume_usd: Decimal | None
    net_flow_usd: Decimal | None
    net_token_flow: Decimal | None
    first_seen: str | None
    last_seen: str | None
    activity_count: int
    unique_tokens: tuple[str, ...]
    timeline: tuple[CanonicalWalletEventV1, ...]


def wallet_activity(events: Iterable[CanonicalWalletEventV1], *, chain: str,
                    wallet: str, token: str | None = None) -> WalletActivityV1:
    """USD net flow = BUY minus SELL (positive means investment into tokens).

    Transfers have no trade volume. Token flow includes transfers and is only
    defined for a single requested token. No opening balance is assumed.
    Empty observed sets have zero volume; unknown contributing values poison
    their aggregate. First/last seen refer to event time, not ingestion time.
    """
    timeline = activity_timeline(events, chain=chain, wallet=wallet, token=token)
    buys = [e.usd_value for e in timeline if e.event_type == "BUY"]
    sells = [e.usd_value for e in timeline if e.event_type == "SELL"]
    signed_usd = [e.usd_value if e.event_type == "BUY" or e.usd_value is None else e.usd_value.copy_negate()
                  for e in timeline if e.event_type in {"BUY", "SELL"}]
    signed_tokens = [e.token_amount if e.event_type in {"BUY", "TRANSFER_IN"} or e.token_amount is None
                     else e.token_amount.copy_negate() for e in timeline]
    return WalletActivityV1(
        chain, wallet, token, _sum(buys), _sum(sells), _sum(signed_usd),
        _sum(signed_tokens) if token is not None else None,
        timeline[0].block_timestamp_utc if timeline else None,
        timeline[-1].block_timestamp_utc if timeline else None,
        len(timeline), tuple(sorted({e.token_address for e in timeline})), timeline,
    )
