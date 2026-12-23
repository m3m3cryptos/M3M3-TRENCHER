"""Offline outcome materialization from immutable decisions and fused evidence."""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal, localcontext
import json
from pathlib import Path
import sqlite3
from typing import TYPE_CHECKING

from m3m3.decision.adapters.common_v1 import CHAIN_ALIASES, canonical_source_chain
from m3m3.decision.shadow_decision_ledger_contract_v1 import ShadowDecisionLedgerEntryV1
from m3m3.decision.signal_contract_v1 import canonical_digest, canonical_utc, parse_utc
from m3m3.storage.fused_v1 import FUSED_AVAILABLE_SQL, FUSED_PRICE_TIME_SQL

from .outcome_observation_contract_v1 import (
    CANONICAL_FUSED_SOURCE_V1,
    WATCH_TARGET_SOURCES_V1,
    OutcomeEvidencePointV1,
    OutcomeObservationPolicyV1,
    OutcomeObservationStatusV1,
    OutcomeObservationV1,
    OutcomeReplayReportV1,
    OutcomeReplayStatusV1,
)

if TYPE_CHECKING:
    from m3m3.storage.admitted_watch_price_v1 import AdmittedWatchPriceReaderV1


class FusedOutcomeEvidenceErrorV1(ValueError):
    """The fused source exists but violates its durable identity/contract."""


class OutcomeObservationEvaluationCrashV1(RuntimeError):
    """Test-only interruption at an explicit evaluation phase."""


def _datetime_utc(value) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


class FusedMarketEvidenceReaderV1:
    """Read-only, point-in-time reader for canonical fused snapshots."""

    _NAMESPACES = {
        "solana": ("SOL", "sol", "solana", "solana:mainnet"),
        "robinhood": ("ROBINHOOD", "robinhood", "robinhood:mainnet"),
    }

    def __init__(self, path: str | Path, *, strict_evidence: bool = False):
        self.path = Path(path)
        self.strict_evidence = strict_evidence
        self._connection = sqlite3.connect(
            f"file:{self.path.resolve().as_posix()}?mode=ro", uri=True,
        )
        self._connection.row_factory = sqlite3.Row
        table = self._connection.execute(
            """SELECT 1 FROM sqlite_master
               WHERE type='table' AND name='fused_v1_snapshots'"""
        ).fetchone()
        if table is None:
            self.close()
            raise FusedOutcomeEvidenceErrorV1("fused_v1_snapshots table is missing")

    def _namespaces(self, chain: str) -> tuple[str, ...]:
        canonical = canonical_source_chain(chain)
        try:
            return self._NAMESPACES[canonical]
        except KeyError as exc:
            raise FusedOutcomeEvidenceErrorV1("unsupported fused evidence chain") from exc

    @property
    def snapshot_head(self) -> int:
        return self._connection.execute("SELECT COALESCE(MAX(rowid),0) FROM fused_v1_snapshots").fetchone()[0]

    def snapshot_changes_after(self, rowid: int, head: int, *, limit: int):
        return self._connection.execute(
            f"""SELECT rowid,address,chain,julianday({FUSED_PRICE_TIME_SQL}),{FUSED_AVAILABLE_SQL}
                 FROM fused_v1_snapshots WHERE rowid>? AND rowid<=? ORDER BY rowid LIMIT ?""",
            (rowid, head, limit),
        ).fetchall()

    @classmethod
    def snapshot_chains(cls) -> dict[str, tuple[str, ...]]:
        return {source: tuple(dict.fromkeys((chain, *(alias for alias, canonical in CHAIN_ALIASES.items()
                                                     if canonical == chain))))
                for chain, sources in cls._NAMESPACES.items() for source in sources}

    @staticmethod
    def _metric(payload: dict, name: str) -> Decimal | None:
        feature = payload.get("features", {}).get(name)
        if not isinstance(feature, dict) or feature.get("availability") != "VALUE":
            return None
        if feature.get("unit") != "USD":
            raise FusedOutcomeEvidenceErrorV1(f"{name} must use USD")
        value = feature.get("value")
        if isinstance(value, bool) or value is None:
            raise FusedOutcomeEvidenceErrorV1(f"{name} value is invalid")
        try:
            result = Decimal(str(value))
        except Exception as exc:
            raise FusedOutcomeEvidenceErrorV1(f"{name} value is invalid") from exc
        if not result.is_finite() or result < 0:
            raise FusedOutcomeEvidenceErrorV1(f"{name} must be finite and nonnegative")
        return result

    @classmethod
    def _point(
        cls, row: sqlite3.Row, *, chain: str, network: str,
        token_address: str,
    ) -> OutcomeEvidencePointV1:
        try:
            payload = json.loads(row["snapshot_json"])
            identity = payload["identity"]
            provenance = payload["provenance"]
        except (KeyError, TypeError, json.JSONDecodeError) as exc:
            raise FusedOutcomeEvidenceErrorV1("fused snapshot payload is invalid") from exc
        if (
            canonical_source_chain(identity["chain"]) != canonical_source_chain(chain)
            or identity["address"] != token_address
            or identity["snapshot_id"] != row["snapshot_id"]
        ):
            raise FusedOutcomeEvidenceErrorV1("fused snapshot identity mismatch")
        if canonical_utc(payload["time"]["fused_at_utc"]) != canonical_utc(row["fused_at_utc"]):
            raise FusedOutcomeEvidenceErrorV1("fused snapshot timestamp mismatch")
        price = payload.get("features", {}).get("price_usd", {})
        observed = price.get("source_observed_at") or row["fused_at_utc"]
        available = payload["time"].get("available_at_utc") or row["fused_at_utc"]
        if not parse_utc(observed) <= parse_utc(row["fused_at_utc"]) <= parse_utc(available):
            raise FusedOutcomeEvidenceErrorV1("fused price chronology mismatch")
        return OutcomeEvidencePointV1(
            str(row["snapshot_id"]), CANONICAL_FUSED_SOURCE_V1,
            str(provenance["fusion_version"]), canonical_digest(payload),
            canonical_source_chain(chain), network.lower(), token_address,
            observed, cls._metric(payload, "price_usd"),
            cls._metric(payload, "market_cap_usd"),
            cls._metric(payload, "liquidity_usd"),
            source_observation_id=price.get("source_observation_id") if price.get("source_digest") else None,
            available_at_utc=available if price.get("source_digest") else None,
        )

    def first_at_or_after(
        self, *, chain: str, network: str, token_address: str,
        at_utc: str, tolerance_seconds: int,
        available_through_utc: str | None = None,
    ) -> OutcomeEvidencePointV1 | None:
        lower = canonical_utc(at_utc)
        if available_through_utc is not None and canonical_utc(available_through_utc) < lower:
            return None
        points = self._points(
            chain=chain, network=network, token_address=token_address, from_utc=lower,
            through_utc=_datetime_utc(parse_utc(lower) + timedelta(seconds=tolerance_seconds)),
            available_through_utc=available_through_utc,
        )
        return next(points, None)

    def series(
        self, *, chain: str, network: str, token_address: str,
        from_utc: str, through_utc: str, available_through_utc: str | None = None,
    ) -> tuple[OutcomeEvidencePointV1, ...]:
        return tuple(self._points(chain=chain, network=network, token_address=token_address,
                                  from_utc=from_utc, through_utc=through_utc,
                                  available_through_utc=available_through_utc))

    def _points(self, *, chain, network, token_address, from_utc, through_utc, available_through_utc):
        start = canonical_utc(from_utc)
        end = canonical_utc(through_utc)
        boundary = canonical_utc(available_through_utc) if available_through_utc is not None else None
        namespaces = self._namespaces(chain)
        placeholders = ",".join("?" for _ in namespaces)
        rows = self._connection.execute(
            f"""SELECT snapshot_id,fused_at_utc,snapshot_json,{FUSED_PRICE_TIME_SQL} AS price_at,
                        {FUSED_AVAILABLE_SQL} AS available_at
                 FROM fused_v1_snapshots
                 WHERE chain IN ({placeholders}) AND address=?
                   AND julianday({FUSED_PRICE_TIME_SQL}) BETWEEN julianday(?) AND julianday(?)
                   AND (? IS NULL OR julianday({FUSED_AVAILABLE_SQL})<=julianday(?))""",
            (*namespaces, token_address, start, end, boundary, boundary),
        )
        eligible = sorted(
            ((canonical_utc(row["price_at"]), canonical_utc(row["available_at"]), row) for row in rows),
            key=lambda item: (item[0], item[1], item[2]["snapshot_id"]),
        )
        selected = set()
        for observed, available, row in eligible:
            # Legacy tolerance windows use the inclusive SQLite julianday
            # bounds above. Provenance V1 also checks the exact source time.
            beyond_boundary = boundary is not None and available > boundary
            if self.strict_evidence and (not start <= observed <= end or beyond_boundary):
                continue
            point = self._point(row, chain=chain, network=network, token_address=token_address)
            if point.available_at_utc is not None and beyond_boundary:
                continue
            identity = point.source_observation_id or point.evidence_id
            if identity not in selected:
                selected.add(identity)
                yield point

    def close(self) -> None:
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


class MissingMarketEvidenceReaderV1:
    """Explicit no-source reader used when no durable market store exists."""

    def first_at_or_after(self, **_kwargs) -> None:
        return None

    def series(self, **_kwargs) -> tuple[OutcomeEvidencePointV1, ...]:
        return ()

    def close(self) -> None:
        return None


def select_target_evidence_v1(evidence, watch_evidence, **window) -> OutcomeEvidencePointV1 | None:
    fused = evidence.first_at_or_after(**window)
    if watch_evidence is None or (fused is not None and fused.price_usd is not None):
        return fused
    return watch_evidence.first_at_or_after(**window)


def _change_ratio(target: Decimal | None, reference: Decimal | None) -> Decimal | None:
    if target is None or reference is None or reference <= 0:
        return None
    with localcontext() as context:
        context.prec = 50
        return (target / reference) - 1


def observe_decision_outcome_v1(
    ledger_entry: ShadowDecisionLedgerEntryV1, *, horizon_seconds: int,
    evidence: FusedMarketEvidenceReaderV1 | MissingMarketEvidenceReaderV1,
    evaluation_boundary_utc: str, recorded_at_utc: str,
    policy: OutcomeObservationPolicyV1 = OutcomeObservationPolicyV1(),
    watch_evidence: AdmittedWatchPriceReaderV1 | None = None,
    supersedes_observation_id: str | None = None,
    _failpoint: str | None = None,
) -> OutcomeObservationV1:
    """Observe one horizon without network calls or decision feedback."""
    if not isinstance(ledger_entry, ShadowDecisionLedgerEntryV1):
        raise TypeError("validated immutable decision ledger entry required")
    if horizon_seconds not in policy.horizons_seconds:
        raise ValueError("horizon is not enabled by the outcome policy")
    if (watch_evidence is not None) != (policy.source_priority == WATCH_TARGET_SOURCES_V1):
        raise ValueError("outcome target reader must match the frozen source policy")
    content = ledger_entry.content
    boundary = canonical_utc(evaluation_boundary_utc)
    recorded = canonical_utc(recorded_at_utc)
    target_at = _datetime_utc(
        parse_utc(content.evaluated_at_utc) + timedelta(seconds=horizon_seconds)
    )
    reference = None
    target = None
    series: tuple[OutcomeEvidencePointV1, ...] = ()
    reasons: set[str] = set()
    status = OutcomeObservationStatusV1.MISSING_INPUT
    price_ratio = market_cap_ratio = liquidity_ratio = None
    maximum_upside_ratio = maximum_drawdown_ratio = None
    if _failpoint == "BEFORE_EVIDENCE_SELECTION":
        raise OutcomeObservationEvaluationCrashV1(_failpoint)
    if parse_utc(boundary) < parse_utc(target_at):
        reasons.add("HORIZON_NOT_REACHED")
    else:
        try:
            reference = evidence.first_at_or_after(
                chain=content.chain, network=content.network,
                token_address=content.token_address, at_utc=content.evaluated_at_utc,
                tolerance_seconds=policy.reference_tolerance_seconds,
                available_through_utc=boundary,
            )
            if _failpoint == "AFTER_REFERENCE_SELECTION":
                raise OutcomeObservationEvaluationCrashV1(_failpoint)
            target = select_target_evidence_v1(
                evidence, watch_evidence,
                chain=content.chain, network=content.network,
                token_address=content.token_address, at_utc=target_at,
                tolerance_seconds=policy.target_tolerance_seconds,
                available_through_utc=boundary,
            )
            if reference is None:
                reasons.add("REFERENCE_EVIDENCE_MISSING")
            if target is None:
                reasons.add("TARGET_EVIDENCE_MISSING")
            if reference is not None and target is not None:
                if parse_utc(reference.observed_at_utc) > parse_utc(target.observed_at_utc):
                    raise FusedOutcomeEvidenceErrorV1(
                        "reference evidence follows target evidence"
                    )
                if parse_utc(reference.observed_at_utc) > parse_utc(boundary) \
                        or parse_utc(target.observed_at_utc) > parse_utc(boundary):
                    raise FusedOutcomeEvidenceErrorV1(
                        "selected evidence exceeds evaluation boundary"
                    )
                if reference.price_usd is None or reference.price_usd <= 0 \
                        or target.price_usd is None:
                    reasons.add("PRICE_EVIDENCE_INVALID")
                    status = OutcomeObservationStatusV1.INVALID
                else:
                    price_ratio = _change_ratio(target.price_usd, reference.price_usd)
                    market_cap_ratio = _change_ratio(
                        target.market_cap_usd, reference.market_cap_usd,
                    )
                    liquidity_ratio = _change_ratio(
                        target.liquidity_usd, reference.liquidity_usd,
                    )
                    series = evidence.series(
                        chain=content.chain, network=content.network,
                        token_address=content.token_address,
                        from_utc=reference.observed_at_utc,
                        through_utc=target.observed_at_utc,
                        available_through_utc=boundary,
                    )
                    prices = tuple(
                        point.price_usd for point in series
                        if point.price_usd is not None and point.price_usd > 0
                    )
                    if len(prices) >= policy.minimum_excursion_points:
                        maximum_upside_ratio = _change_ratio(
                            max(prices), reference.price_usd,
                        )
                        maximum_drawdown_ratio = _change_ratio(
                            min(prices), reference.price_usd,
                        )
                    else:
                        reasons.add("EXCURSION_SERIES_INSUFFICIENT")
                    if market_cap_ratio is None:
                        reasons.add("MARKET_CAP_RATIO_UNAVAILABLE")
                    if liquidity_ratio is None:
                        reasons.add("LIQUIDITY_RATIO_UNAVAILABLE")
                    status = (
                        OutcomeObservationStatusV1.COMPLETE
                        if not reasons else OutcomeObservationStatusV1.PARTIAL
                    )
        except FusedOutcomeEvidenceErrorV1:
            reasons.add("SOURCE_EVIDENCE_INVALID")
            status = OutcomeObservationStatusV1.INVALID
    if reference is None or target is None:
        if status is not OutcomeObservationStatusV1.INVALID:
            status = OutcomeObservationStatusV1.MISSING_INPUT
    if _failpoint == "AFTER_TARGET_SELECTION_AND_DERIVATION":
        raise OutcomeObservationEvaluationCrashV1(_failpoint)
    return OutcomeObservationV1(
        "", content.ledger_entry_id, content.evaluation_id, content.chain,
        content.network, content.token_address, content.analytical_decision,
        content.risk_decision, content.decision_digest, content.risk_decision_digest,
        ledger_entry.entry_hash, content.evaluated_at_utc, horizon_seconds,
        target_at, boundary, recorded,
        status, tuple(sorted(reasons)), reference, target, price_ratio,
        market_cap_ratio, liquidity_ratio, maximum_upside_ratio,
        maximum_drawdown_ratio, len(series), policy.policy_version,
        policy.policy_digest, policy.source_priority, supersedes_observation_id,
    )


def replay_decision_outcome_v1(
    recorded: OutcomeObservationV1, ledger_entry: ShadowDecisionLedgerEntryV1, *,
    evidence: FusedMarketEvidenceReaderV1 | MissingMarketEvidenceReaderV1,
    policy: OutcomeObservationPolicyV1 = OutcomeObservationPolicyV1(),
    watch_evidence: AdmittedWatchPriceReaderV1 | None = None,
) -> OutcomeReplayReportV1:
    """Recompute one observation and compare its semantic hash exactly."""
    try:
        actual = observe_decision_outcome_v1(
            ledger_entry, horizon_seconds=recorded.horizon_seconds,
            evidence=evidence,
            evaluation_boundary_utc=recorded.evaluation_boundary_utc,
            recorded_at_utc=recorded.recorded_at_utc, policy=policy, watch_evidence=watch_evidence,
            supersedes_observation_id=recorded.supersedes_observation_id,
        )
    except (FusedOutcomeEvidenceErrorV1, ValueError):
        return OutcomeReplayReportV1(
            OutcomeReplayStatusV1.MISSING_INPUT, recorded.observation_id,
            recorded.observation_hash, None, ("REPLAY_SOURCE_UNAVAILABLE",),
        )
    if actual.status is OutcomeObservationStatusV1.MISSING_INPUT:
        return OutcomeReplayReportV1(
            OutcomeReplayStatusV1.MISSING_INPUT, recorded.observation_id,
            recorded.observation_hash, actual.observation_hash,
            actual.reason_codes,
        )
    if (
        actual.observation_id == recorded.observation_id
        and actual.observation_hash == recorded.observation_hash
    ):
        return OutcomeReplayReportV1(
            OutcomeReplayStatusV1.MATCH, recorded.observation_id,
            recorded.observation_hash, actual.observation_hash, (),
        )
    return OutcomeReplayReportV1(
        OutcomeReplayStatusV1.DIVERGED, recorded.observation_id,
        recorded.observation_hash, actual.observation_hash,
        ("OUTCOME_OBSERVATION_DIVERGED",),
    )


__all__ = [
    "FusedMarketEvidenceReaderV1", "FusedOutcomeEvidenceErrorV1",
    "MissingMarketEvidenceReaderV1",
    "OutcomeObservationEvaluationCrashV1",
    "observe_decision_outcome_v1", "replay_decision_outcome_v1",
]
