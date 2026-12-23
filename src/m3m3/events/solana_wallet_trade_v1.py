"""Immutable derived Solana wallet-trade classification contracts."""
from dataclasses import asdict, dataclass
import hashlib
import json

from m3m3.events.solana_transaction_v1 import (
    CHAIN, _integer, _sha, solana_address, solana_signature,
)

SCHEMA_VERSION = "solana-wallet-trade-classification/v1"
ASSET_KINDS = frozenset({"NATIVE", "SPL"})
CLASSIFICATIONS = frozenset({"BUY", "SELL", "UNKNOWN"})
CORRELATION_STATUSES = frozenset({
    "EXACT_SINGLE", "EXACT_PARTITION_SUM", "NO_EXACT_MATCH",
    "NOT_AVAILABLE", "AMBIGUOUS",
})
LIFECYCLE_ORDER = ("PERSISTING", "ACCOUNT_APPEARED", "ACCOUNT_DISAPPEARED")


def _sorted_unique(values, name):
    if type(values) is not tuple or values != tuple(sorted(set(values))):
        raise ValueError(f"{name} must be an immutable sorted unique tuple")


@dataclass(frozen=True)
class SolanaAssetReferenceV1:
    kind: str
    mint: str | None

    def __post_init__(self):
        if self.kind not in ASSET_KINDS:
            raise ValueError("unsupported Solana asset kind")
        if self.kind == "NATIVE":
            if self.mint is not None:
                raise ValueError("native SOL must not have a mint")
        else:
            solana_address(self.mint, "SPL mint")

    @classmethod
    def native(cls):
        return cls("NATIVE", None)

    @classmethod
    def spl(cls, mint):
        return cls("SPL", mint)

    @property
    def key(self):
        return "NATIVE" if self.kind == "NATIVE" else f"SPL:{self.mint}"

    def to_dict(self):
        return asdict(self)


@dataclass(frozen=True)
class SolanaWalletAssetDeltaV1:
    asset: SolanaAssetReferenceV1
    raw_delta: int | None
    decimals: int | None
    contributing_token_accounts: tuple[str, ...]
    lifecycle_states: tuple[str, ...]
    owner_evidence_status: str
    arithmetic_status: str

    def __post_init__(self):
        if not isinstance(self.asset, SolanaAssetReferenceV1):
            raise ValueError("validated Solana asset required")
        if self.raw_delta is not None:
            _integer(self.raw_delta, "asset raw delta", signed=True)
        if self.decimals is not None:
            _integer(self.decimals, "asset decimals")
            if self.decimals > 255:
                raise ValueError("asset decimals must fit uint8")
        _sorted_unique(self.contributing_token_accounts, "contributing token accounts")
        for address in self.contributing_token_accounts:
            solana_address(address, "contributing token account")
        if type(self.lifecycle_states) is not tuple:
            raise ValueError("lifecycle states must be immutable")
        expected_lifecycle = tuple(
            item for item in LIFECYCLE_ORDER if item in self.lifecycle_states)
        if self.lifecycle_states != expected_lifecycle:
            raise ValueError("lifecycle states must be unique and canonically ordered")
        if self.owner_evidence_status not in {
                "SUFFICIENT", "MISSING", "CONFLICT", "NOT_OBSERVED", "NOT_APPLICABLE"}:
            raise ValueError("unsupported owner evidence status")
        if self.arithmetic_status not in {"EXACT", "DECIMALS_CONFLICT", "NOT_AVAILABLE"}:
            raise ValueError("unsupported asset arithmetic status")
        if self.asset.kind == "NATIVE":
            if self.contributing_token_accounts or self.lifecycle_states:
                raise ValueError("native asset cannot have token-account metadata")
            if self.owner_evidence_status != "NOT_APPLICABLE":
                raise ValueError("native owner evidence must be not applicable")
            if self.raw_delta is not None and self.decimals != 9:
                raise ValueError("observable native SOL uses lamports with 9 decimals")
        elif self.owner_evidence_status == "NOT_APPLICABLE":
            raise ValueError("SPL asset requires owner evidence status")
        if self.arithmetic_status == "EXACT" and self.raw_delta is None:
            raise ValueError("exact arithmetic requires a raw delta")
        if self.arithmetic_status == "EXACT" and self.decimals is None:
            raise ValueError("exact arithmetic requires decimals")
        if self.asset.kind == "SPL" and self.owner_evidence_status == "NOT_OBSERVED" and (
                self.raw_delta is not None or self.contributing_token_accounts):
            raise ValueError("unobserved SPL asset cannot have a wallet delta")
        if (self.asset.kind == "SPL" and self.owner_evidence_status == "SUFFICIENT"
                and not self.contributing_token_accounts):
            raise ValueError("sufficient SPL owner evidence requires contributing accounts")

    def to_dict(self):
        result = asdict(self)
        result["asset"] = self.asset.to_dict()
        return result


@dataclass(frozen=True)
class SolanaAssetTransferCorrelationV1:
    asset_role: str
    asset: SolanaAssetReferenceV1
    status: str
    expected_raw_delta: int | None
    observed_signed_raw_delta: int | None
    instruction_references: tuple[str, ...]

    def __post_init__(self):
        if self.asset_role not in {"TARGET", "QUOTE"}:
            raise ValueError("asset role must be TARGET or QUOTE")
        if not isinstance(self.asset, SolanaAssetReferenceV1):
            raise ValueError("validated correlation asset required")
        if self.status not in CORRELATION_STATUSES:
            raise ValueError("unsupported transfer correlation status")
        for value in (self.expected_raw_delta, self.observed_signed_raw_delta):
            if value is not None:
                _integer(value, "correlation raw delta", signed=True)
        if type(self.instruction_references) is not tuple or any(
                not isinstance(item, str) or not item for item in self.instruction_references):
            raise ValueError("instruction references must be immutable nonempty strings")
        if self.status == "NOT_AVAILABLE" and (
                self.observed_signed_raw_delta is not None or self.instruction_references):
            raise ValueError("unavailable correlation cannot contain instruction evidence")
        if self.status in {"EXACT_SINGLE", "EXACT_PARTITION_SUM"}:
            if self.expected_raw_delta != self.observed_signed_raw_delta:
                raise ValueError("exact correlation must equal the expected delta")
            valid_count = (len(self.instruction_references) == 1 if self.status == "EXACT_SINGLE"
                           else len(self.instruction_references) >= 2)
            if not valid_count:
                raise ValueError("exact correlation has an invalid instruction count")
        if self.status == "NO_EXACT_MATCH" and (
                self.observed_signed_raw_delta is None
                or self.observed_signed_raw_delta == self.expected_raw_delta):
            raise ValueError("non-exact correlation must demonstrate a mismatch")

    def to_dict(self):
        result = asdict(self)
        result["asset"] = self.asset.to_dict()
        return result


@dataclass(frozen=True)
class SolanaEphemeralTokenAccountEvidenceV1:
    account_address: str
    mint: str
    instruction_references: tuple[str, ...]

    def __post_init__(self):
        solana_address(self.account_address, "ephemeral token account")
        solana_address(self.mint, "ephemeral token mint")
        if type(self.instruction_references) is not tuple or len(self.instruction_references) < 2:
            raise ValueError("ephemeral evidence requires multiple instruction references")
        if any(not isinstance(item, str) or not item for item in self.instruction_references):
            raise ValueError("invalid ephemeral instruction reference")

    def to_dict(self):
        return asdict(self)


@dataclass(frozen=True)
class SolanaWalletTradeClassificationV1:
    source_evidence_id: str
    chain: str
    signature: str
    wallet: str
    target_asset: SolanaAssetReferenceV1
    quote_asset: SolanaAssetReferenceV1
    target_raw_delta: int | None
    target_decimals: int | None
    quote_raw_delta: int | None
    quote_decimals: int | None
    classification: str
    reason_codes: tuple[str, ...]
    evidence_flags: tuple[str, ...]
    wallet_delta_coverage: str
    transfer_correlation: tuple[SolanaAssetTransferCorrelationV1, ...]
    target_asset_delta: SolanaWalletAssetDeltaV1
    quote_asset_delta: SolanaWalletAssetDeltaV1
    additional_wallet_asset_deltas: tuple[SolanaWalletAssetDeltaV1, ...]
    ephemeral_execution_evidence: tuple[SolanaEphemeralTokenAccountEvidenceV1, ...]
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != SCHEMA_VERSION or self.chain != CHAIN:
            raise ValueError("unsupported classification schema or chain")
        _sha(self.source_evidence_id, "source evidence ID")
        solana_signature(self.signature)
        solana_address(self.wallet, "classification wallet")
        if not isinstance(self.target_asset, SolanaAssetReferenceV1) or not isinstance(
                self.quote_asset, SolanaAssetReferenceV1):
            raise ValueError("validated target and quote assets required")
        if self.classification not in CLASSIFICATIONS:
            raise ValueError("unsupported wallet trade classification")
        for value in (self.target_raw_delta, self.quote_raw_delta):
            if value is not None:
                _integer(value, "classification raw delta", signed=True)
        for value in (self.target_decimals, self.quote_decimals):
            if value is not None:
                _integer(value, "classification decimals")
        _sorted_unique(self.reason_codes, "reason codes")
        _sorted_unique(self.evidence_flags, "evidence flags")
        if not self.reason_codes or not self.evidence_flags:
            raise ValueError("classification requires reasons and evidence flags")
        if self.wallet_delta_coverage not in {"COMPLETE", "PARTIAL", "INSUFFICIENT"}:
            raise ValueError("unsupported wallet delta coverage")
        if (type(self.transfer_correlation) is not tuple
                or tuple(item.asset_role for item in self.transfer_correlation) != ("TARGET", "QUOTE")
                or any(not isinstance(item, SolanaAssetTransferCorrelationV1)
                       for item in self.transfer_correlation)):
            raise ValueError("ordered target/quote transfer correlations required")
        if (self.transfer_correlation[0].asset != self.target_asset
                or self.transfer_correlation[1].asset != self.quote_asset):
            raise ValueError("transfer correlations contradict selected assets")
        if not isinstance(self.target_asset_delta, SolanaWalletAssetDeltaV1) or not isinstance(
                self.quote_asset_delta, SolanaWalletAssetDeltaV1):
            raise ValueError("validated target and quote deltas required")
        if (self.target_asset_delta.asset != self.target_asset
                or self.quote_asset_delta.asset != self.quote_asset
                or (self.target_raw_delta, self.target_decimals) != (
                    self.target_asset_delta.raw_delta, self.target_asset_delta.decimals)
                or (self.quote_raw_delta, self.quote_decimals) != (
                    self.quote_asset_delta.raw_delta, self.quote_asset_delta.decimals)):
            raise ValueError("classification asset fields contradict consolidated deltas")
        if type(self.additional_wallet_asset_deltas) is not tuple or any(
                not isinstance(item, SolanaWalletAssetDeltaV1)
                for item in self.additional_wallet_asset_deltas):
            raise ValueError("additional asset deltas must be immutable validated values")
        additional_keys = tuple(item.asset.key for item in self.additional_wallet_asset_deltas)
        if additional_keys != tuple(sorted(set(additional_keys))) or any(
                item.raw_delta in {None, 0} for item in self.additional_wallet_asset_deltas):
            raise ValueError("additional asset deltas must be unique ordered nonzero values")
        if type(self.ephemeral_execution_evidence) is not tuple or any(
                not isinstance(item, SolanaEphemeralTokenAccountEvidenceV1)
                for item in self.ephemeral_execution_evidence):
            raise ValueError("ephemeral execution evidence must be immutable validated values")
        if self.classification == "BUY" and not (
                self.target_raw_delta is not None and self.target_raw_delta > 0
                and self.quote_raw_delta is not None and self.quote_raw_delta < 0):
            raise ValueError("BUY requires target increase and quote decrease")
        if self.classification == "SELL" and not (
                self.target_raw_delta is not None and self.target_raw_delta < 0
                and self.quote_raw_delta is not None and self.quote_raw_delta > 0):
            raise ValueError("SELL requires target decrease and quote increase")
        if self.classification != "UNKNOWN" and (
                self.target_asset == self.quote_asset
                or self.additional_wallet_asset_deltas
                or any(item.owner_evidence_status not in {"SUFFICIENT", "NOT_APPLICABLE"}
                       or item.arithmetic_status != "EXACT"
                       for item in (self.target_asset_delta, self.quote_asset_delta))
                or any(item.status in {"NO_EXACT_MATCH", "AMBIGUOUS"}
                       for item in self.transfer_correlation)):
            raise ValueError("definitive classification violates a hard gate")

    @property
    def classification_id(self):
        identity = [
            self.schema_version, self.source_evidence_id, self.wallet,
            self.target_asset.key, self.quote_asset.key, self.target_raw_delta,
            self.target_decimals, self.quote_raw_delta, self.quote_decimals,
            self.classification, self.reason_codes, self.evidence_flags,
            self.wallet_delta_coverage,
            [[item.asset_role, item.status, item.expected_raw_delta,
              item.observed_signed_raw_delta, item.instruction_references]
             for item in self.transfer_correlation],
            [[item.asset.key, item.raw_delta, item.decimals]
             for item in self.additional_wallet_asset_deltas],
            [[item.account_address, item.mint, item.instruction_references]
             for item in self.ephemeral_execution_evidence],
        ]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        result = asdict(self)
        result.update({
            "classification_id": self.classification_id,
            "target_asset": self.target_asset.to_dict(),
            "quote_asset": self.quote_asset.to_dict(),
            "target_asset_delta": self.target_asset_delta.to_dict(),
            "quote_asset_delta": self.quote_asset_delta.to_dict(),
            "transfer_correlation": [item.to_dict() for item in self.transfer_correlation],
            "additional_wallet_asset_deltas": [
                item.to_dict() for item in self.additional_wallet_asset_deltas],
            "ephemeral_execution_evidence": [
                item.to_dict() for item in self.ephemeral_execution_evidence],
        })
        return result
