"""Contracts for conservative live Solana trade detection."""
from dataclasses import asdict, dataclass
import hashlib
import json

from m3m3.events.solana_transaction_v1 import _sha, solana_address, solana_signature
from m3m3.events.solana_wallet_trade_v1 import SolanaAssetReferenceV1

SCHEMA_VERSION = "solana-live-trade-detection/v1"
STATUSES = frozenset({
    "TRADE", "NO_CANDIDATE", "AMBIGUOUS", "CLASSIFIER_UNKNOWN",
    "FAILED_TRANSACTION", "WALLET_NOT_SIGNER",
})


def _asset_key(asset):
    return (asset.kind, asset.mint or "")


@dataclass(frozen=True)
class SolanaTradeDetectionPolicyV1:
    quote_assets: tuple[SolanaAssetReferenceV1, ...]
    require_wallet_signer: bool = True
    schema_version: str = "solana-trade-detection-policy/v1"

    def __post_init__(self):
        if self.schema_version != "solana-trade-detection-policy/v1":
            raise ValueError("unsupported trade detection policy schema")
        if type(self.quote_assets) is not tuple or not self.quote_assets or any(
                not isinstance(item, SolanaAssetReferenceV1) for item in self.quote_assets):
            raise ValueError("at least one validated quote asset is required")
        if self.quote_assets != tuple(sorted(set(self.quote_assets), key=_asset_key)):
            raise ValueError("quote assets must be unique and canonically ordered")
        if type(self.require_wallet_signer) is not bool:
            raise ValueError("wallet signer policy must be boolean")

    @classmethod
    def create(cls, *, spl_mints=(), include_native=False,
               require_wallet_signer=True):
        assets = [SolanaAssetReferenceV1.spl(mint) for mint in spl_mints]
        if include_native:
            assets.append(SolanaAssetReferenceV1.native())
        return cls(tuple(sorted(set(assets), key=_asset_key)), require_wallet_signer)

    def to_dict(self):
        return {
            "quote_assets": [item.to_dict() for item in self.quote_assets],
            "require_wallet_signer": self.require_wallet_signer,
            "schema_version": self.schema_version,
        }


@dataclass(frozen=True)
class SolanaLiveTradeDetectionResultV1:
    observation_id: str
    evidence_id: str
    wallet_address: str
    signature: str
    status: str
    target_asset: SolanaAssetReferenceV1 | None
    quote_asset: SolanaAssetReferenceV1 | None
    classification: str | None
    classification_id: str | None
    canonical_trade_event_id: str | None
    reason_codes: tuple[str, ...]
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self):
        if self.schema_version != SCHEMA_VERSION or self.status not in STATUSES:
            raise ValueError("unsupported live trade detection schema or status")
        _sha(self.observation_id, "observation ID")
        _sha(self.evidence_id, "evidence ID")
        solana_address(self.wallet_address, "wallet address")
        solana_signature(self.signature)
        for item in (self.target_asset, self.quote_asset):
            if item is not None and not isinstance(item, SolanaAssetReferenceV1):
                raise ValueError("detection assets must be validated or null")
        if self.classification not in {None, "BUY", "SELL", "UNKNOWN"}:
            raise ValueError("unsupported detection classification")
        for value, name in (
                (self.classification_id, "classification ID"),
                (self.canonical_trade_event_id, "canonical trade event ID")):
            if value is not None:
                _sha(value, name)
        if (type(self.reason_codes) is not tuple
                or self.reason_codes != tuple(sorted(set(self.reason_codes)))
                or not self.reason_codes
                or any(not isinstance(item, str) or not item for item in self.reason_codes)):
            raise ValueError("reason codes must be nonempty, sorted, and unique")
        if self.status == "TRADE":
            if (self.target_asset is None or self.quote_asset is None
                    or self.classification not in {"BUY", "SELL"}
                    or self.classification_id is None
                    or self.canonical_trade_event_id is None):
                raise ValueError("trade detection requires complete classification identity")
        elif self.canonical_trade_event_id is not None:
            raise ValueError("non-trade detection cannot reference a canonical trade")
        if self.status == "CLASSIFIER_UNKNOWN" and (
                self.classification != "UNKNOWN" or self.classification_id is None):
            raise ValueError("classifier unknown status requires its classification")

    @property
    def detection_id(self):
        identity = [
            self.schema_version, self.observation_id, self.evidence_id,
            self.wallet_address, self.signature, self.status,
            None if self.target_asset is None else self.target_asset.key,
            None if self.quote_asset is None else self.quote_asset.key,
            self.classification_id, self.canonical_trade_event_id,
            self.reason_codes,
        ]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()

    def to_dict(self):
        result = asdict(self)
        result["detection_id"] = self.detection_id
        result["target_asset"] = None if self.target_asset is None else self.target_asset.to_dict()
        result["quote_asset"] = None if self.quote_asset is None else self.quote_asset.to_dict()
        result["reason_codes"] = list(self.reason_codes)
        return result
