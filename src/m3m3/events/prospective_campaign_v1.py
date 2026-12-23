"""Descriptive status contracts for the prospective wallet campaign."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ProspectiveCampaignCoverageV1:
    wallet_address: str
    trades_detected: int
    trades_with_pre_trade_anchor: int
    trades_with_300_outcome: int
    trades_with_600_outcome: int
    trades_with_1800_outcome: int
    buy_lineages: int
    lineages_with_transfer: int
    lineages_with_downstream_sell: int
    schema_version: str = "prospective-campaign-coverage/v1"

    def __post_init__(self):
        if not isinstance(self.wallet_address, str) or not self.wallet_address:
            raise ValueError("wallet address required")
        for name, value in self.__dict__.items():
            if name in {"wallet_address", "schema_version"}: continue
            if type(value) is not int or value < 0:
                raise ValueError("coverage counts must be exact nonnegative integers")
        if self.schema_version != "prospective-campaign-coverage/v1":
            raise ValueError("unsupported coverage schema")

    def to_dict(self): return dict(self.__dict__)
