"""Versioned bindings from existing M3M3 sources to signal namespaces."""

from .common_v1 import (
    SignalAdapterPolicyV1,
    SignalEvaluationIdentityV1,
    SignalSourceBindingV1,
    SignalSourceIdentityError,
)
from .activity_signal_adapter_v1 import adapt_activity_signals_v1
from .developer_signal_adapter_v1 import adapt_developer_signals_v1
from .holder_signal_adapter_v1 import adapt_holder_signals_v1
from .lineage_signal_adapter_v1 import adapt_lineage_signals_v1
from .liquidity_signal_adapter_v1 import adapt_liquidity_signals_v1
from .market_signal_adapter_v1 import adapt_market_signals_v1
from .market_watch_signal_adapter_v1 import adapt_market_watch_signals_v1
from .migration_signal_adapter_v1 import adapt_migration_signals_v1
from .security_signal_adapter_v1 import adapt_security_signals_v1
from .wallet_signal_adapter_v1 import adapt_wallet_signals_v1

__all__ = [
    "SignalAdapterPolicyV1", "SignalEvaluationIdentityV1", "SignalSourceBindingV1",
    "SignalSourceIdentityError", "adapt_activity_signals_v1", "adapt_developer_signals_v1",
    "adapt_holder_signals_v1", "adapt_lineage_signals_v1", "adapt_liquidity_signals_v1",
    "adapt_market_signals_v1", "adapt_market_watch_signals_v1", "adapt_migration_signals_v1",
    "adapt_security_signals_v1", "adapt_wallet_signals_v1",
]
