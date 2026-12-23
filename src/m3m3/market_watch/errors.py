"""Errors shared by the targeted market-watch core and its adapters."""


class MarketWatchCapacityError(ValueError):
    pass


class MarketWatchRateLimitedError(RuntimeError):
    pass
