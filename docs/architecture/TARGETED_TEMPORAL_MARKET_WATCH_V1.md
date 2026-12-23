# Targeted Temporal Market Watch V1

Targeted Temporal Market Watch V1 adds bounded temporal depth for assets that
have already become relevant. It records which assets need observation, when
they are due, and the outcome of each bounded acquisition attempt. It does not
classify trades, calculate outcomes, recommend actions, or execute anything.

## Separation of responsibilities

Breadth discovery and `shadow_enrichment_v1` rotate across many assets to
increase coverage. A targeted watch revisits a small set of explicitly relevant
assets. Market Outcome Intelligence consumes the resulting historical price
observations later. These are three separate concerns:

```text
Breadth discovery != Targeted temporal watch != Market outcome
```

The preferred data path reuses the existing contracts and storage:

```text
CanonicalWalletTradeV1.target.asset
  -> TargetedMarketWatchV1
  -> optional GMGN token/info adapter
  -> NormalizedObservationV1 / Shadow V1
  -> Fusion V1
  -> CanonicalMarketPriceObservationV1
  -> Wallet Trade Outcome Intelligence
```

There is no parallel market-price database. Breadth enrichment remains
unchanged and can run alongside the targeted watcher.

## Contract and persistence

`TargetedMarketWatchV1` uses schema `targeted-market-watch/v1`. Its deterministic
ID is derived from schema, chain, and canonical asset identity. One active row
therefore represents one chain/asset pair. A later trigger for the same pair
renews its expiry without creating another worker. Trigger evidence is kept in
an append-only trigger table, and each scheduled acquisition is recorded in an
append-only attempt table.

The dedicated `TargetedMarketWatchStoreV1` database contains only watch,
trigger, and attempt tables. It persists no provider credentials. Restarting a
process restores state and its next scheduled due time.

Supported states are `ACTIVE`, `COMPLETED`, `EXPIRED`, and `CANCELLED`.
Attempt status is one of `SUCCESS`, `FAILED`, `RATE_LIMITED`, or
`SKIPPED_EXPIRED`. Failed and rate-limited attempts leave the watch active and
never create a fake Shadow observation.

The V1 trade bridge accepts both BUY and SELL canonical trades and watches only
`trade.target.asset`. It performs no lookup or network request. Live Solana
trade polling accepts an optional watch store. It registers the watch only
after the canonical trade has been persisted. Registry failure is reported on
the poll result and cannot roll back or invalidate that trade.

## Scheduling policy

Production defaults are:

- cadence: 60 seconds
- duration: 2100 seconds (35 minutes)
- maximum active watches: 10
- maximum attempts selected per cycle: 5

Due watches are ordered by oldest `next_due_at_utc`, then deterministic
`watch_id`. After any acquisition attempt, the next due time advances from the
previous scheduled tick. It does not use `attempt time + cadence`, so normal
delays do not accumulate drift. If one or more ticks were missed, the scheduler
advances directly to the first future tick. It does not issue a burst of catch-up
requests. At or after expiry the watch becomes `EXPIRED` before any provider is
called.

## Provider independence and optional GMGN acquisition

The contracts, registry, scheduling, and due selection import no GMGN, Solana,
or Robinhood acquisition code. They run without an authenticated or paid
service, and a providerless cycle performs no network attempt.

The optional `gmgn-token-info` adapter calls the existing `GMGNClient`, then
uses `normalize_gmgn_payload_v1()` and `append_shadow_observation()`. Its output
is the same `GMGN:token/info` Shadow V1 observation used by breadth enrichment.
The normalizer determines observation identity from real provenance and capture
time; the watcher does not alter IDs to force extra rows. Existing Fusion V1
can therefore materialize multiple append-only snapshots for repeated real
observations of the same asset.

Rate limits are recognized through the existing GMGN classification helper.
Each scheduler cycle remains bounded by `max_attempts_per_cycle`; there is no
infinite retry loop. The next normal tick is the retry opportunity.

## No-lookahead guarantee

**A post-trade watch does not create a pre-trade anchor.** If a trade occurred
at `12:00:00` and the first real targeted observation was captured at
`12:00:05`, that observation remains timestamped `12:00:05`. Outcome
Intelligence correctly returns `NO_ANCHOR_PRICE` unless a separate, real,
acceptable observation exists at or before the trade timestamp. The watcher
never backdates capture timestamps and does not change Outcome Intelligence.

## CLI

Manual registration creates a `MANUAL` trigger without inventing a trade:

```powershell
python -m m3m3.market_watch.targeted_v1 register `
  --watch-db data/targeted_market_watch.sqlite3 `
  --chain sol --asset <address>
```

A providerless cycle is safe and produces no acquisition traffic:

```powershell
python -m m3m3.market_watch.targeted_v1 once `
  --watch-db data/targeted_market_watch.sqlite3
```

GMGN traffic must be selected explicitly:

```powershell
python -m m3m3.market_watch.targeted_v1 run `
  --watch-db data/targeted_market_watch.sqlite3 `
  --shadow-db data/shadow.sqlite3 `
  --provider gmgn-token-info --poll-seconds 10
```

The independent process can later be added to a campaign supervisor, but V1
does not change that supervisor. Status reports active and expired watches,
currently due watches, attempt status totals, observations per watch, and the
first/last/count values for each asset.
