# Pre-Trade Candidate Watch V1

Pre-Trade Candidate Watch V1 is a thin coordination layer that asks the
existing Targeted Market Watch V1 to retain recent temporal observations for a
token before a possible trade.

```text
PREWATCH != BUY SIGNAL != RECOMMENDATION
```

A candidate means only: keep recent market observations for this asset. It
does not mean the token is interesting, good, likely to rise, associated with
smart money, or selected by CME. V1 defines no score, economic ranking,
prediction, recommendation, execution, or ownership claim.

## Existing pipeline

```text
manual candidate or recent Shadow discovery observation
                         |
                         v
              TargetedMarketWatchV1
                         |
              optional market provider
                         |
                         v
                Shadow V1 -> Fusion V1
                         |
                         v
         CanonicalMarketPriceObservationV1
                         |
                         v
          Wallet Trade Outcome Intelligence V1
```

The implementation creates no candidate database and no price database. Watch
identity remains the existing `chain + asset` identity. Manual, discovery, and
later canonical-trade triggers therefore share one watch and retain separate
append-only provenance records.

The purpose is temporal coverage before a possible trade. Outcome Intelligence
alone chooses an anchor under its existing no-lookahead rules. A real
observation at `11:59:30` can anchor a trade at `12:00:00`; an observation at
`12:00:05` cannot. Candidate registration never backdates an observation.

## Candidate sources

V1 implements:

- `MANUAL`: an explicit canonical chain, token address, and caller source ID;
- `SHADOW_DISCOVERY`: a real recent breadth observation already stored in
  Shadow V1. Its observation ID is the targeted-watch trigger ID.

The source contract reserves `SMART_MONEY`, `CME`, `PUMPFUN`, and
`TOKEN_ANALYSIS` for future coordinators. Those engines are not implemented by
V1.

The Shadow selector is read-only and performs no discovery request. It accepts
only `GMGN:market/trenches` observations with `ACCEPT` or `DEGRADED` quality,
inside the inclusive lookback ending at the supplied current time. It chooses
the newest observation per token, breaks equal timestamps by observation ID,
and applies an explicit bounded limit. This is a recency policy, not an
economic rank.

## Capacity and lifecycle

Targeted Market Watch defaults remain authoritative:

```text
cadence_seconds       = 60
duration_seconds      = 2100
max_active_watches    = 10
max_attempts_per_cycle = 5
```

Discovery sync defaults to five candidates from the preceding 300 seconds.
When active capacity is full, the candidate returns `CAPACITY_REACHED`; no
existing watch is evicted. An expired watch can be reactivated with the same
watch identity, while prior trigger history remains available.

## CLI

Manual registration performs no network call:

```powershell
python -m m3m3.market_watch.pretrade_candidate_v1 register `
  --chain solana:mainnet `
  --asset 9efYkCp6XK1wMTBpbeQZeMvTAoZ3fYzfaqRxyN5ipump `
  --watch-db data/pretrade_watches.sqlite3 `
  --source-id manual:research-1
```

Read-only Shadow synchronization is also available:

```powershell
python -m m3m3.market_watch.pretrade_candidate_v1 sync-shadow `
  --chain solana:mainnet `
  --shadow-db data/shadow.sqlite3 `
  --watch-db data/pretrade_watches.sqlite3 `
  --lookback-seconds 300 `
  --limit 5
```

No provider is required to register a watch. Without a provider, no market
request occurs.

## Prospective campaign integration

The optional campaign mode defaults to `none`:

```text
--prewatch-mode none
--prewatch-mode shadow-recent
--prewatch-limit 5
--prewatch-lookback-seconds 300
--prewatch-chain solana:mainnet
```

When enabled, each cycle performs candidate synchronization before wallet
polling, lineage processing, targeted acquisition, and optional in-process
Fusion. An observation acquired later in that same cycle still cannot anchor
an earlier trade. After subsequent cycles, genuine earlier observations may
provide the required anchor.

The campaign reports candidates seen, watches registered or renewed, capacity
rejections, and active prewatches. Activity events are
`PREWATCH_REGISTERED`, `PREWATCH_RENEWED`, and
`PREWATCH_CAPACITY_REACHED`. Successful `MARKET_OBSERVATION` events include the
abbreviated asset plus watch and observation IDs.

Prewatch does not start or depend on a live Shadow Campaign. With no recent
Shadow discovery evidence, it registers zero candidates and the prospective
campaign continues normally.
