# V6.8.3b — Source-independent shadow market discovery

## Scope and invariant

The prospective shadow producer may use GMGN, but GMGN is not required for
startup, discovery, canonical normalization, or fusion progress. The required
invariant is:

```text
read-only market providers -> immutable canonical observations
                           -> deterministic fusion
                           -> m3m3-canonical-fused-snapshot/v1
```

Missing fields remain `UNKNOWN`/`null`; they are never converted to numeric
zero. The change is shadow-only and does not add signing, submission, order,
trading, calibration, ML, or LLM behavior.

## Dependency map before V6.8.3b

`m3m3.campaign.shadow_v1` always launched both GMGN workers. Discovery came
from `GMGN:market/trenches`; token detail and the only fusion anchor came from
`GMGN:token/info`. Consequently a missing `GMGN_API_KEY`, GMGN authentication
failure, or rate limit left the producer with no fusion anchors. This was an
accidental supervisor/materializer requirement, not a requirement of the
canonical observation or fused snapshot schemas.

The key path is narrow: `m3m3.core.config` reads `GMGN_API_KEY` for the legacy
GMGN CLI environment; `m3m3.ingestion.gmgn.shadow_runner_v1` invokes trenches
discovery and `shadow_enrichment_v1` invokes token-info. Neither normalizer nor
SQLite store requires a key. V6.8.3b changes only the supervisor decision to
launch those two workers and the fusion-anchor set. It does not weaken any
GMGN client authentication requirement when that provider is actually used.

GMGN remains present in the legacy manual ingestion, targeted market-watch,
comparison, and historical dataset paths. Those independent paths are not
changed by this hotfix.

The canonical market fields had the following effective dependency before the
hotfix:

| Field | GMGN trenches | GMGN token-info | Existing Gecko pool source |
|---|---:|---:|---:|
| token identity | yes | yes | yes |
| price | partial | yes | yes |
| market cap | partial | yes | when supplied by the pool API |
| liquidity | partial | yes | yes (`reserve_in_usd`) |
| volume 1h/24h | partial | yes | yes |
| buys/sells/swaps 24h | partial | yes | yes |
| holder count | partial | yes | no |
| GMGN creation category | yes | no | no |

The exclusivity was therefore not a data-contract constraint: price,
liquidity, volume, and transaction-count evidence already had a keyless DEX
source. Holder count and GMGN-specific category enrichment remain optional and
explicitly missing when GMGN is absent.

## Provider architecture

`m3m3.ingestion.market_provider_v1` defines the versioned read-only discovery
contract and typed provider health states:

- `AVAILABLE`
- `DEGRADED`
- `UNAVAILABLE`
- `DISABLED`
- `INVALID`

Provider observations carry provider name/version, chain/network, token and
source identity, observation and availability times, available fields,
field-level paths, and quality metadata. Transport-specific raw evidence is
normalized to `CanonicalMarketObservationCandidateV1` before entering the
shared append-only shadow store.

The existing GeckoTerminal public DEX collector is reused as the primary
keyless discovery path. It already supports the repository's `sol`/`solana`
and `robinhood` network mappings and new/trending/top pool views. It is a
read-only public DEX-data source, not a direct Solana RPC or Robinhood RPC
scanner. No second pool scanner and no new external dependency were added.

GMGN remains optional discovery and enrichment. Its two workers are started
only when configured:

- `--gmgn-mode auto` (default): enable only when `GMGN_API_KEY` is non-empty.
- `--gmgn-mode enabled`: explicitly enable the existing GMGN workers.
- `--gmgn-mode disabled`: never start GMGN workers.

`--disable-native` disables the Gecko DEX path. Disabling both the native DEX
path and GMGN fails closed with `ALL_DISCOVERY_PROVIDERS_UNAVAILABLE`.

## Source priority and fusion

Fusion still uses recency first and never reads future evidence. For equal
capture times the explicit deterministic priority is:

1. `GECKO:pool` (primary keyless DEX evidence)
2. `GMGN:token/info` (optional enrichment)
3. `GMGN:market/trenches` (optional discovery)

The final observation identity remains `(chain, token address)`, so the same
token from multiple sources is grouped once. Every in-window observation is
retained in snapshot contributors and every selected field retains its source
identifier, source observation identity, source path, and source timestamp.

Gecko pool evidence may anchor fusion only when it contains at least one valid
direct market feature. This is the minimum viable snapshot rule inherited from
the current contract. Absent market cap, holder count, volume, or metadata
remains explicitly missing; one provider's absence does not fabricate values
or increase confidence.

## Chain behavior

| Chain | Primary discovery path | Optional path | Known limitation |
|---|---|---|---|
| Solana | Gecko DEX pool views (`network=solana`) | GMGN trenches/token-info | No repository-native general Solana pool scanner exists yet. |
| Robinhood Chain | Gecko DEX pool views (`network=robinhood`) | GMGN where supported | No repository-native Uniswap V3 pool scanner exists yet. |

Canonical wallet activity, canonical trades, and targeted market watches
remain valid downstream evidence but are not broad token/pool discovery
providers, so this hotfix does not reinterpret them as one.

## Failure matrix

| Condition | GMGN state/warning | Native DEX path | Fusion behavior |
|---|---|---|---|
| Key missing in `auto` | `DISABLED` / `GMGN_PROVIDER_DISABLED` | continues | progresses when valid DEX evidence exists |
| GMGN 401/403 | `UNAVAILABLE` / `GMGN_AUTH_FAILED` | continues | native evidence remains eligible |
| GMGN 429 | `UNAVAILABLE` or `DEGRADED` / `GMGN_RATE_LIMITED` | continues | native evidence remains eligible |
| GMGN 5xx/timeout | `UNAVAILABLE` or `DEGRADED` / `GMGN_PROVIDER_DEGRADED` | continues | native evidence remains eligible |
| Native source failure | `NATIVE_DISCOVERY_FAILED` | retries under existing loop policy | GMGN may continue if enabled |
| All providers disabled | `ALL_DISCOVERY_PROVIDERS_UNAVAILABLE` | none | startup fails closed |
| Provider data missing fields | provider remains available | observation is partial | missing stays `UNKNOWN`, not zero |

Warnings use durable cycle-based cooldown. Health records contain attempts,
successes, failures, authentication failures, rate limits, consecutive
failures, last success/failure, and observation totals. Campaign status also
reports native/GMGN observation counts, unique tokens, overlap, fused snapshot
count, and provider status.

## Secrets and safety

The supervisor only checks whether `GMGN_API_KEY` is non-empty. It never puts
the value in a child command, report, database, or log. The key continues to
reach only the existing GMGN subprocess environment. The code does not search
the filesystem for credentials and no fallback endpoint or credential is
introduced.

## Offline preflight

With `GMGN_API_KEY` removed from the process environment, the following test
uses only local fixtures and temporary SQLite databases:

```powershell
Remove-Item Env:GMGN_API_KEY -ErrorAction SilentlyContinue
& '.venv\Scripts\python.exe' -m pytest -q -p no:cacheprovider `
  tests\unit\test_shadow_v1_source_independence.py `
  tests\unit\test_shadow_v1_campaign_supervisor.py
```

It proves valid startup selection, Solana and Robinhood normalization, native
fusion, optional-provider degradation, provenance, and restart idempotence
without network access.

## Future expansion

Future direct Solana RPC and Robinhood Uniswap V3 discovery providers can
implement the same contract without changing the fused snapshot schema. Their
addition should use additive provider names/versions and explicit source
priority. It must not silently reinterpret historical Gecko or GMGN evidence.
