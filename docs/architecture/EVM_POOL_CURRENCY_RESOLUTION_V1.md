# EVM Pool / Currency Resolution V1

Baseline: `2da8577148b71b35aeef713b9725816c388ba497`, branch
`experiment/data-repository-prep`.

## Scope and autopsy

This is an offline explicit-evidence boundary. The existing swap contract and
canonical wallet contract are unchanged. The existing static ABI validators and
receipt parser are reused, including receipt/block/log consistency, removed logs,
duplicate indexes, strict JSON and exact input-byte hashes.

The audit covered events, EVM ingestion, wallet intelligence, capital migration,
the swap replay script, its architecture document and local research captures.
Existing swap evidence deliberately leaves token identities unknown. Wallet
intelligence consumes wallet events; CME requires classified canonical trades.
Neither subsystem supplies pool currency evidence. The GMGN extractor copies
provider `token0_address`/`token1_address` fields without archived ABI call
evidence. Those fields are not used. No existing Initialize decoder, explicit
PoolKey store or archived eth_call boundary was found.

```text
Swap Evidence
    -> explicit Pool/Currency Evidence
    -> ResolvedSwapCurrenciesV1
    -> future Transaction Leg Attribution
    -> future Trade Classification
    -> future Canonical BUY/SELL
    -> CME
```

Only pool/currency evidence and its immutable resolution projection are added to
the ingestion path. A separate bounded audit command can archive one explicit
factory log query. No wallet selection, valuation, token symbol, trading
direction, protocol label, training or scoring is produced.

## Contracts and identity

`m3m3.events.evm_pool_currency_v1` defines frozen contracts:

* `CurrencyV1(currency_kind, address)`: `ERC20` with a nonzero address, or
  `NATIVE` with `address=None`. An unknown currency is the absence of this object
  (`None`), so it cannot be confused with an explicitly observed native currency.
* `EvmPoolCurrencyEvidenceV1`, schema `evm-pool-currency-evidence/v1`: chain,
  pool reference, evidence kind, both currencies, explicit source identifier and
  SHA-256 hash of exact input bytes. Context includes optional transaction hash,
  log index, block number and observation time. Optional metadata includes fee,
  tick spacing, hooks, factory, initialization sqrt price and tick.
  `currency0_address` and `currency1_address` are read-only projections, also
  included in JSON. V4 additionally requires the PoolManager address.
* `ResolvedSwapCurrenciesV1`, schema `resolved-swap-currencies/v1`: original
  swap evidence ID, status, currency0, currency1, sorted unique evidence IDs and
  an explicit reason. The swap evidence itself remains unchanged.

Unknown optional values remain `None`. Addresses and hashes use lowercase hex.
Decoded ABI integers never use floats; sqrtPriceX96 is serialized as a decimal
string. The observation ID is SHA-256 of sorted, compact ASCII JSON of all
dataclass fields, including normalized decoded values, source identifier and raw
hash. Consequently contradictory observations at the same pool/event identity
cannot overwrite each other. Exact repeated observations deduplicate. Different
raw bytes, even differing only in whitespace, remain distinct observations.
Filesystem location does not enter receipt observation identity; its source
identifier is `receipt-sha256:<hash>`. Metadata supplies a stable source label.

Raw hashes and ABI compatibility establish traceability to the supplied bytes,
not chain inclusion, finality, ERC20 contract compliance or official protocol
identity. No emitter allowlist is treated as protocol proof.

## V3-style archived metadata

Key: `(chain, pool_address)`. The pool address is joined to the V3 swap emitter.

Input schema: `evm-v3-pool-metadata-observation/v1`. A complete synthetic example
is in `tests/fixtures/evm_pool_currency_v1/v3_metadata.json`.

The object contains `chain`, `pool_address`, integer `block_number`,
`source_identifier`, optional `observed_at_utc`, and `calls`. Both `token0` and
`token1` entries are mandatory; `factory` is optional. Each entry contains the
original JSON-RPC `request` and `response`, including matching typed IDs.

| Archived call | Exact selector | Result |
| --- | --- | --- |
| token0() | `0x0dfe1681` | one canonical ABI address word |
| token1() | `0xd21220a7` | one canonical ABI address word |
| factory() | `0xc45a0155` | one canonical ABI address word, optional |

Each request must be JSON-RPC 2.0, method `eth_call`, with exactly two params:
`[{"to": pool_address, "data": selector}, explicit_hex_block_number]`.
Both target and block must match the observation. Latest/pending tags, state
overrides, extra call fields, failed responses, wrong IDs/selectors, malformed
padding and non-32-byte returns are rejected. These are archived data fields;
there is no client that executes them.

Both token addresses must be valid and nonzero. An invalid or missing token
rejects the observation as a whole. Address order is preserved, including
reversed inputs. A zero factory return, when actually supplied, is preserved;
an absent factory is `None`.

Evidence kind is `V3_STYLE_POOL_METADATA`. A call is a state snapshot. V1 only
joins it to swaps in its explicit block; it does not assume that an arbitrary
ABI-compatible contract has immutable token getters. Block-end snapshots do not
prove intra-block state history. No RPC or storage lookup fills missing evidence.

## V3-style historical factory event

The second explicit V3 route consumes a previously archived factory event. Its
evidence kind is `V3_STYLE_FACTORY_POOL_EVENT`; the name describes the observed
layout and does not attribute an official protocol or deployment identity.

```text
topic0  0x91ccaa7a278130b65168c3a0c8d3bcae84cf5e43704342bd3ec0b59e59c036db
topic1  indexed token0 address
topic2  indexed token1 address
data    one ABI address word containing the pool address
```

Exactly three topics and exactly one data word are required. Indexed addresses
must have canonical zero padding. Factory, pool, token0 and token1 must be
nonzero. Token order is preserved and never sorted. Transaction hash, block
number and log index are mandatory. The V3 lookup key remains
`(chain, pool_address)`, so the decoded pool address joins to the swap emitter.

The event resolves only later swaps: its block must be lower than the swap block,
or its log index must be lower in the same block. A later event is retained as
evidence but is not applicable to that swap. Contradictory valid observations
for one key produce `CONFLICT`; insertion order and recency do not choose a pair.

The archived capture schema is `evm-v3-factory-pool-event-capture/v1`. It retains
the exact bounded query, verified chain ID and allowlisted log fields. The raw
hash covers the canonical sanitized artifact. This is explicit historical event
evidence, not a current-getter inference.

## V4-style Initialize

Key: `(chain, pool_manager_address, pool_id)`. PoolId alone is insufficient.
The structural reference is the official
[IPoolManager interface](https://github.com/Uniswap/v4-core/blob/main/src/interfaces/IPoolManager.sol).
This reference supplies ABI types, not a protocol identity for observed emitters.

Canonical signature:

```text
Initialize(bytes32,address,address,uint24,int24,address,uint160,int24)
```

Ethereum Keccak-256 of those exact ASCII bytes:

```text
0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438
```

During implementation this was independently computed with
`Crypto.Hash.keccak.new(digest_bits=256, data=signature.encode()).hexdigest()`
using a temporary verification dependency outside the repository. The token
selectors above were checked the same way. Production and tests require no
additional crypto dependency. Standard SHA3-256 is not Ethereum Keccak-256.

Exactly four topics are required: signature, indexed bytes32 PoolId, indexed
currency0 address, indexed currency1 address. Data must contain exactly five
words: uint24 fee, int24 tickSpacing, address hooks, uint160 sqrtPriceX96,
int24 tick. Unsigned and address padding must be zero; signed values must have
canonical 256-bit sign extension. No truncation, address sorting, signed/unsigned
coercion or trailing bytes are accepted.

The decoder checks ABI structure and widths, not official deployment-specific
rules, token ordering, valid tick ranges beyond int24, or a recomputed PoolKey
hash. Signed negative tickSpacing fixtures intentionally exercise the ABI.
The explicit event associates its exact PoolId with the ordered currencies;
evidence kind is `V4_STYLE_INITIALIZE`.

An indexed zero currency address becomes `CurrencyV1("NATIVE", None)`, without
an ETH label or any symbol. A hooks zero address is retained as the explicit ABI
value; it is not an unknown hook. The same native representation is available
in either currency position.

Initialize must precede the swap: an earlier block, or a lower global log index
in the same block. Later or unpositioned evidence cannot resolve the swap. No
Initialize means UNRESOLVED even when PoolId, Transfers and prices are present.

## Index, conflicts and projection

`PoolCurrencyIndexV1` stores observations in memory only, keyed separately for
V3 and V4. Its public evidence list and mappings are sorted deterministically.
All observations remain available. `resolve(swap)` accepts no Transfers, prices
or adjacency data.

| Status | Meaning |
| --- | --- |
| RESOLVED | An applicable explicit observation supplies both ordered currencies. |
| PARTIAL | Reserved for future evidence supplying exactly one currency; these V1 ingestion boundaries never emit it. |
| UNRESOLVED | No explicit evidence, or no observation applicable to the block/log position. Both output currencies are None. |
| CONFLICT | Valid observations disagree on the ordered currency pair. Both output currencies are None and all conflicting evidence IDs are retained. |

Conflict detection considers all observations of a pool key, before temporal
filtering. Even a later contradictory observation prevents silently asserting
an immutable mapping. No latest-wins or majority rule applies. Differences only
in optional metadata do not constitute a currency conflict. For RESOLVED,
evidence IDs identify applicable agreeing observations. For UNRESOLVED with
inapplicable observations, IDs identify the available but unusable evidence.

## Offline replay

```powershell
python scripts/audit/replay_evm_pool_currency_v1.py tests/fixtures/evm_swap_v1/mixed.json --metadata tests/fixtures/evm_pool_currency_v1/v3_metadata.json --initialize tests/fixtures/evm_pool_currency_v1/v4_initialize.json
python scripts/audit/replay_evm_pool_currency_v1.py tests/fixtures/evm_swap_v1/mixed.json --factory-events tests/fixtures/evm_pool_currency_v1/v3_factory_event.json
python scripts/audit/replay_evm_pool_currency_v1.py data/research/evm_recon/
```

Inputs may be files or recursively scanned directories. Initialize fixtures use
the existing sanitized receipt-capture envelope, so receipt integrity checks
apply to them too. V3 metadata uses its own archived-call envelope. Chain IDs in
receipt captures resolve to `eip155:<chain_id>`; metadata must use the same
namespace for joining. No network discovery or implicit network alias is used.
Factory captures are parsed through the same strict evidence boundary before
they enter the in-memory index. V4 acquisition captures use their own versioned
schema and the existing strict Initialize decoder.

The runner only reads local files and prints JSON. It has no RPC, database or
output-file writer. Reports include sources/raw hashes, receipt and observation
counts, four statuses by swap style, per-swap immutable resolution, mappings,
conflicting keys and evidence IDs. Input paths are deduplicated. Repeated swap
observations in distinct files are retained and counted; the report separately
lists unique swap IDs, without choosing among same-ID raw captures.

Recognized recon/replay summaries are reported as ignored, never used as raw
evidence. Bad input files and rejected pool/swap logs produce diagnostics and
exit code 2. A rejected Transfer produces a separate diagnostic and does not
affect currency resolution or the exit code. Unresolved and conflicting results
are valid research outcomes and return 0 when input parsing succeeds. Empty or
summary-only input returns 2. The caller may save stdout to an ignored research
path; reports found during subsequent directory scans are ignored.

## Bounded factory acquisition

`scripts/audit/acquire_evm_pool_factory_evidence_v1.py` performs one finite
acquisition. It accepts an environment-variable name for the endpoint, chain ID,
factory, ordered tokens, upper block and output file. It first verifies
`eth_chainId`, then makes exactly one `eth_getLogs` query:

```text
address   = explicit factory
fromBlock = 0
toBlock   = explicit upper block
topics    = [factory pool topic, padded token0, padded token1]
```

The allowlist contains only `eth_chainId` and `eth_getLogs`. The logical call
budget is two, retry count is bounded, responses are size-limited and at most
100 matching logs are accepted. HTTP requests set `Content-Type` and `Accept` to
`application/json` and `User-Agent` to `M3M3-Trencher/1.0`. Output must be a new
JSON file below `data/research/evm_recon/`. The endpoint, headers and provider
error text are never serialized or exposed in errors. That command has no
`eth_call`, database, loop, collector or V4 query behavior.

## Bounded V4 Initialize acquisition

`scripts/audit/acquire_evm_v4_initialize_evidence_v1.py` is a separate finite
audit command for existing V4 evidence semantics:

```text
V4 Swap
    -> exact PoolManager + PoolId
    -> historical eth_getLogs Initialize query
    -> explicit ordered currency0/currency1
    -> ResolvedSwapCurrenciesV1
```

It accepts one PoolManager and 1–32 repeated PoolId/to-block pairs. Duplicate
PoolIds deduplicate to the lowest supplied upper block. For each unique PoolId,
the exact filter is:

```text
address   = explicit PoolManager
fromBlock = 0
toBlock   = earliest relevant known swap block
topics    = [Initialize topic, exact PoolId]
```

Currency topics are intentionally absent from the query because they are the
values being discovered. Every returned log is retained, up to 100 per PoolId.
The tool first verifies `eth_chainId`; its logical call budget is therefore one
plus the number of unique PoolIds, at most 33. Its RPC allowlist, HTTP headers,
response-size limit, retry bounds, endpoint redaction and exclusive ignored
output policy match the factory tool. It has no `eth_call`, database, collector,
protocol attribution or V4-specific identity beyond the observed ABI layout.

The artifact schema is `evm-v4-initialize-event-capture/v1`. It stores the chain,
PoolManager, unique PoolIds, exact query bounds, sanitized JSON-RPC envelopes and
all allowlisted log fields. `payload_hash` verifies canonical JSON of the capture
without the hash field; each decoded evidence also retains the SHA-256 of the
complete artifact bytes. Query/log manager, PoolId and upper bound must match.
The existing decoder validates exactly four topics, five data words, integer
widths, signed extension, address padding and native-currency semantics.

The resolver still applies event temporal order. A same-block Initialize at a
lower log index can resolve; a later log cannot. Multiple contradictory valid
Initialize observations remain `CONFLICT`, with no recency rule.

## Real local result

The original local inputs contained 18 receipts (chainId 4663), 1 V3 swap and
10 V4 swaps across 8 distinct V4 PoolIds. They contain no compatible Initialize
event or archived getter metadata. The GMGN extractor remains excluded because
its fields are not ABI evidence.

For the observed V3 pool, historical `eth_call` at block 65112758 returned that
historical state was unavailable from the public endpoint tested. This is an
observation about that endpoint and block, not a universal provider claim.
Current `factory()`, `token0()` and `token1()` getters were only an external
cross-check and were not supplied to the resolver.

A single controlled acquisition used Robinhood Chain's documented
[public mainnet RPC](https://docs.robinhood.com/chain/connecting/) and the exact
factory/token filter through block 65112758. `eth_getLogs` returned one event:

| Field | Value |
| --- | --- |
| Factory | `0x16494a80e08bcb9285d87b67149d7b01774d82f8` |
| Event block | 30359762 (`0x1cf40d2`) |
| Transaction | `0xde7f772a370e62321a0459ec776e1578a7f07bd2737b3587d1264dda703704d8` |
| Log index | 18 (`0x12`) |
| Pool | `0x7a35168956f129c032ec035cc47383a605a71df0` |
| Currency0 | `0x0bd7d308f8e1639fab988df18a8011f41eacad73` |
| Currency1 | `0x5fc5360d0400a0fd4f2af552add042d716f1d168` |

The acquisition used two logical calls and two transport attempts. Its one
evidence ID is
`0dede9eeeaca3470e07119dfb3c5d6f7e8b37f833540392d4cdc941ab2c00641`.
The event predates the swap block 65112758 and resolves that V3 swap.

A second controlled acquisition queried the eight V4 PoolIds against their
single observed PoolManager through each PoolId's earliest known swap block. It
made 9 logical calls and 9 transport attempts: one `eth_chainId` plus eight
`eth_getLogs`. Exactly eight Initialize logs were found, one per PoolId. Every
event precedes its relevant swaps. The capture payload hash is
`bed52849c2b1dd675c96a645c83abe1bfa2a42c80c437957ad43e6975cf8eec3`.

| PoolId | Currency0 | Currency1 | Fee | Tick spacing | Hooks | Initialize block |
| --- | --- | --- | ---: | ---: | --- | ---: |
| `0x385ab29ce6b6bb63e998557ed7199709f3d2bc1f735ffd352a3ec8b1ae6dee5a` | NATIVE | `0xeb0a174580e3025f35ea4ba180997c595579cc6e` | 2500 | 25 | zero address | 65109308 |
| `0x3fed4a4da0803650c3c64aa6b63db45e5a078fa62afd378c4e349cfe6cb24a74` | NATIVE | `0xe9e657ad90d2c8eae7b8042acb09782fe63c40d7` | 2500 | 25 | zero address | 65107675 |
| `0x40a433930370f6cdf0a78debc2c6dd599c23bd428c0d67dd8b5373e4f101557f` | `0x91a2dae9699f0b82540b5886b0d8759c22820ba3` | `0xc0d6457c16cc70d6790dd43521c899c87ce02f35` | 8388608 | 200 | `0x4e3468951d49f2eea976ed0d6e75ffcb44a9a544` | 64271871 |
| `0x6fee04a254404faabbb5509f08a67a5ed427cd21efcd57c332d847bd0e96bb30` | NATIVE | `0x76912652a3ba152f506157f2d1072804ccf7dcd7` | 9000 | 90 | zero address | 64935127 |
| `0x70605d3aa613091f672216df679e35e0352830c5cff38a4aca56c6ee2f7c2cd1` | NATIVE | `0x33756624301eff06621f17aaab8202b2ac800ba3` | 10000 | 200 | zero address | 65108960 |
| `0xa0d0bf9947aed50801f5202e714ad04463ba8b5ab409712372af3e6bd66d1fa0` | `0x5fc5360d0400a0fd4f2af552add042d716f1d168` | `0xc0d6457c16cc70d6790dd43521c899c87ce02f35` | 520 | 5 | zero address | 64425179 |
| `0xd1bc61fc62146693165da34f8bc63f1ba2f1a2b09a81da8a6f1832d3e2a3927d` | NATIVE | `0xc5681ee023568e09cdc58f7629215af86e9e7777` | 10000 | 200 | zero address | 65110839 |
| `0xd6eebfa1d601c391fa383a6345392e28134ae14e4400e9538ed0b22bd63db729` | NATIVE | `0x08a5d78a4bc7754e8aff87b4509e007baeb685f3` | 3000 | 60 | `0xed4b32249a657228207c0a429dd8668690afe0cc` | 25705851 |

Six mappings contain explicit native currency as `CurrencyV1("NATIVE", None)`.
No ETH symbol is inferred. The other two contain two ERC20 addresses.

| Style | Swaps | RESOLVED | PARTIAL | UNRESOLVED | CONFLICT |
| --- | ---: | ---: | ---: | ---: | ---: |
| V3_STYLE | 1 | 1 | 0 | 0 | 0 |
| V4_STYLE | 10 | 10 | 0 | 0 | 0 |
| Total | 11 | 11 | 0 | 0 | 0 |

The V3 and all ten V4 swaps resolve with reason
`EXPLICIT_ABI_CURRENCY_EVIDENCE`. There are no real partial, unresolved or
conflicting results. One existing four-topic Transfer is a separate ERC20
correlation diagnostic; it supplies no currency mapping and does not invalidate
the swap evidence. No pool/swap evidence log, file or receipt was rejected by
the combined replay.

The real factory capture is stored locally at
`data/research/evm_recon/v3_factory_pool_7a351689_65112758.json`. It and all real
captures/reports, including
`data/research/evm_recon/v4_initialize_8_pools_65112758.json`, remain ignored and
are not committed. Only synthetic fixtures are versioned.

## Validation and boundaries

Synthetic fixtures and parametrized mutations cover strict V3 call binding,
factory event layout, nonzero/reversed addresses, temporal joins, exact V4
layouts, native/two-token currencies,
integer boundaries, signed padding, hooks, malformed PoolIds, immutable and
deterministic identity, conflict retention, manager/chain scoping, multiple
PoolIds, temporal applicability, no heuristic fallback and runner diagnostics.
Network/socket/HTTP and SQLite entry points are blocked in offline tests. The
acquisition transport is injected and inspected for its allowlist, filter,
headers, bounds and redaction. V4 tests also cover multi-PoolId bounds,
deduplication, multiple logs, native currency, payload integrity, temporal joins
and conflicts. The runner also executes with file-write helpers
blocked. Research files are checked as ignored and untracked. Integration imports
and serialized outputs are checked for the absence of live/storage/trade paths.

Required validation:

```powershell
python -m compileall src scanner scripts tests
python -m pytest -q
```

Recon RPC methods and acquisition limits are unchanged. The separate factory
audit tool has its own smaller allowlist and bounds. No live collector,
Shadow/Fusion, Campaign Supervisor, training, trading, DB write, canonical event
change or BUY/SELL generation is part of this implementation.
