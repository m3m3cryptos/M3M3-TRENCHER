# EVM Swap Evidence V1

## Scope and autopsy

Baseline: `2e5fd349b9353b78286e7970e914e935c8aade64`, branch
`experiment/data-repository-prep`.

The existing wallet event contract represents wallet perspectives, uses
nonnegative normalized amounts and requires wallet/token identity. Swap ABI
deltas are signed atomic integers and do not establish those identities.
Therefore **Swap Evidence != BUY/SELL** and the wallet contract is unchanged.

The offline EVM Transfer adapter provides reusable strict JSON, hex, quantity,
receipt-envelope and timestamp validation. Its wallet selection and mint/burn
policy must not be applied to swap evidence. Holder activity projections and
CME consume canonical wallet events, not ABI logs; they remain unchanged.
Recon only counts topics and patterns, so its registry is extended without
changing RPC methods, transport, limits or adding decoding to acquisition.

The local research reports and both capture directories were inspected. They
contain chainId 4663 and the expected V3/V4 topics. They are sanitized
projections, not verified chain inclusion proofs; no new RPC call was made.
The architecture documents already reserve separate steps for pool identity,
leg attribution and future trade classification. This implementation fills
only the evidence step.

```text
receipt capture bytes
    -> receipt/block/log consistency checks
    -> strict static ABI recognition
    -> EvmSwapEvidenceV1
    -> future pool/currency resolution
    -> future transaction leg attribution
    -> future Trade Classification V1
    -> future CanonicalWalletEvent BUY/SELL
    -> CME
```

## Modules and contract

* `m3m3.events.evm_swap_v1.EvmSwapEvidenceV1`: frozen, versioned evidence.
* `m3m3.ingestion.evm.abi`: canonical ABI word/width validation and decoding.
* `m3m3.ingestion.evm.swap_v1`: pure receipt parser and same-tx correlations.
* `scripts/audit/replay_evm_swap_evidence_v1.py`: local files/directories only.

There is no network client or database dependency in the new evidence path.
It does not create canonical wallet events, label wallets, produce scores,
resolve tokens or connect to any live engine.

| Group | Fields |
| --- | --- |
| Identity | `chain`, `tx_hash`, `log_index`, `emitter_address`, `evidence_kind` |
| Context | `block_number`, optional `block_timestamp_utc` |
| Common decoded values | `sender`, `amount0_raw`, `amount1_raw`, `sqrt_price_x96`, `liquidity`, `tick` |
| V3_STYLE | Required `recipient`; `pool_id` and `fee` absent |
| V4_STYLE | Required exact `pool_id` and `fee`; `recipient` absent |
| Provenance | `topic0`, SHA-256 `raw_evidence_hash`, optional `source_reference`, `schema_version` |
| Unresolved | `token0_address=None`, `token1_address=None`, `protocol="UNKNOWN"`, not configurable in this V1 constructor |

Schema version is `evm-swap-evidence/v1`. `evidence_id` is SHA-256 of compact
UTF-8 JSON of `[schema_version, chain, tx_hash, log_index, emitter_address,
evidence_kind]`. Different log indexes distinguish multiple swaps in one tx.
Path, timestamp and raw hash do not redefine chain-event identity. Reorg or
conflicting same-ID captures require later reconciliation; V1 does not choose
one automatically or claim finality.

EVM hex identities are lowercase with `0x`. The capture's positive integer
chainId defaults to the namespace `eip155:<id>`; `--chain` can explicitly name
another canonical EVM namespace. A contradictory `eip155:` override is rejected.
Solana aliases are rejected. No implicit Robinhood mainnet/testnet aliasing
or network discovery occurs.

All decoded amounts and ABI numbers are Python integers, never floats.
The JSON projection represents `amount0_raw`, `amount1_raw`, `sqrt_price_x96`
and `liquidity` as decimal strings so downstream JSON clients do not round
large values. Tick and fee remain exact small JSON integers. There is no
token-unit conversion, price conversion or decimals lookup.

## Strict ABI recognition

Both layouts require exactly three 32-byte topics. The V3 layout requires
exactly five data words (160 bytes); V4 requires six (192 bytes).

| Kind | topic0 | Indexed fields | Data words |
| --- | --- | --- | --- |
| V3_STYLE | `0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67` | sender, recipient | int256 amount0, int256 amount1, uint160 sqrtPriceX96, uint128 liquidity, int24 tick |
| V4_STYLE | `0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f` | bytes32 id, sender | int128 amount0, int128 amount1, uint160 sqrtPriceX96, uint128 liquidity, int24 tick, uint24 fee |

The official [V3 interface](https://github.com/Uniswap/v3-core/blob/main/contracts/interfaces/pool/IUniswapV3PoolEvents.sol)
and [V4 interface](https://github.com/Uniswap/v4-core/blob/main/src/interfaces/IPoolManager.sol)
are ABI references only. Matching topic and layout do not identify an official
deployment, authenticate contract code, or establish a DEX/router/pool role.

Unsigned values require zero high padding. Signed values decode as 256-bit
two's complement and must fit the declared signed width, which enforces
canonical sign extension for int128 and int24. Addresses require zero high
96-bit padding. PoolId remains an exact bytes32. Wrong lengths, padding,
sign extension and out-of-width values raise errors rather than truncating.
Tests include signed min/max and unsigned max for every requested width.

Amounts are the raw signed deltas as encoded by the pool/event ABI. They are
not wallet directions. Signs are never inverted or mapped to wallet BUY/SELL.
V1 does not impose protocol economic bounds on tick, fee, price, liquidity
or opposite signs beyond the ABI's integer widths; validating deployed
protocol invariants is a separate problem.

## Receipt integrity, time and provenance

`parse_swap_capture` accepts the existing sanitized capture envelope with
`rpc.receipt`, optional `rpc.block`, and `chain_id` or an explicit chain.
Receipt transaction hash, block hash/number and status are required. Successful
receipts are decoded; failed receipts with no logs are counted without swap
evidence. A failed receipt containing logs is rejected. Supplied blocks must
match receipt identity. Missing block/timestamp produces unknown time, never
the current time. A supplied timestamp must be a valid quantity in the
supported UTC datetime range.

Logs must match receipt transaction/block identity. Removed logs are rejected.
All occurrences of duplicate log indexes are rejected. Malformed known logs
are isolated; valid siblings remain available. Other topics remain in
`ignored_topics` with counts, and their complete source remains in the input
bytes. Anonymous logs are recorded as `NO_TOPIC`. Upstream sanitized-log
omissions are exposed separately; this layer cannot recover missing evidence.

The SHA-256 preimage is the **exact capture bytes read**, not a reconstructed
JSON object. The parser returns that hash and each evidence includes its
source reference. Equivalent formatting can produce different raw hashes
while preserving event IDs. Files are never rewritten. `decode_swap_log` is
the lower-level ABI helper; callers using it directly must supply their own
receipt-consistency and evidence-hash boundary. The full capture parser is
the audit entrypoint.

## Descriptive Transfer correlation

For each swap evidence, the report lists all valid ERC-20-shaped Transfer
logs in the same receipt: index, token emitter, from, to, atomic amount and
relative position (`before`/`after`, based on log index). It does not select
a nearest payment or assign input/output, fee, router-hop or wallet roles.
Each swap in a multi-swap transaction can therefore reference the same list.
Transfers with zero endpoints/amounts remain raw descriptive observations.
A Transfer-shaped four-topic log is rejected for this ERC-20 projection,
without assuming its actual token standard or affecting valid swap logs.

For V3, emitter identity does not establish token0/token1. For V4, a PoolId
does not reveal currency0/currency1. No identity is inferred from Transfer
adjacency, signs, address order or a signature. Both token fields stay unknown.

## Recon registry extension

Recon additionally recognizes Approval, V3-style Swap and V4-style Swap topic
hashes. Pattern D now considers V2/V3/V4 swap signatures alongside Transfers.
It remains a topic-only descriptive pattern, not strict ABI decoding or a
protocol attribution. All contract protocol fields stay UNKNOWN, and all
other unregistered signatures retain UNKNOWN. RPC headers, allowlist,
timeouts, retry policy and 10-block/100-tx maximum are unchanged.

## Offline runner and local validation

Examples from the repository root:

```powershell
python scripts/audit/replay_evm_swap_evidence_v1.py tests/fixtures/evm_swap_v1/mixed.json
python scripts/audit/replay_evm_swap_evidence_v1.py data/research/evm_recon/capture-337a9c475a284370b6e9bce383405e32 data/research/evm_recon/capture-6facaea3550344dbb30380b5ec7a5006
```

Directories are traversed for JSON files in sorted order. Point at capture
directories, not a mixed directory of summary reports: non-capture JSON is
reported as a rejected receipt. Multiple path arguments are supported; the
same file path is visited once. Counts describe evidence occurrences across
files, with a separate unique-ID count. Conflicting/repeated captures are not
silently collapsed. Empty input directories, rejected files or malformed logs
return exit 2 with diagnostics; a clean replay returns 0, Ctrl+C returns 130.
The runner emits JSON to stdout and does not write files or databases itself.

The requested local validation processed 18 receipts: **1 V3_STYLE and 10
V4_STYLE**, 11 unique IDs, with no rejected receipts or swap decodes. The first
capture directory contributed seven V4 evidences; the second contributed one
V3 and three V4. One four-topic Transfer was rejected for ERC-20 correlation,
so the aggregate runner correctly returned exit 2. This is an unsupported
Transfer layout, not a failed swap decoding. No evidence of protocol identity
or wallet trade direction follows from these counts.

Detailed emitters, signed deltas, tick, liquidity, PoolId, fee and correlations
for the requested transaction are in the local ignored report
`data/research/evm_recon/swap_evidence_v1_replay.json`. The report and all input
captures remain Git-ignored and are not committed; this document records only
validation counts. No RPC was called during validation.

## Tests and future work

Minimal independent synthetic fixtures cover mixed V3/V4 logs, opposite signs,
multiple swap indexes, Transfers, unknown topics and integer boundaries.
Mutation tests exercise malformed topics/data, noncanonical sign extension,
duplicate/mismatched logs and failed receipts. Tests block sockets and SQLite
and check that real research paths remain ignored and untracked.

Run `python -m compileall src scanner scripts tests` and `python -m pytest -q`.
Before Trade Classification V1, separate verified pool/currency resolution
and transaction-leg attribution are still required, including fee, multihop,
native asset and wallet perspective evidence. No such inference is made here.
