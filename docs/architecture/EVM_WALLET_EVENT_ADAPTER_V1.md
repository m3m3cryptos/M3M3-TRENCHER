# Generic EVM / Robinhood wallet event adapter V1

## Scope and autopsy

Baseline: `2cc39ec72424c628e88c28e45ba8366b0c9d3a08`, branch
`experiment/data-repository-prep`. This adapter works exclusively on local
sanitized fixtures. It has no HTTP, RPC client, polling, WebSocket or live
collector. No changes to Shadow/Fusion, Campaign Supervisor, GMGN, CME scoring,
canonical contracts, existing storage, datasets, training or trading.

The pre-edit review of `events/`, `wallet_intelligence/`, `capital_migration/`
and `storage/` confirmed these reusable boundaries:

* `CanonicalWalletEventV1` already validates immutable identity, time,
  precision and provenance; `WalletEventAdapterV1` accepts bytes plus a fixed
  observation timestamp. No provider code belongs in that contract.
* `WalletEventStoreV1` verifies evidence hashes and stores exact bytes in a
  dedicated append-only DB. Existing application repositories and legacy
  wallet tables do not offer the same identity semantics and are not used.
* `wallet_activity` and `activity_timeline` already consume transfer events;
  no holder snapshots need to become transactions.
* `detect_canonical_migrations` explicitly ignores transfers. There is no
  swap classification to reuse and no CME change is necessary.
* A repository search found Robinhood namespaces, GMGN fixtures and an unused
  `ROBINHOOD_RPC_URL` configuration variable, but no EVM receipt/log parser or
  live EVM acquisition implementation. The core `canonical_chain` alias
  helper is reusable; its Solana aliases are explicitly rejected here.

## Pipeline

```text
local JSON-RPC receipt + matching block response
    -> receipt/block identity validation
    -> ERC-20 Transfer ABI log parser
    -> explicit observed-wallet perspectives
    -> CanonicalWalletEventV1
    -> optional NEW dedicated / temporary WalletEventStoreV1
```

`src/m3m3/ingestion/evm/wallet_v1.py` implements
`EvmWalletEventAdapterV1`. `normalize(raw, observed_at_utc=...)` satisfies the
existing adapter protocol; `parse(...)` additionally returns accepted events,
exact evidence bytes and per-log rejection diagnostics. Use `parse` for
audits so partially rejected receipts are visible.

Robinhood is configuration (`chain="robinhood"`), not a special parser branch.
The same parser supports another explicit EVM namespace, including an
environment-specific namespace such as `eip155:12345`. Namespace assignment is
caller-supplied: a receipt alone cannot establish chain identity. Do not reuse
one namespace across mainnet and testnet. No Robinhood chain ID, endpoint,
network availability or finalized status is assumed or asserted.

## Input and metadata

A replay fixture is an object with:

| Key | Meaning |
| --- | --- |
| `chain` | Explicit chain namespace; core aliases normalize `ETH` to `ethereum`, `RobinHood` to `robinhood` |
| `observed_wallets` | Nonempty collection of explicitly watched, nonzero EVM addresses |
| `token_decimals` | Optional separate address-to-integer/null metadata map; valid integers are 0..255 |
| `observed_at_utc` | Fixed aware ISO timestamp, never generated from the replay clock |
| `source_identifier` | Optional input source label; default `evm:receipt-transfer/v1` |
| `rpc.receipt` | Successful JSON-RPC 2.0 `eth_getTransactionReceipt` response |
| `rpc.block` | Matching JSON-RPC 2.0 `eth_getBlockByNumber` response |

The parser API takes only `rpc` as JSON bytes, with chain, wallet collection
and decimals supplied separately in its constructor. Fixtures package them
together for convenient offline replay. There is no metadata lookup on the
network. The map is scoped to this adapter's chain and copied on construction.
Conflicting checksum/lowercase metadata entries are rejected.

Receipts require successful `status=0x1`, transaction hash, block hash, block
number and a log list. Block number/hash must match; timestamp comes only
from that block. Pending/null/error responses, missing/failed status, missing
timestamps and inconsistent block identity reject the entire bundle. Older
pre-status receipts are outside V1. No timestamp is guessed.

## EVM identity and log parsing

* Chain namespaces become canonical lowercase using `canonical_chain`;
  `sol`, `solana` and its `mainnet` alias are rejected by this EVM adapter.
* Addresses require exactly 20 hex bytes and transaction/block hashes 32
  bytes. Input case is accepted and folded to lowercase; `0x` is preserved.
  This canonicalizes identity, not EIP-55 checksum validation.
* Quantities use compact prefixed hex (`0x0` for zero, no leading zeros).
  Uppercase hex characters/prefix are tolerated and normalized.
* `event_index` is the receipt log's integer `logIndex`, never array position.
  Duplicate log indexes reject all affected Transfer occurrences, even when
  token addresses differ. This prevents choosing arbitrary conflicting data.
* Transfer topic is
  `0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef`.
  Exactly three topics and one 32-byte data word are required. Indexed
  addresses must have zero ABI padding. The common four-topic NFT layout is
  rejected, not interpreted as fungible token amount.
* Transfer logs must match receipt tx/block identity. Removed logs are
  rejected. Unrelated topic0 values are ignored. Malformed Transfer logs are
  reported independently, preserving valid siblings.

The canonical event ID continues to use chain, tx hash, log index, wallet,
token and direction as defined in [Wallet Event Pipeline V1](WALLET_EVENT_PIPELINE_V1.md).
Checksum case cannot create another identity. Reordering logs cannot change
IDs; output ordering is stable by `(event_index, wallet_address, event_type)`.
No EVM address rule is applied to Solana or added to the provider-neutral core.

## Wallet perspective and strict semantics

**TRANSFER != BUY/SELL.** For A -> B, the adapter emits `TRANSFER_OUT` for A
only if A is watched, and `TRANSFER_IN` for B only if B is watched. Observing
both produces two distinct event IDs with shared RAW evidence and the same
log index. Watching neither produces no events. Self-transfers produce both
directions for the same watched wallet, with distinct IDs and net zero token
flow when the amount is known.

`counterparty_address` records the other endpoint without classifying it as
an EOA, pool, router, developer or smart-money wallet. Contract emitters are
not independently authenticated: the parser recognizes the ERC-20 ABI shape,
not an attestation that an arbitrary contract conforms to ERC-20.

Zero-value transfers are retained. For any zero-address endpoint, the whole
log is filtered and counted as `filtered_mint_burn`. V1 emits neither the
zero-address perspective nor the nonzero endpoint perspective for such logs.
This deliberate coverage limitation avoids disguising mint/burn as ordinary
wallet-to-wallet activity. Raw evidence retains the log. Zero-address cannot
be watched and cannot be a token emitter. No BUY, SELL, MINT or BURN canonical
events are generated in this adapter.

## Exact amounts and unknown metadata

The data word is retained in evidence and decoded as an unsigned 256-bit
integer. With known decimals, constructing Decimal's `(sign, digits,
exponent=-decimals)` tuple yields exact units without float or context-dependent
division. This covers uint256 maximum and decimals 0..255.

Without decimals (absent token entry, absent map or explicit null), both
`token_amount` and `token_decimals` are `None`. An atomic zero with unknown
decimals also stays unknown: metadata is never invented. Raw integer evidence
allows future reprocessing when metadata becomes available; V1 storage will
reject overwriting an existing identity, so enrichment needs a separate
version/reconciliation policy. Native amounts, USD values, token price and
liquidity remain unknown. No valuation is derived from a Transfer.

## Reproducible evidence

The exact hash preimage is UTF-8, sorted-key, compact ASCII JSON of:

```text
{
  adapter_version, chain, source_identifier, observed_at_utc,
  observed_wallets: sorted normalized addresses,
  token_decimals: normalized metadata map,
  rpc: parsed original receipt/block bundle
}
```

The adapter preserves RPC field values (including raw amounts and case) and
all logs inside this envelope. JSON whitespace/key order is normalized; array
order is preserved. Duplicate JSON keys and NaN/Infinity are rejected.
`raw_evidence_hash` is SHA-256 of exactly `result.raw_evidence`; these are the
bytes passed to `WalletEventStoreV1.append`. Do not pass the original fixture
bytes to storage with this hash. The envelope is itself replayable and
contains all metadata/configuration required to reproduce the events.

`source_event_id` is
`{chain}:{normalized_tx_hash}:log:{decimal_log_index}:{wallet}:{event_type}`.
Two perspectives point to the same tx/log and evidence but have distinct
source IDs. Changes to metadata, watched wallets, observation time or source
bytes can change the evidence hash without changing chain-event identity.
Different source observations are not silently reconciled.

## Runner and fixtures

From the repository root:

```powershell
python scripts/audit/replay_evm_wallet_events_v1.py tests/fixtures/evm_wallet_v1/transfer_both.json
python scripts/audit/replay_evm_wallet_events_v1.py tests/fixtures/evm_wallet_v1/multiple_logs.json --temporary-store
python scripts/audit/replay_evm_wallet_events_v1.py tests/fixtures/evm_wallet_v1/transfer_both.json --store wallet-replay-new.sqlite --include-events
```

Default mode writes nothing. `--temporary-store` persists, closes and reloads
events/evidence for verification, then removes its temporary database.
`--store` requires exclusive creation of a **new** file; every existing path
is refused before SQLite opens it. No application database default is used by
the runner, and no Shadow/Fusion store is used. A repeated persisted replay
requires a new path, consistent with append-only identity constraints.

Reports contain logs processed, events produced/stored, watched and emitted
wallets, tokens, direction counts, unknown amounts, ignored logs, zero-address
filters, per-position errors, event IDs and evidence hash. Exit 0 means no
rejections; exit 2 signals partial log rejection or fatal input/storage error.
For partial log rejection, valid siblings can still be stored, and the report
makes this explicit. Fatal receipt/block errors occur before persistence.

All six fixtures in `tests/fixtures/evm_wallet_v1/` are synthetic sanitized
data, not captured live chain evidence:

| Fixture | Logs | Events | IN / OUT | Notes |
| --- | ---: | ---: | --- | --- |
| `transfer_sender.json` | 1 | 1 | 0 / 1 | Sender only |
| `transfer_receiver.json` | 1 | 1 | 1 / 0 | Receiver only |
| `transfer_both.json` | 1 | 2 | 1 / 1 | Checksummed example addresses |
| `transfer_lowercase.json` | 1 | 2 | 1 / 1 | Same identity, lowercase representation |
| `multiple_logs.json` | 4 | 8 | 4 / 4 | Repeated token/tx, decimals 6/9/18, uint256 max |
| `edge_cases.json` | 7 | 4 | 2 / 2 | Two zero-address filters; one malformed, one unrelated, one unobserved; unknown decimals and zero amount |

The edge-case fixture intentionally returns exit 2 with one rejected log.
Tests additionally cover self-transfers, invalid/pending receipts, metadata
conflicts, removed logs, identity mismatches, duplicate indexes, exact
evidence reconstruction, storage/reload, runner determinism and network
calls forbidden through socket patches plus import-boundary checks.

Validation completed with `python -m compileall src scanner scripts tests`
and `python -m pytest -q`: 291 passed (55 new tests). All six CLI replays with
temporary storage completed with the expected exit status and verified reload:
15 input logs, 18 events, two filtered mint/burn logs and one intentionally
malformed log rejected. These totals include repeated transfer scenario
fixtures; they are validation counts, not unique on-chain activity.

## What remains for Trade Classification V1

A future classifier needs explicit protocol-specific swap/trade evidence,
validated event ABIs and protocol/contract provenance, transaction-level leg
attribution and direction semantics, fee/multihop/native-asset handling, and
separate valuation evidence. It must distinguish swaps from transfers,
mint/burn, liquidity changes, bridges and other movements with tests. None
of those roles can be inferred from a standalone Transfer. Reorg/finality
handling, trusted chain identity and live acquisition are separate future
work; this replay does not establish canonical chain inclusion.

References used to check encoding and event layout:
[ERC-20 specification](https://eips.ethereum.org/EIPS/eip-20) and
[Ethereum JSON-RPC reference](https://ethereum.org/developers/docs/apis/json-rpc/).
