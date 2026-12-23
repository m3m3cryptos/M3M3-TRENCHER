# Read-only EVM reconnaissance V1

Baseline: `f016d6e9c98336c0027ac4e8829eb9c0696f2b79` on
`experiment/data-repository-prep`.

## Autopsy and scope

The existing `m3m3.core.config` loads `ROBINHOOD_RPC_URL` from the environment
or repository `.env`, without an endpoint default. The prior EVM adapter is
offline: receipt/block validation, Transfer ABI parsing and canonical wallet
perspectives. It has no RPC client. Existing swap/pool references are GMGN
snapshot fields, aggregate features or architecture proposals; none proves
a deployed Robinhood router, pool, factory or DEX identity. No protocol is
assumed from those names.

The new tool lives entirely in `scripts/audit/robinhood_evm_recon_v1.py`.
It reuses hex, quantity and Transfer layout validation helpers from the
offline adapter, without modifying it or CanonicalWalletEventV1. It emits
reports, not wallet events. It does not import storage, start a collector,
connect CME, or change campaign, Shadow/Fusion, training or trading.

## Bounded RPC transport

Only these methods pass the transport allowlist:

* `eth_chainId`
* `eth_blockNumber`
* `eth_getBlockByNumber` (full transaction objects requested)
* `eth_getTransactionReceipt`

Every other method is rejected before network IO. One invocation visits a
finite ascending window, anchored to the initial latest height. Defaults are
3 blocks, 25 transactions, 1-second inter-request delay, 15-second timeout,
2 retries. Hard limits: 10 blocks, 100 transactions, 3 retries, 60-second
timeout/delay and 16 MiB response size. Missing/invalid tx entries also consume
the transaction budget. Block bodies may contain more transactions than the
receipt inspection cap; only the capped subset is inspected.

Transport/timeout errors, HTTP 429/5xx and explicitly listed transient RPC
codes (-32005, -32016, -32603) may retry. Backoff is
`min(30, delay * 2**(attempt+1))`, in addition to normal delay between attempts.
Other RPC errors and malformed envelopes stop that request. There is no
background loop, automatic rerun or endpoint fallback. Ctrl+C returns the
partial report and exit 130. Exit 2 covers unavailable configuration,
partial/incomplete reconnaissance or invalid output; exit 0 is a complete
bounded inspection, not proof of complete chain coverage.

Provider error text, HTTP headers, endpoint URL and credentials are never
included in output. Error reasons are fixed messages. Request IDs are checked.
No runtime package installation or extra SDK is required.

## Report interpretation

The report includes reported chainId, sampled window, inspected block numbers,
transaction cap status, transaction hashes, receipt validity/failure counts,
raw log counts, valid distinct emitters, selectors and decimal-string native
values in wei. A nonzero top-level tx value is counted as observed movement
only with a successful receipt. Internal native flows, gas attribution and
wallet-level balances remain UNKNOWN without traces. Receipt identity must
match the requested tx and block; malformed/removed/mismatched logs are
counted separately and excluded from aggregates.

`receipts_valid` includes both successful and failed structurally valid
receipts; `receipts_failed` is its reverted subset. Missing/invalid receipts
retain null transfer counts, not fabricated zero activity. Failed receipts
with logs are inconsistent and rejected. Per-tx `logs_count` includes rejected
logs; `valid_logs_count` and emitter/topic aggregates use only validated logs.
Anonymous logs have no topic0 entry but count toward emitters/log totals.

Every topic0 row reports count, unique emitters, up to five sample hashes and
addresses, and its exact signature match or UNKNOWN. The small explicit
registry currently contains:

| Signature | Topic0 | Evidence |
| --- | --- | --- |
| `Transfer(address,address,uint256)` | `0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef` | [ERC-20](https://eips.ethereum.org/EIPS/eip-20) |
| `Swap(address,uint256,uint256,uint256,uint256,address)` | `0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822` | [Uniswap V2 interface](https://github.com/Uniswap/v2-core/blob/master/contracts/interfaces/IUniswapV2Pair.sol) |

Hashes use the canonical Solidity signature with uint expanded to uint256
and Keccak-256, not SHA3-256. The Swap name is a signature match only: clones
and arbitrary contracts can emit the same topic. The registry is deliberately
incomplete; unregistered signatures, including other swap ABIs, remain UNKNOWN.
No contract is labeled Uniswap, DEX, router or pool.

The registry is now extended with Approval and V3/V4-style Swap signatures;
Pattern D includes V2/V3/V4 topic matches. Exact layouts and the independent
offline decoder are documented in [EVM Swap Evidence V1](EVM_SWAP_EVIDENCE_V1.md).
The two-row table above records the original registry. These additions leave
protocol attribution UNKNOWN and do not change transport or inspection limits.

Transfer topic counts include any validated log carrying that topic (the
signature is shared with ERC-721). `transfer_logs` additionally requires the
ERC-20 shape: three topics, padded indexed addresses and one uint256 data
word. Zero-address and zero-amount Transfer-shaped logs are included in this
reconnaissance, unlike the canonical adapter's mint/burn filtering policy.
No canonical event conversion is performed here.

Non-exclusive descriptive patterns:

| Label | Observation only |
| --- | --- |
| A | Exactly one ERC-20-shaped Transfer |
| B | At least two ERC-20-shaped Transfers |
| C | Transfers emitted by at least two distinct contracts |
| D | Registered Swap topic0 plus Transfers; ABI payload/contract role not established |
| E | Unregistered topic0 plus Transfers |

Selectors are the first four input bytes when available. There is no selector
name lookup, swap decoding, BUY/SELL output or inferred wallet role.

## Usage and optional capture

Configure `ROBINHOOD_RPC_URL` privately through the existing environment or
`.env` mechanism. The endpoint is intentionally not a CLI flag or report field.

```powershell
python scripts/audit/robinhood_evm_recon_v1.py --blocks 3 --max-transactions 25 --request-delay 1
python scripts/audit/robinhood_evm_recon_v1.py --blocks 10 --max-transactions 100 --request-delay 2 --output-json data/research/evm_recon/report.json --capture --capture-limit 5
```

`--start-block` is optional and cannot exceed the initially observed latest
height. Do not automatically repeat an invocation to fill an empty sample.

By default nothing is written. `--output-json` permits only a new `.json` file
inside `data/research/evm_recon`; existing files and database targets are
refused. `--capture` writes at most 5 receipts by default (maximum 10), in a
unique subdirectory below the same Git-ignored research root. Captures contain
only validated receipt/log fields and matching block number/hash/timestamp,
with chainId and malformed-log omission count. Provider extras, URLs, headers
and error messages are omitted. These are sanitized projections, not exact
wire-response archives. Reports list every capture path and output path.

Capture receipt/block envelopes can supply future offline replay; the caller
must still choose a verified chain namespace, observed wallets, observation
time and separately evidenced decimals. Nothing here populates a database or
automatically commits actual chain captures. Report content is deterministic
for fixed mocked responses with capture disabled; capture directory names are
deliberately unique.

## Session reconnaissance result and next evidence

No configured endpoint was present in this session: `ROBINHOOD_RPC_URL` was
empty, and no repository `.env` existed. The tool's configuration check returned
`not_run` with zero RPC requests. No alternate endpoint was selected and no
live attempt, receipt capture or real topic distribution was fabricated.

Consequently chainId, current blocks/transactions, frequent emitters, real
multi-transfer patterns, swap-signature matches and unknown signature samples
remain UNKNOWN. There is not yet real evidence sufficient to choose a
Robinhood Trade Classification V1 protocol implementation.

Before classification, obtain one bounded report and sanitized samples, then
verify chain/environment identity, deployed contract/factory provenance,
relevant ABIs and token identities/decimals. Establish transaction-level leg
attribution, fees, multihop/native semantics and distinctions from liquidity,
bridging and mint/burn with offline tests. A topic match alone is insufficient.

Mock tests cover chain/latest queries, traversal/caps, receipts/failures,
topic/Transfer recognition, UNKNOWN preservation, selectors/native values,
determinism, bounded retry/backoff, interruption, sanitization, method allowlist
and prohibited network/database IO. Required repository validation remains:
`python -m compileall src scanner scripts tests` and `python -m pytest -q`.
