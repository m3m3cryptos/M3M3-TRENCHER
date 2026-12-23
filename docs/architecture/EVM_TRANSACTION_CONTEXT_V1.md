# EVM Transaction Context V1

## Purpose and boundary

EVM Transaction Context V1 preserves the observed top-level transaction
envelope needed by later evidence layers. It records `from`, `to`, `value`,
input bytes, placement, and provenance without assigning an actor or protocol
role.

The pipeline is:

```text
raw full transaction
    -> EvmTransactionContextV1
    -> Transaction Legs + transaction context
    -> future Wallet Perspective Attribution
    -> future Trade Classification
    -> Canonical BUY/SELL
```

Only the first two transitions are implemented. In particular:

- `tx.from` is the sender observed on-chain; it is not a proven trader, user,
  tracked wallet, or beneficial owner.
- `tx.to` is the top-level destination; it is not a proven router, exchange,
  pool, or trade target.
- `tx.value` is the top-level native value; it is not a proven native swap
  input and is not assigned to any individual swap leg.
- `input_selector` is only the first four bytes of an input with at least four
  bytes. No function or protocol name is inferred.

The layer performs no trace requests, internal-call inference, database access,
collector activity, wallet scoring, trading, Shadow/Fusion integration, or
Campaign Supervisor integration.

## Contract

`EvmTransactionContextV1` is immutable and uses schema
`evm-transaction-context/v1`. It contains:

- exact identity: canonical EVM chain and transaction hash;
- placement: block number and transaction index;
- envelope: normalized `from_address`, nullable `to_address`, exact uint256
  `value_wei`, complete canonical `input_data`, derived `input_selector`, and
  transaction type when explicitly present; and
- provenance: raw capture SHA-256, source identifier, schema, and deterministic
  `context_id`.

Amounts remain integers internally and decimal strings in JSON projections.
There are no floats, token decimals, symbols, prices, or role labels.

`TransactionContextIndexV1` keys observations only by `(chain, tx_hash)`.
Identical observations deduplicate. Multiple observations with the same exact
envelope agree. Different valid envelopes for one key produce `CONFLICT`; the
index never selects the latest observation. Missing exact keys produce
`MISSING`.

The transaction-leg replay also checks that a resolved context block equals the
swap/receipt block. A mismatch is reported as a context conflict and its value
is not propagated. Current receipt captures do not retain transaction index or
receipt from/to, so those optional cross-checks cannot be performed from the
archived receipts.

## Bounded acquisition

The original recon summaries retained transaction hash, block, value, and
selector, but not full input, `from`, `to`, or transaction index. A separate
acquisition was therefore required.

`scripts/audit/acquire_evm_transaction_context_v1.py` accepts explicit blocks
and target transaction hashes. Its RPC allowlist contains only:

- `eth_chainId`
- `eth_getBlockByNumber(block, true)`

An execution accepts at most 16 unique blocks, has at most three retries per
request, bounds delay and timeout, and rejects responses over 16 MiB. Requests
set `Content-Type: application/json`, `Accept: application/json`, and
`User-Agent: M3M3-Trencher/1.0`.

The capture schema is `evm-transaction-context-capture/v1`. It stores only the
explicit target transactions and the allowlisted transaction fields. It also
stores verified chain ID, sorted query bounds, a hash of each complete block
response, and a canonical selected-payload hash. It never stores the endpoint,
headers, secrets, unrelated transactions, or provider error text.

## Real evidence and replay

The one finite acquisition queried chain ID 4663 and explicit blocks 65112757
and 65112758. It made three RPC requests: one `eth_chainId` and two full-block
reads. Eight target contexts were captured under the ignored
`data/research/evm_recon/` tree. No transaction receipt, transaction-by-hash,
trace, write, database, or continuous-monitoring method was used.

The offline replay resolves all eight transaction contexts with zero missing,
zero conflicts, and zero receipt/context block mismatches. They cover all 11
swaps and 22 legs:

| Transaction | Block:index | value_wei | Selector | Swaps / legs |
| --- | --- | ---: | --- | ---: |
| `02e3e43b...ca4407` | 65112757:2 | 0 | `0x0a2b8f36` | 1 / 2 |
| `04134e70...65786f` | 65112757:9 | 125000000000000000 | `0xc1120e3d` | 1 / 2 |
| `26343eb7...184a1` | 65112757:1 | 2000000000000000 | `0x3593564c` | 1 / 2 |
| `38be271c...b6c43` | 65112757:3 | 0 | `0x765e827f` | 3 / 6 |
| `6ec8b118...fcc26` | 65112757:8 | 0 | `0x3593564c` | 1 / 2 |
| `0d832793...432be` | 65112758:4 | 17000000000000000 | `0x3593564c` | 1 / 2 |
| `d93c13b2...b2d49` | 65112758:7 | 0 | `0xc3c16ee4` | 2 / 4 |
| `f77f4408...2a349` | 65112758:6 | 100000000000000000 | `0xc1120e3d` | 1 / 2 |

Four transactions have zero top-level native value. The four nonzero values are
`2000000000000000`, `17000000000000000`, `100000000000000000`, and
`125000000000000000` wei. These values remain transaction context only.

For transaction
`0xd93c13b26d740fd09886fad053648883a11de4ad1612139b8dc0832f8f0b2d49`:

- `from_address`: `0xf9d33da08b05e3a78b878ebbedc50485d6e49374`
- `to_address`: `0x6d9807674499db1aa864875edef908b514ca9df6`
- `value_wei`: `0`
- `input_selector`: `0xc3c16ee4`
- placement: block `65112758`, transaction index `7`
- linked swaps: V4 log 27 and V3 log 34, yielding four separate legs.

The selector and addresses remain observations. The replay makes no protocol,
router, user, wallet, BUY, or SELL assertion and performs no netting.
