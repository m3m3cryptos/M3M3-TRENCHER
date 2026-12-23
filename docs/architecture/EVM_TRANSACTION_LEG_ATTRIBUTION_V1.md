# EVM Transaction Leg Attribution V1

## Scope

Transaction Leg Attribution V1 is an offline, evidence-preserving layer after
`EvmSwapEvidenceV1` decoding and pool-currency resolution. It maps the two ABI
swap amounts to the two explicitly resolved, ordered currencies. It does not
identify a wallet, infer a trade direction, assign protocol roles, value an
asset, net swaps, or create BUY/SELL events.

The implementation consists of:

- `EvmTransferCandidateV1`, an immutable projection of a validated same-receipt
  ERC-20 `Transfer` that uses the leg currency;
- `EvmSwapLegV1`, one immutable pool-economic delta for currency0 or currency1;
- `EvmSwapLegAttributionV1`, the result for one swap evidence item;
- `attribute_swap_legs`, a pure attribution function; and
- `scripts/audit/replay_evm_transaction_legs_v1.py`, a local JSON replay tool.

The layer performs no RPC calls, database reads or writes, collector activity,
trading, Shadow/Fusion integration, or Campaign Supervisor integration.

The intended pipeline is:

```text
Swap Evidence + Resolved Pool Currencies
    -> EvmSwapLegV1
    -> descriptive Transfer correlation
    -> future Wallet Perspective Attribution
    -> future Trade Classification V1
    -> CanonicalWalletEvent BUY/SELL
    -> CME
```

Only the first two transitions are implemented here.

## Definitive legs

Definitive legs are created only when `ResolvedSwapCurrenciesV1` has status
`RESOLVED`. The mapping is positional and exact:

| Leg | Currency | Raw amount |
| --- | --- | --- |
| 0 | `currency0` | `amount0_raw` |
| 1 | `currency1` | `amount1_raw` |

The signed amount is retained without decimal conversion. A positive amount is
`INCREASE` from the pool perspective, a negative amount is `DECREASE`, and zero
is `ZERO`. The sign says nothing about a tracked wallet or BUY/SELL direction.
`PARTIAL`, `UNRESOLVED`, and `CONFLICT` produce an explicit diagnostic and no
definitive legs.

V3 legs preserve the emitting pool, sender, recipient, transaction/log
identity, raw evidence hash, and currency-resolution evidence IDs. V4 legs
preserve the emitting PoolManager, PoolId, sender, swap fee, and the fee/hooks
context supplied by the selected Initialize evidence. These fields remain ABI
observations; they do not assign router, user, trader, or wallet roles.

Native currency is represented as `currency_kind=NATIVE` with a null address.
It is distinct from an unknown address and never receives an ERC-20 Transfer
lookup or an invented ETH/native symbol. If Transaction Context V1 resolves an
explicit top-level `value`, it is retained only on `EvmSwapLegAttributionV1`.
It is never automatically assigned to a swap leg. The receipt captures alone
do not contain the transaction envelope; the separate context evidence supplies
it by exact chain and transaction hash.

## Descriptive Transfer correlation

For an ERC-20 leg, candidates are validated `Transfer` logs from the same
receipt whose emitter exactly equals the resolved currency address. Candidate
amounts, endpoints, log position before/after the swap, and whether the raw
amount exactly equals the absolute leg amount are retained. Endpoint touches
are descriptive labels for the known ABI addresses: emitter/pool, sender, and
V3 recipient. They do not establish ownership or causality.

Each leg has one correlation status:

- `NO_TRANSFER_EVIDENCE`: no candidate for the resolved token;
- `ONE_EXACT_AMOUNT_CANDIDATE`: exactly one amount match;
- `MULTIPLE_EXACT_AMOUNT_CANDIDATES`: more than one amount match;
- `NON_EXACT_CANDIDATES_ONLY`: candidates exist, but none matches exactly;
- `NATIVE_NO_ERC20_TRANSFER`: native legs deliberately skip the lookup; or
- `TRANSFER_EVIDENCE_REJECTED`: a Transfer-shaped log failed strict decoding,
  or the capture reports omitted malformed logs, so absence cannot be claimed
  safely.

Candidate correlation is diagnostic. It does not change the definitive ABI
amounts or currency mapping.

## Multiple swaps

Every swap log produces its own attribution and two ordered legs. Transactions
with multiple V3/V4 swaps retain every swap and log index independently. The
replay groups their identities for inspection but does not sum, net, collapse,
or choose a primary swap.

## Offline replay result

The replay over `data/research/evm_recon/` on 2026-09-17 read 24 JSON files:
18 receipt captures, one V3 factory capture, one V4 Initialize capture, and
four prior summary artifacts that were ignored as non-raw evidence. It produced
the following result without RPC or database access:

- 11 swap evidences in 8 transactions: 1 V3 and 10 V4;
- resolution: 11 `RESOLVED`, 0 `PARTIAL`, 0 `UNRESOLVED`, 0 `CONFLICT`;
- 22 legs: 15 ERC-20 and 7 native;
- pool deltas: 11 `INCREASE`, 11 `DECREASE`, 0 `ZERO`;
- correlation: 7 `ONE_EXACT_AMOUNT_CANDIDATE`, 7
  `MULTIPLE_EXACT_AMOUNT_CANDIDATES`, 1 `NON_EXACT_CANDIDATES_ONLY`, 7
  `NATIVE_NO_ERC20_TRANSFER`, and 0 legs in the other statuses;
- 53 retained Transfer candidates; and
- one malformed Transfer-shaped log in a receipt without a decoded swap. It is
  reported in `transfer_rejections` and did not affect a swap leg.

The required multi-swap transaction
`0xd93c13b26d740fd09886fad053648883a11de4ad1612139b8dc0832f8f0b2d49`
remains as two independent swaps:

| Log | Style | Leg 0 | Leg 1 | Correlation |
| --- | --- | --- | --- | --- |
| 27 | V4 | native `81186139141148825` (`INCREASE`) | `0x08a5d78a4bc7754e8aff87b4509e007baeb685f3` `-99354016693144912926337` (`DECREASE`) | native skip; two exact ERC-20 candidates |
| 34 | V3 | `0x0bd7d308f8e1639fab988df18a8011f41eacad73` `79562416358325849` (`INCREASE`) | `0x5fc5360d0400a0fd4f2af552add042d716f1d168` `-194049257` (`DECREASE`) | two exact candidates for each leg |

No values in that transaction were netted across the V4 and V3 swaps.

## Replay command

```powershell
python scripts/audit/replay_evm_transaction_legs_v1.py data/research/evm_recon/
```

The command reads local JSON and writes one canonical JSON report to stdout.
It does not alter the captures. `data/research/evm_recon/` remains ignored and
is not part of the implementation commit.
