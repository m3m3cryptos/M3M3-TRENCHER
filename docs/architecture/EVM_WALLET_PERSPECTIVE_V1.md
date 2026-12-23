# EVM Wallet Perspective Attribution V1

## Purpose and boundary

Wallet Perspective V1 answers one narrow question: for an explicitly supplied
EVM address, which transaction observations touch that address directly? The
caller must provide `wallet_address`. The implementation never chooses
`tx.from`, a swap sender, a recipient, a pool, or a Transfer endpoint as the
target automatically.

The pipeline is:

```text
Transaction Context
+ Transaction Legs
+ validated direct Transfer evidence
+ Explicit Target Wallet
        -> EvmWalletPerspectiveV1
        -> coverage and direct flows
        -> future Role / Trade Classification
           or Trace Evidence when direct evidence is insufficient
```

This layer does not implement the future stages. It makes no trader, user,
router, protocol, BUY, SELL, token-bought, or token-sold assertion.

## Contracts

`EvmWalletPerspectiveV1` uses schema `evm-wallet-perspective/v1` and has a
deterministic identity over the exact chain, transaction, explicit wallet,
transaction context, swaps, and legs. It preserves:

- whether the wallet exactly equals top-level `tx.from` or `tx.to`;
- one descriptive sender/recipient match record per swap;
- every validated direct ERC-20 Transfer touching the wallet;
- per-currency direct Transfer totals and status;
- limited top-level native call-entry evidence; and
- explicit coverage flags and native visibility limitations.

Address matches are evidence only:

- `tx.from` match is not proof that the address is the trader;
- `swap.sender` match is not proof that the address is the trader;
- V3 recipient match is not proof that the address bought an asset;
- a direct token flow is not a trade classification; and
- top-level `tx.value` is not the final native balance change.

All amounts are exact integers internally and decimal strings in JSON. The
contracts contain no decimals, USD values, symbols, floats, protocol names, or
wallet-role labels.

## Direct ERC-20 evidence

Only strictly decoded same-receipt ERC-20 `Transfer` logs create direct token
flows:

- `from == wallet` creates `OUT`;
- `to == wallet` creates `IN`; and
- `from == wallet == to` creates one `SELF_TRANSFER` observation.

A self-transfer contributes neither direct-in nor direct-out totals and cannot
create a false net flow. Every individual Transfer remains available even when
there are several for the same currency.

Each flow retains the token address, uint256 amount, log index, endpoints,
receipt hash, and its position before or after every swap in the transaction.
Leg relations are deliberately plural:

- `candidate_related_leg_ids` contains every ERC-20 leg in the transaction with
  the same currency;
- `exact_amount_related_leg_ids` is the subset whose absolute raw amount equals
  the Transfer amount.

The layer does not select the nearest leg or collapse multiple exact matches.

Per-currency projections use `DIRECT_IN_ONLY`, `DIRECT_OUT_ONLY`,
`DIRECT_IN_AND_OUT`, `SELF_ONLY`, or `NO_DIRECT_FLOW`. Totals and net values use
only direct Transfers touching the explicit wallet. Pool deltas and native
value are never mixed into these totals.

## Top-level native evidence

When `tx.value > 0`, an exact wallet match can produce:

- `TOP_LEVEL_NATIVE_OUT` for `wallet == tx.from`;
- `TOP_LEVEL_NATIVE_IN` for `wallet == tx.to`; or
- `TOP_LEVEL_NATIVE_SELF` when both endpoints equal the wallet.

This describes value attached to the top-level call. It does not describe a
swap payment, proceeds, refunds, settlement, or final balance. A zero value
produces no native movement. Native swap legs never create wallet flows from
their pool-delta sign.

If a transaction contains a native swap leg, the perspective records
`NATIVE_INTERNAL_FLOW_UNOBSERVED` and `INCOMPLETE_NATIVE_VISIBILITY`. Without
traces, V1 cannot observe internal native transfers, refunds, hook payments, or
router settlement.

## Offline replay

`scripts/audit/replay_evm_wallet_perspective_v1.py` accepts local evidence and
one or more explicit `TX_HASH=WALLET_ADDRESS` targets. Missing targets are
reported instead of deriving them from transaction context. The runner reuses
Transaction Leg Replay V1, which now exposes each receipt's validated Transfers
once per transaction. It performs no RPC, database, trace, or live collection.

For the real replay, the eight observed `tx.from` addresses were supplied
explicitly as analysis targets. This means “analyze the observed sender's
perspective,” not “the sender is the proven trader.”

| Transaction | Target wallet | ERC-20 IN | ERC-20 OUT | Top-level native | Sender / recipient matches | Coverage |
| --- | --- | ---: | ---: | --- | ---: | --- |
| `02e3…4407` | `4381…2646` | 0 | 0 | none, value 0 | 0 / 0 | no direct flow; native incomplete |
| `0413…786f` | `b824…4bca` | 1 | 0 | OUT `125000000000000000` | 0 / 0 | mixed direct; native incomplete |
| `0d83…32be` | `b380…2752` | 1 | 0 | OUT `17000000000000000` | 0 / 0 | mixed direct; native incomplete |
| `2634…84a1` | `1118…04d8` | 1 | 0 | OUT `2000000000000000` | 0 / 0 | mixed direct; native incomplete |
| `38be…6c43` | `4337…8d0e` | 0 | 0 | none, value 0 | 0 / 0 | no direct wallet flow |
| `6ec8…cc26` | `6026…0dcb` | 0 | 1 | none, value 0 | 0 / 0 | direct ERC-20; native incomplete |
| `d93c…2d49` | `f9d3…9374` | 0 | 0 | none, value 0 | 0 / 0 | no direct flow; native incomplete |
| `f77f…a349` | `00b4…eadf` | 1 | 0 | OUT `100000000000000000` | 0 / 0 | mixed direct; native incomplete |

Across the sample there are four direct ERC-20 inputs, one direct ERC-20 output,
no self-transfers, and four top-level native outputs. All five token flows have
one objective same-currency candidate leg and one exact amount leg match. Five
transactions have direct ERC-20 evidence; four also have top-level native
evidence. Three have no direct wallet flow. No target matches a decoded swap
sender or V3 recipient.

### Transaction `d93c…2d49`

The explicit target is `0xf9d33da08b05e3a78b878ebbedc50485d6e49374`.
It equals `tx.from`, while `tx.value` is zero. The receipt contains the V4 swap
at log 27 and V3 swap at log 34, producing four legs over one native and three
ERC-20 currency occurrences. None of the six validated Transfers has the target
as `from` or `to`. Consequently:

- direct ERC-20 IN: 0;
- direct ERC-20 OUT: 0;
- candidate or exact related legs from wallet-direct flows: 0;
- swap sender matches: 0;
- V3 recipient matches: 0;
- top-level native movement: none; and
- native/internal settlement remains unobserved.

The perspective does not attribute any of the four pool legs to the target.

## Sample decision

The sample supports **B: Trace Evidence V1 should precede strict Trade
Classification**. Seven of eight transactions contain a native swap leg whose
internal native flow remains unobserved. The eighth has no direct wallet flow at
all. Thus all eight still require internal-flow evidence for a complete wallet
perspective, even though five have useful direct ERC-20 evidence. This decision
describes evidence coverage only; no trace implementation is part of V1.
