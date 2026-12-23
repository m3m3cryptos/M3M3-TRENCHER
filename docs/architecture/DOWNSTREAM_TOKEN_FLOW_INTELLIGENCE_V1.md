# Downstream Token Flow Intelligence V1

## Contract boundary

The core distinctions are contractual:

`BUY != TRANSFER != DOWNSTREAM SELL != COMMON OWNERSHIP`

`CanonicalWalletTradeV1` remains the only authority for BUY and SELL.
`CanonicalWalletAssetTransferV1` describes an exact positive quantity moving
from one wallet authority to another. It has no price, USD value, PnL, venue,
protocol, ownership, insider, team, developer, or bundler meaning.

An observed `A -> B -> SELL` means only that an asset acquired by A was
observed propagating compatibly to B and that B later produced a canonical
SELL for the same asset under the stated coverage. It does not mean that A
controls B or that the two wallets belong to one person.

## Existing components audited

V1 reuses these semantic authorities:

- `SolanaTransactionEvidenceV1` for immutable standard `getTransaction`
  evidence, parsed instructions, exact token balances, account owners, and
  token deltas.
- `CanonicalWalletTradeV1` for BUY/SELL direction and exact executed target
  quantity.
- `CanonicalAssetReferenceV1`, UTC normalization, exact raw integer scaling,
  evidence hashes, and the append-only dedicated-store pattern.

The old `wallet_graph` scaffolding contains a future relation name,
`transfer_between_wallets`, but its `GraphActivityEvidenceV1` only wraps a
wallet event and has no bilateral SPL evidence, exact quantity, or lineage.
V1 therefore adds a descriptive `GraphAssetTransferEvidenceV1` bridge. It does
not create the legacy `WalletRelation`, change reputation, or assign a score.

## Canonical Solana transfer extraction

The Solana adapter accepts one validated `SolanaTransactionEvidenceV1`, an
explicit watched source wallet, an explicit target token, and any canonical
trades already demonstrated for the transaction. It performs no RPC, database
access, or provider calls.

Only parsed SPL `transfer` and `transferChecked` instructions are candidates.
The source and destination fields are token accounts. V1 resolves their wallet
authorities from pre/post token-balance ownership evidence and stores both the
wallet owners and token accounts. It requires:

- exact target mint correlation;
- an exact positive raw instruction amount and consistent decimals;
- explicit, conflict-free source ownership by the watched wallet;
- an explicit, distinct destination owner;
- a demonstrated source decrease and compatible destination increase; and
- aggregate instruction amounts that do not exceed either demonstrated delta.

`COMPLETE` means aggregate source and destination deltas both match the parsed
transfer partition. `PARTIAL` requires the parsed transfer and both owners but
the transaction has additional compatible movement on an endpoint. Missing
owners, owner conflicts, different mints, wrong delta directions, or amount
conflicts produce no canonical transfer.

A canonical BUY or SELL for the same source wallet and transaction vetoes
transfer extraction for both its target and quote assets. This keeps swap
routing, pool/vault movement, and execution fees out of downstream lineage.
The adapter never labels an address as a pool or protocol; absence of enough
evidence remains absence of a transfer.

## Lineage and propagation

Only a canonical BUY creates `WalletTokenLineageV1`. Its deterministic identity
is rooted in the canonical BUY event. Every accepted transfer creates one
`WalletTokenPropagationEdgeV1`; A to B is hop 1, B to C is hop 2, and so on.
Splits are independent edges. Repeated inputs are deduplicated by deterministic
transfer ID.

`LineageWatchPolicyV1` defaults to three hops, twenty wallets, and 24 hours.
All limits are configurable exact integers. Expansion stops at a limit,
expiry, ambiguous inventory, or insufficient amount. There is no recursive
crawler and no live orchestration in V1. A future watcher can use the same
policy and deduplicate by chain, wallet, lineage, and transfer ID.

Each node tracks raw quantities received from the lineage, transferred onward,
observed in canonical SELLs, strongly attributed to a SELL, and remaining.
An edge that would exceed the parent's remaining lineage amount is not added
and reports `LINEAGE_AMOUNT_CONFLICT`. No float arithmetic is used.

## Inventory and downstream SELL attribution

Strong attribution requires explicit balance evidence showing zero target
balance immediately before the lineage receipt, no competing inbound lineage,
and a later canonical SELL no larger than the remaining clean lot. This yields
`DOWNSTREAM_SELL_ATTRIBUTION = STRONG`.

A positive preexisting balance, another inbound lineage, or missing balance
evidence makes attribution mixed or unknown. The system may report that the
wallet received X and later sold Y of the same asset, but it does not use FIFO
or LIFO and does not claim that Y came from this lineage. Such a SELL is
`AMBIGUOUS`; remaining lineage quantity is null. Ambiguity also stops further
propagation from that node.

A token balance decrease, parsed transfer, DEX instruction, or vault
destination never becomes a downstream SELL. Only a matching
`CanonicalWalletTradeV1` SELL can populate downstream sale fields.

## Descriptive status and future Smart Money use

`WalletTokenLineageStatusV1` reports root propagation, strong downstream sold
quantity, downstream re-transfer quantity, root remaining quantity when
supported, recipients, maximum hop, attribution counts, coverage, and reason
codes. It has no score or recommendation.

Future Smart Money analysis must keep direct SELL, downstream transfer, and
downstream canonical SELL as separate views. If A buys 1,000,000, directly
sells zero, transfers 900,000, and downstream wallets canonically sell 700,000,
describing A as holding or having “diamond hands” for 1,000,000 would contradict
the observed propagation.

## Storage and graph bridge

`CanonicalWalletAssetTransferStoreV1` uses a dedicated append-only SQLite
database. Identical appends are idempotent; conflicting identities fail.
Queries cover source wallet, destination wallet, asset, transaction, chain,
and time range. Canonical trades remain in their existing store.

The graph bridge exposes only `transfer_between_wallets` evidence backed by the
canonical transfer. It never emits `related`, `same_owner`, `team`, `insider`,
`dev`, or `bundler` assertions.
