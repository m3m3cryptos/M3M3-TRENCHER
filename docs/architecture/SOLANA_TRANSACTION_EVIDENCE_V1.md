# Solana Transaction Evidence V1

## Architectural rule

**M3M3 CORE MUST NOT REQUIRE PAID OR AUTHENTICATED RPC SERVICES.**

Canonical Solana evidence is defined exclusively from the standard JSON-RPC
`getTransaction` response. Optional providers may improve rate limits or
reliability, but cannot change evidence identity, parsing, balance arithmetic,
or wallet projection semantics. GMGN and other proprietary APIs are not inputs
to this layer.

The future pipeline is:

```text
standard getTransaction response
        -> SolanaTransactionEvidenceV1
        -> Explicit Wallet Delta
        -> future Solana Trade Classification
        -> CanonicalWalletEventV1
        -> CME / Wallet Graph
```

Only the evidence and explicit-wallet delta stages exist in V1. There is no
BUY/SELL, protocol identity, commercial program attribution, pricing, database
write, collector, training, or trading behavior.

## Canonical transaction evidence

`SolanaTransactionEvidenceV1` uses schema
`solana-transaction-evidence/v1` and chain namespace `solana:mainnet`. Its
deterministic evidence ID binds schema, chain, signature, and slot. The contract
preserves:

- exact signature, slot, nullable UTC block time, version, success/error and
  fee in lamports;
- effective account keys in exact order, including signer, writable and source
  flags;
- the first signer account as the demonstrated fee payer;
- outer instructions in message order and inner instructions by parent outer
  index and inner order;
- exact pre/post SOL balances and signed lamport deltas;
- exact raw pre/post token balances and token deltas;
- logs in their original order; and
- the SHA-256 of the source response and a source identifier.

Solana addresses must decode to exactly 32 bytes and signatures to 64 bytes
under base58. Legacy and version-0 transactions are supported when the response
contains the necessary account keys. For raw string account keys, standard
header counts derive signer/writable flags. `meta.loadedAddresses` appends
writable and readonly lookup-table addresses to construct the effective account
list.

Failed transactions are evidence. `success` is false when `meta.err` is
present, while available fee, balances, instructions, inner instructions and
logs remain preserved. An optional standard `transactionIndex` is accepted only
as an exact nonnegative integer. Structured errors and parsed instruction data
reject floating-point values, except that the lossy SPL `uiAmount` display field
is omitted when the same token-amount object supplies exact `amount`, `decimals`
and `uiAmountString` values.

## SOL balances and fee

`SolanaLamportDeltaV1` is positional:

```text
delta_lamports = post_lamports - pre_lamports
```

Only the fee-payer row also exposes:

```text
fee_adjusted_lamport_delta = delta_lamports + fee_lamports
```

This removes the observed network fee from that account's raw balance delta.
It does not identify a payment, proceeds, a swap amount, or final economic role.
No other account receives a fee adjustment.

## Token balances and deltas

`SolanaTokenBalanceV1` uses `uiTokenAmount.amount` as a canonical decimal
integer string and stores it internally as an integer. `uiAmount` and
`uiAmountString` never participate in calculations. Each balance binds exact
account index, effective account address, mint, optional explicit owner,
optional program ID, raw amount and decimals.

Pre/post balances join only by `(account_index, mint)`:

- present on both sides: `PERSISTING`;
- post only: pre amount is demonstrated as zero and status is
  `ACCOUNT_APPEARED`;
- pre only: post amount is demonstrated as zero and status is
  `ACCOUNT_DISAPPEARED`.

The signed raw delta has status `INCREASE`, `DECREASE` or `ZERO`. A changed
explicit owner produces `OWNER_CONFLICT`; missing owner evidence produces
`UNKNOWN`. Decimal contradictions are rejected instead of silently repaired.
Different token accounts with the same mint remain distinct.

## Instructions, inner instructions and logs

Both parsed and partially decoded standard instructions are retained. V1 keeps
the provided `program`, `programId`, parsed JSON, account references and exact
data, but does not map them to Jupiter, Raydium, Pump, Meteora or any commercial
protocol identity.

Inner instructions remain ordered within their parent outer instruction. They
provide execution evidence that is unavailable from the outer message alone,
without becoming trade semantics. Log text is retained by index and is not
parsed into BUY/SELL claims.

## Explicit wallet delta projection

`project_solana_wallet_deltas(evidence, explicit_wallet_address)` requires the
wallet argument. It never selects the fee payer automatically. The projection
reports:

- every effective account index exactly matching the wallet;
- signer and fee-payer matches;
- summed raw lamport delta and fee-adjusted delta only when it is the payer;
- token-account deltas where pre or post metadata explicitly names the wallet
  as owner;
- involved mints; and
- coverage flags, including owner conflict or absence of explicit evidence.

No ATA/PDA ownership is derived. A missing owner remains unknown.

## Offline replay

`scripts/audit/replay_solana_transaction_v1.py` reads direct standard responses
or bounded capture files. It reports success/failure, accounts, loaded
addresses, outer/inner instruction counts, token delta/lifecycle distributions,
owner conflicts and optional explicit-wallet projections. It imports no HTTP or
database client and performs no network access.

The committed synthetic fixture covers a version-0 transaction, lookup-table
addresses, fee payer, parsed and partially decoded outer/inner instructions,
logs, raw token arithmetic, a persisting account, an appeared account and a
disappeared account. Tests mutate it for legacy messages, failures, missing and
contradictory owners, multiple accounts for one mint, malformed evidence and
other boundaries.

## Bounded public acquisition

`scripts/audit/acquire_solana_transaction_v1.py` is a separate optional tool.
It uses standard `getTransaction` with:

```json
{"encoding":"jsonParsed","maxSupportedTransactionVersion":0}
```

The read-only allowlist contains `getTransaction` and optional `getVersion`;
the current acquisition calls only `getTransaction`. One run accepts at most 16
signatures, deduplicates identical inputs, has bounded timeout/retries and a
16 MiB response cap, and never polls.

The endpoint comes from `SOLANA_RPC_URL`. When absent, an explicit research
default of `https://api.mainnet-beta.solana.com` is allowed. This public endpoint
requires no registration or API key, is rate limited, and is not a production
backend commitment.

Capture schema `solana-transaction-capture/v1` retains requested signatures,
the exact query configuration, standard responses, exact transport and
canonical response hashes, and a capture payload hash. It never serializes the
endpoint, API keys, authorization data, headers or provider error messages.
Outputs are restricted to ignored paths under `data/research/`.

## Real-data status

No standard Solana `getTransaction` response or real Solana transaction
signature exists in the current local research data or fixtures. Existing GMGN
fixtures are aggregate provider payloads and are deliberately ineligible for
this canonical layer. No live transaction was chosen from an unrelated third
party.

`REAL_SOLANA_SIGNATURE_REQUIRED = true` for live validation. The parser,
synthetic offline replay, acquisition boundary and tests are complete without
making external services mandatory.
