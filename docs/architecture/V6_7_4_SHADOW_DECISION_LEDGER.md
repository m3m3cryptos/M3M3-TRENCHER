# V6.7.4 Shadow Decision Ledger

## Scope

The ledger records the offline, point-in-time chain

`materialization -> fusion -> analytical decision -> risk decision`

and has no execution surface. `shadow_only` is required to be `true`; the
pipeline rejects `execution_enabled=true`. Recording an entry does not request
a quote, reserve capital, create an order, sign or submit a transaction, mutate
a portfolio, or open a position.

## Contract and storage

`ShadowDecisionLedgerEntryV1` uses schema
`m3m3-shadow-decision-ledger-entry/v1`. It stores compact structured evidence:
stage digests, analytical/risk decisions, stable reason/reflex/risk codes,
missing components, policy versions, source versions, adapter versions, and
explicit causal parent entry IDs. Runtime payloads and large source blobs stay
in their canonical durable stores.

SQLite table `shadow_decision_ledger_v1` is immutable through `BEFORE UPDATE`
and `BEFORE DELETE` triggers. Its indexes cover logical ID, global sequence,
token plus evaluation time, evaluation ID, and both decision types. A separate
singleton head row represents the global chain head.

The chain scope is **global durable append order**. SQLite `BEGIN IMMEDIATE`
serializes writers. Entry insertion and head update commit in one transaction.
The store uses WAL, `synchronous=FULL`, and a busy timeout. Crash injection
tests cover interruption before insert, after insert/before head, and after
head/before commit; none exposes an intermediate state.

## Idempotency and contradictions

`ledger_entry_id` is SHA-256 over schema, evaluation ID, token identity,
analytical decision digest, and risk decision digest. Repeating the identical
semantic content returns the original entry without appending. Reusing that ID
with different stage digests or provenance raises the stable typed code
`LOGICAL_IDENTITY_PAYLOAD_MISMATCH`. Missing declared parent IDs raise
`CAUSAL_PARENT_MISSING`. There is no last-write-wins behavior.

Multiple point-in-time evaluations of the same token remain separate entries.
Callers may link them through `causal_parent_ids` only when that relationship is
already durable; the ledger never infers parents.

## Tamper evidence

Each entry hash covers:

- the complete semantic entry content;
- global sequence;
- the preceding entry hash; and
- the explicit chain-scope identifier.

The genesis previous hash is 64 zeroes. `created_at_utc`, runtime latencies,
PID, and host are deliberately excluded. The verifier checks schema, contiguous
sequence, row/payload consistency, previous hashes, canonical entry hashes,
duplicate IDs/hashes, and exact agreement with the durable head. This detects
semantic mutation, deletion, reordering, spurious tail insertion, and head
corruption. Creation-time metadata is nonsemantic and is not claimed to be
protected by the semantic hash.

## Point-in-time and replay

`evaluate_and_record_shadow_v1` invokes the existing read-only materializers,
source adapters, signal fusion, decision gate, and risk gate, then performs one
ledger append. The original evaluation timestamp is retained. Future source
inserts cannot change an existing logical entry; a later evaluation receives a
new identity.

`replay_shadow_decision_entry_v1` reads the durable repositories at the stored
time and recomputes all seven stage digests. Its typed result is `MATCH`,
`DIVERGED`, or `MISSING_INPUT`. Replay does not append unless a caller separately
requests a new evaluation, and does not use the Wallet RPC replay bundle V2.
Risk contexts and the exact policies are explicit replay inputs because they
are not source blobs in the compact ledger row.

## Queries and observability

Read-only APIs provide lookup by entry ID, token, evaluation ID, analytical
decision, and risk decision, plus `latest_for_token_at_or_before(T)` with an
explicit `evaluated_at_utc <= T` predicate. A URI read-only reader is available
for inspection and verification.

Metrics expose decision counts, process-local contradiction/replay counters,
average append latency, and full-chain verification latency. Latencies and
process-local counters never enter logical IDs or hashes.

## Known limitations

- The global chain intentionally serializes writes; it favors an unambiguous
  audit order over maximum write throughput.
- Replay requires the original durable source stores, risk contexts, token
  symbol, and policies. Missing inputs are reported rather than reconstructed.
- `created_at_utc` is operational metadata outside the semantic tamper hash.
- Outcomes, profit/loss labels, calibration, threshold tuning, ML/LLM output,
  routing, quotes, and execution artifacts are outside V6.7.4.
