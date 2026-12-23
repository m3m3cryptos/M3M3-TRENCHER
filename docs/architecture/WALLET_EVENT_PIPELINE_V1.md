# Wallet Event Pipeline V1

## Scope and repository autopsy

Baseline: `83bee9291ac2d66287f59e84e8343f5b5e7cfc69`, branch
`experiment/data-repository-prep`. This is an offline foundation. Nothing
starts, stops or wires into the running Shadow V1 campaign. No RPC source,
training, trading, smart-money score or wallet quality classification is added.

Inspection before implementation found:

| Area | Actual implementation and dependency | Gap / reusable boundary |
| --- | --- | --- |
| `wallet_intelligence/holders.py` | Pure Top-100 snapshot analytics, called through the manual analyzer; concentration, provider tags and dev activity aggregates | Not an individual wallet-event collector. Reuse its package, never turn holder aggregates into transactions. |
| `events/models.py` | Frozen unversioned `WalletEvent`; optional transaction, float amounts, free-form timestamp and evidence | Lacks event index, decimals, observed time and evidence hash. `scanner/wallet_events.py` is a compatibility facade, not another implementation. |
| `storage/repositories.py`, `schema.py` | `wallet_events`, relations, migrations and snapshot evidence in the existing application DB | Event uniqueness `(chain, tx_hash, wallet, token, event_type)` collapses multiple same-type legs, while NULL transaction hashes bypass uniqueness. Event vocabulary/validation is repeated in model and repository. Do not migrate these tables during a live campaign. |
| `capital_migration/engine.py` | Deterministic same-chain, same-wallet SELL(A) -> BUY(B), indexed by time; episode aggregation and confidence; used by offline `scripts/analysis/run_cme.py` | Consumes legacy dictionaries; missing USD becomes zero. Reuse algorithm behind a strict canonical adapter. No independent herd-velocity implementation was found in this module. |
| `wallet_graph/contracts.py` | `WalletRelation` and vocabulary only | No graph traversal, clustering or relationship inference engine. Existing persistence is mutable and belongs to the legacy DB. |
| `dev_reputation/` | Explicit outcome contracts, history queries, creator/holder snapshot capture; writes dev and graph tables via storage | Real persistence exists, but input is creator/holder payloads, not a canonical event stream. Existing provider-tag relations are observations, not new event-derived graph logic. |
| Shadow/fused storage | Dedicated observation/feature/evidence and fused-snapshot schemas used by the campaign | Separate semantic domain. No changes to their code, Feature Contract V1, schema or live DB. |

Existing tests cover legacy event validation, CME pairing/episodes, holder
parity, graph/outcome validation, dev persistence and storage migrations.
The scanner wrappers preserve earlier imports. The new version coexists with
these compatibility paths; it does not manufacture missing legacy identity.
ML legacy and trading remain outside this work.

## Architecture

```text
RAW chain/provider bytes
    -> provider adapter (WalletEventAdapterV1)
    -> CanonicalWalletEventV1
    -> WalletEventStoreV1 (separate explicit SQLite path)
    -> Holder Intelligence: wallet_activity / activity_timeline
    -> Wallet Graph: graph_activity / future relationship vocabulary
    -> CME: detect_canonical_migrations -> existing detect_migrations
    -> Dev Reputation: developer_activity (explicit developer address)
    -> future Decision Engine / Swarm / Smart Money (not implemented)
```

These are parallel consumers, not a sequence of scores. The core imports no
provider SDK. `WalletEventAdapterV1.normalize(raw, observed_at_utc=...)` is the
structural adapter interface; a payload can yield multiple legs.
`WalletEventConsumerV1.consume(events)` defines a future consumer interface.
No concrete network adapter or live ingestion dispatcher is installed.

An adapter must resolve chain namespace and address/hash normalization using
chain rules, produce stable transaction-local indexes, assign transaction
event time, convert atomic units, and hash the exact raw bytes. It must reject
missing identity/time rather than substitute observation time. Source event
IDs can be deterministically constructed by the adapter when the provider
does not expose one; they must be reproducible from evidence. Adapters must
agree on logical leg indexing before cross-provider deduplication is safe.
Chain aliases (e.g. `sol` vs `solana`) are not automatically equated by core.

## CanonicalWalletEventV1

Implementation: `src/m3m3/events/wallet_v1.py`. Frozen dataclass, validated on
construction; schema version is exactly `canonical-wallet-event/v1`.

| Group | Fields / semantics |
| --- | --- |
| Identity | `chain`, `tx_hash`, nonnegative `event_index`, `wallet_address`, `token_address` |
| Time | optional nonnegative `block_number`, required `block_timestamp_utc`, `observed_at_utc`; aware ISO timestamps normalized to UTC with six fractional digits |
| Event | exactly `BUY`, `SELL`, `TRANSFER_IN`, `TRANSFER_OUT` from the wallet's perspective |
| Amounts | `token_amount`, `token_decimals`, optional `native_amount`, `usd_value`; unknown is `None`, explicit zero is retained |
| Counterparty | optional `counterparty_address`; absence is unknown, not a guessed pool/wallet |
| Context | optional `token_price_usd`, `liquidity_usd` |
| Provenance | required `source_identifier`, `source_event_id`, lowercase SHA-256 `raw_evidence_hash`, `schema_version` |

All amounts are finite nonnegative `Decimal` values in whole asset units,
never binary floats or signed direction indicators. Decimal strings in JSON
preserve precision. `token_decimals` records the atomic scale when known;
unknown scale is allowed with an explicitly normalized amount, or both can
be unknown. Native amounts are whole units of the chain's native asset.
USD values are observed trade/transfer values, never filled by multiplying a
later price. Direction is represented exclusively by event type.

`event_id` is SHA-256 of compact UTF-8 JSON containing, in order:
`[schema_version, chain, tx_hash, event_index, wallet_address, token_address,
event_type]`. Provider, ingestion time and enrichment do not change identity.
Addresses retain case; chain namespaces must be lowercase. A transfer's two
wallet perspectives have distinct IDs. Multiple same-transaction legs must
have distinct indexes for otherwise identical identities.

## Storage and provenance

`WalletEventStoreV1(path)` requires an explicit dedicated SQLite file (or
`:memory:`). It does not use `DB_PATH` or application schema initialization.
It refuses a database containing any tables outside its two owned tables,
before schema writes. Never point it at the campaign database.

* `wallet_event_v1_events`: immutable canonical JSON, event ID, chain,
  transaction, wallet, token, normalized event timestamp and evidence FK.
* `wallet_event_v1_evidence`: exact RAW bytes keyed by SHA-256, verified before
  every append. Full source identifiers and observed time live in event JSON.

Each append commits event and evidence atomically. Duplicate event IDs raise
`sqlite3.IntegrityError`, including conflicting observations/enrichments;
there is no silent overwrite or automatic provider preference. Failed inserts
roll back newly inserted evidence. Multiple events can share RAW bytes.
UPDATE/DELETE triggers enforce append-only use; replacement inserts cannot
overwrite an event or change evidence. These are application integrity
guards, not protection against an administrator dropping triggers/tables.

Indexes support wallet/time, token/time, wallet+token/time, transaction,
chain/time and global time. `query` combines these filters and returns typed
events ordered by event timestamp then event ID. Time ranges use inclusive
start and exclusive end. `raw_evidence(hash)` recovers bytes for audit/replay.
V1 returns query results as a list; streaming/pagination and provider
reconciliation/reorg policy are future work. No claim of chain finality is
made. No new tables are added to the existing application database.

## Deterministic projections and integration

`wallet_intelligence.activity.wallet_activity` requires a chain and wallet,
optionally a token. It returns USD buy volume, sell volume and net flow
(`BUY - SELL`, positive means investment into tokens), first/last event time,
activity count, unique tokens and stable timeline. Transfers do not enter
trade volume. Token net flow is `BUY + TRANSFER_IN - SELL - TRANSFER_OUT`,
only computed when one token is requested. It is observed change, not a
position balance: opening holdings and historical coverage are unknown.

An unknown contributing amount makes its aggregate unknown. The empty sum
is zero for the supplied event set, not proof of no unobserved activity.
Summation uses sufficient local Decimal precision independent of caller
precision. Exact replays are deduplicated; conflicting same-ID observations
raise, requiring upstream resolution. First/last seen mean event time,
whereas `observed_at_utc` remains available on every timeline event.

`capital_migration.detect_canonical_migrations` translates canonical trades
to the existing CME and preserves its window, thresholds, pair aggregation,
capital formula and confidence. Transfers are ignored. Unpriced BUY/SELL
events raise a descriptive error; they cannot enter the legacy zero fallback.
Known amounts must fit its float range. Float rounding and its existing
zero-capital formula remain compatibility limitations, not new canonical
flow semantics. Result transition evidence contains original tx hashes,
canonical event IDs and RAW hashes, even for multiple events in one tx.
The old `detect_migrations` and offline CLI remain unchanged.

`wallet_graph.activity.graph_activity` exposes canonical evidence without
creating edges. Its separate V1 future vocabulary reserves transfer between
wallets, same-source funding, synchronized activity, dev/team, bundler and
repeated co-movement relations. A counterparty alone is not proof of a wallet
role or a cluster. The existing relation vocabulary/persistence is unchanged.

`dev_reputation.activity.developer_activity` requires an explicitly supplied
developer address and reuses the activity projection. It does not discover
developers, assign outcomes, change reputation or write historical tables.
Holder snapshots continue through their existing entrypoint; event activity
is a separate explicit API and does not imply holder concentration.

## Validation

`tests/unit/test_canonical_wallet_v1.py` uses synthetic bytes and temporary
databases only. Coverage includes deterministic identity, two chains,
multi-event txs, all four directions, unknown/zero, precision, UTC validation,
storage/reload/provenance, filtered time queries, duplicates/rollback,
append-only SQL, application-DB refusal without byte changes, deterministic
flows, consumer boundaries, CME parity/isolation and forbidden imports.

Required repository checks:

```text
python -m compileall src scanner scripts tests
python -m pytest -q
```

No campaign command, real RPC, training or trading is needed for validation.

## Offline EVM source

The first concrete adapter is documented in
[Generic EVM / Robinhood Wallet Event Adapter V1](EVM_WALLET_EVENT_ADAPTER_V1.md).
It replays local JSON-RPC receipt/block fixtures into watched-wallet
TRANSFER_IN/OUT perspectives. It adds no live collector or trade classifier
and uses the unchanged canonical event/storage contracts above.
