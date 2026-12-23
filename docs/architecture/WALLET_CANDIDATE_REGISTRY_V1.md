# Wallet Candidate Registry V1

Wallet Candidate Registry V1 is the durable intake boundary for wallets that are
worth observing prospectively. A registry entry means only **candidate for
observation**. It does not mean smart money, profitable, whale, insider, KOL, or
trusted.

The registry is chain-agnostic and contains no scoring logic.

## Contract

Each source observation records:

- `chain`
- `wallet_address`
- `source_type`
- `source_id`
- `discovered_at_utc`
- `observation_reason`

The candidate aggregate records:

- first and last seen timestamps;
- enabled/disabled observation state;
- count of persisted source observations;
- the latest source metadata for operator visibility.

Multiple independent observations for the same wallet are preserved in
`wallet_candidate_source`. They are not collapsed into an inferred reputation
or ownership relationship. Re-registering the exact same source observation is
idempotent.

Disabling a candidate is an operator action. Later rediscovery does not
automatically re-enable it.

## Storage

The registry uses a dedicated SQLite database, normally:

`data/prospective/wallet_candidates.sqlite3`

It must not share a database file with canonical trades, transfers, activity,
lineages, or market watches.

## CLI

Register a candidate:

```powershell
python -m m3m3.wallet_intelligence.candidate_registry_v1 add `
  --db data\prospective\wallet_candidates.sqlite3 `
  --chain solana:mainnet `
  --wallet <FULL_WALLET_ADDRESS> `
  --source-type MANUAL `
  --source-id manual:initial-research `
  --reason "candidate selected for prospective observation"
```

List enabled candidates:

```powershell
python -m m3m3.wallet_intelligence.candidate_registry_v1 list `
  --db data\prospective\wallet_candidates.sqlite3 `
  --chain solana:mainnet
```

Use `--all` to include disabled candidates. Source history can be inspected with
the `sources` subcommand. Candidates can be changed with `enable` and
`disable`.

## Campaign integration

The prospective wallet campaign can load enabled candidates at startup:

```powershell
python -m m3m3.campaign.wallet_intelligence_v1 run `
  --wallet-registry data\prospective\wallet_candidates.sqlite3 `
  --wallet-registry-chain solana:mainnet `
  ...
```

Explicit `--wallet`, `--wallet-file`, and registry wallets are merged and
deduplicated.

V1 takes a snapshot of enabled registry wallets when the campaign process
starts. Enable/disable changes made while a campaign is already running take
effect after a controlled restart. This keeps polling membership deterministic
within one runtime.

## Deliberate exclusions

V1 does not calculate PnL, win rate, MFE/MAE, quality, confidence, coverage,
wallet similarity, common ownership, copy-trading decisions, Smart Money
classification, or CME migration scores.

Those belong downstream after enough prospective evidence exists.
