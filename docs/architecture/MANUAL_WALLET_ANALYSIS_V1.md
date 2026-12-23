# Manual Wallet Analysis V1

Manual Wallet Analysis V1 implements the manual research surface defined in
[`MASTER_ARCHITECTURE.md`](MASTER_ARCHITECTURE.md), section 47. It accepts a
canonical chain, wallet, optional UTC window, and explicit store paths. It is a
read-only composition over existing evidence; it is not another source of
truth.

```text
canonical trades + canonical transfers + live lineage evidence + fused prices
                              |
                              v
                  ManualWalletAnalysisV1
                              |
                    TEXT or deterministic JSON
```

The chain-agnostic core reuses Wallet Trade Sequence Intelligence, Wallet
Capital Flow Ledger, Wallet Trade Outcome Intelligence, Downstream Token Flow
Intelligence, and Live Downstream Lineage Watch. It imports no RPC or market
client and performs no network request. Solana and Robinhood/EVM evidence can
use the same analysis once their adapters have populated the canonical stores.

## Semantics

Capital flow is the exact signed flow demonstrated by canonical trades. It
reports inflow, outflow, and net by asset with raw integers and exact decimal
strings. It never infers a wallet balance.

Outcome sections are labelled `MARKET OUTCOME AFTER TRADE`. They retain the
existing no-lookahead rules and keep `PENDING` separate from `INSUFFICIENT`.
Close return, MFE, MAE, and threshold hits describe subsequent market prices;
they do not claim wallet PnL or an execution price.

Downstream facts remain distinct:

```text
DIRECT SELL != DOWNSTREAM TRANSFER != DOWNSTREAM SELL
```

Mixed or unknown inventory is preserved as `MIXED` or `UNKNOWN`. Ambiguous sell
attribution stays `AMBIGUOUS`; V1 never introduces FIFO or LIFO. Transfer graph
relationships are descriptive and never imply common ownership.

Behavioral fields contain observed repeat buys, token revisits, demonstrable
partial exits, elapsed time between canonical BUY/SELL evidence, canonical
capital-rotation sequences, and recurrent recipients. They do not infer intent.

V1 reports coverage only. It defines no confidence authority, quality score,
Smart Wallet score, rank, tier, recommendation, PnL, ownership, or predictive
label.

## CLI

```powershell
python -m m3m3.wallet_intelligence.manual_analysis_v1 `
  --chain solana:mainnet `
  --wallet FLp6zRgsuVK6MwhdPafFLpJEgAt87SzSe9Cpk2ifwaaa `
  --trade-db data/prospective_trades.sqlite3 `
  --transfer-db data/prospective_transfers.sqlite3 `
  --lineage-db data/prospective_lineages.sqlite3 `
  --shadow-db data/shadow.sqlite3 `
  --format text
```

`--start` is inclusive and `--end` is exclusive. Without them, all canonical
evidence available in the stores is considered. `--format json` emits the raw
contract with full addresses; text abbreviates long addresses. `--activity-db`
is optional and only adds an observation count when that store exists.

The three product surfaces remain separate:

1. Manual Token Analysis starts from a chain and token address.
2. Manual Wallet Analysis starts from a chain and wallet address.
3. Autonomous Radar discovers and monitors candidates continuously.

Manual Wallet Analysis does not execute, recommend, rank, train ML, invoke an
LLM, load private keys, or depend on a running campaign process.


## Optional AI explanation

Manual Wallet Analysis remains deterministic and read-only by default, but its structured output may be passed to the optional AI Explanation Layer defined in [AI_EXPLANATION_LAYER_V1.md](AI_EXPLANATION_LAYER_V1.md).

Conceptual flow:

~~~text
ManualWalletAnalysisV1
        │
        ▼
canonical structured facts
        │
        ▼
[ Explain with AI ]
        │
        ▼
AIExplanationReport
~~~

The AI layer may explain observable behavior, sample size, outcome coverage, downstream ambiguity, recurrent recipients, risk flags and other evidence in plain human language.

The AI explanation must never:

- replace canonical facts;
- convert missing data to zero;
- turn market outcome into wallet PnL;
- infer ownership from transfers;
- resolve ambiguous lineage attribution without evidence;
- invent intent or motivation;
- bypass Risk or Execution boundaries.

The deterministic Manual Wallet Analysis contract remains usable when AI is disabled or unavailable.
