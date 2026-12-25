<p align="center">
  <a href="README.md">English</a> · <a href="README.es.md">Español</a>
</p>

![M3M3 Trencher · AI for autonomous memecoin trading](docs/design/readme/trencher.svg)

<p align="center">
  <a href="START.md"><strong>Run the demo</strong></a> &nbsp; · &nbsp;
  <a href="https://github.com/m3m3cryptos/M3M3-TRENCHER/releases">Download the Android app</a> &nbsp; · &nbsp;
  <a href="docs/analysis/reports/README.md">Campaign reports</a> &nbsp; · &nbsp;
  <a href="docs/README.md">Documentation</a> &nbsp; · &nbsp;
  <a href="docs/VISION_AND_ROADMAP.md">Roadmap</a> &nbsp; · &nbsp;
  <a href="LICENSE">AGPL-3.0-only</a>
</p>

# M3M3 Trencher · Autonomous memecoin trading

We’re building an open-source system that can **discover new memecoins, decide when to buy or sell, and manage each position autonomously**. Our goal is to make a sustained net profit after all trading costs, within risk limits set in advance.

We’re starting with Solana. We want Trencher to follow thousands of candidates, filter out those that fail its checks and focus resources on positions that need attention. Sometimes the most valuable decision is to stay out.

> **Phase 1 of 6 · Shadow mode.** Today Trencher observes the market, records simulated decisions and checks what happened next. It never signs transactions or uses real funds. Profitability remains unproven.

## What we’re building toward

- **Net profitability.** Measure what would actually be left after closing a position, accounting for fees, slippage, price impact and failed execution costs.
- **Autonomy within limits.** Manage entries, exposure, position reductions and exits. If losses breach a limit or market conditions change, the system must reduce risk or stop.
- **AI that improves decisions.** Train models on data collected by Trencher and compare them with the current rules on tokens they have never seen. A model must improve results without bypassing risk controls.
- **Room to scale.** Keep data collection, signals, risk and execution separate so we can replace a provider, test a new model or increase capacity without rebuilding the system. We’ll choose technologies based on measured accuracy, latency, reliability and cost.

## How it works today

When a token appears, Trencher collects observations from providers and the blockchain. It records the source and when each observation became available. The engine combines the available signals and proposes a decision. An independent risk check can defer or block it.

Trencher records the decision and its reasoning in a ledger that supports offline replay. It then checks the token after **5, 10, 30 and 60 minutes**. That lets us study both the candidates it selected and the ones it passed over.

## Roadmap

| Phase | Goal | What we need to demonstrate |
| :--- | :--- | :--- |
| **01 · Current** | Observation and calibration | Reproduce decisions from evidence available at the time and complete verifiable runs of up to 30 days. |
| **02** | Validate the strategy | Beat three alternatives after costs across different markets — staying out, picking at random and following a simple rule. |
| **03** | Train AI models and agents | Outperform the current rules on unseen data. Risk controls remain in force if a model fails. |
| **04** | Simulate complete trades | Test entries, position management and exits against live prices, liquidity, latency and adverse execution conditions. Test the emergency stop. |
| **05** | Trade under supervision with minimal capital | With explicit approval, compare real fills with simulations and verify exposure and daily loss limits. |
| **06** | Reach full autonomy | Operate continuously, detect deteriorating performance and reduce exposure or stop. Risk limits stay in place. |

Each phase has exit criteria. If a strategy loses its advantage after costs, we revise or drop it. **No model can enable live trading on its own.**

[Full vision and roadmap](docs/VISION_AND_ROADMAP.md) · [Current status](docs/CURRENT_STATE.md)

## The Trencher lab

This is where we test strategies before granting them more autonomy. A simple question exposes a common flaw in backtests. **What did we actually know at 10:00?**

A liquidity update is stamped **09:59** but arrives at **10:03**. Using it to decide at **10:00** would give the strategy an advantage it could never have had in a live market. That’s why we track both event time and arrival time.

### A live observation run

In a 24-hour Solana campaign, we replayed every decision from stored evidence. A separate audit of discarded candidates ran out of time. That check was mandatory, so the overall verifier returned `ERROR`.

| Check · 14–15 Dec 2026 | Result |
| :--- | ---: |
| Solana decisions reproduced offline | **11,546 / 11,546** |
| Known outcomes among admitted tokens | 99.74–99.89% |
| Usable price coverage | 93.10–95.25% |

The ranges span 5, 10, 30 and 60 minutes. Only the 5-minute horizon met the 95% price coverage target. A missing exit price stays unknown. None of these percentages measures returns.

[**Read the full investigation →**](docs/analysis/reports/2026-12-15-close-24h-solana-220149.md) · [Current limits](docs/CURRENT_STATE.md)

## Explore the dashboard

Start with **FIX**, the synthetic candidate below. Market, liquidity and security data are available. Migration and lineage data are missing. Follow the lines into the center to see how **WATCH** and a risk **BLOCK** can coexist.

<p align="center">
  <a href="docs/design/readme/dashboard.webp"><img src="docs/design/readme/dashboard.webp" width="690" alt="Dashboard with synthetic FIX token, decision orbit, signals and event log"></a>
  <br><sub>Fixture data · Click to inspect the full dashboard</sub>
</p>

## Run it locally

Use 64-bit Python 3.12 and Git. The installer needs internet access to download packages. The demo runs on fixture data without a wallet, provider keys or a live campaign.

```sh
git clone https://github.com/m3m3cryptos/M3M3-TRENCHER.git
cd M3M3-TRENCHER
```

### Windows · PowerShell 7

```powershell
.\install.ps1
.\.venv\Scripts\Activate.ps1
```

### Linux · Bash

```bash
chmod +x install.sh
./install.sh
source .venv/bin/activate
```

### Both platforms · Same terminal

```sh
python scripts/check_install.py
python -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765
```

Look for two `PASS` lines from the check. Open [**http://127.0.0.1:8765/**](http://127.0.0.1:8765/) and keep this terminal open. The dashboard has no login. Keep it on loopback and stop it with `Ctrl+C`.

<details>
<summary><strong>Connect Android · Read-only API</strong></summary>

In a second terminal, return to the repository root and activate the same environment. Create the demo user once. Enter a unique password when prompted.

```sh
python -m m3m3.mobile_api.cli user add demo
python -m m3m3.mobile_api.cli serve --mode fixture --host 127.0.0.1 --port 8766
```

Check the [API capabilities](http://127.0.0.1:8766/api/v1/capabilities). Download the signed app from [Releases](https://github.com/m3m3cryptos/M3M3-TRENCHER/releases), either `m3m3-android-X.Y.Z.apk` for a phone or `m3m3-android-X.Y.Z-emulator.apk` for an emulator on a PC. The [setup guide](START.md#5-phone-or-emulator--terminal-c) shows how to check the file, install it and connect it to your PC.

</details>

## Where to dig next

- **Research** · [Campaign archive](docs/analysis/reports/README.md) · [Roadmap](docs/VISION_AND_ROADMAP.md)
- **Code** · [Python engine](src/m3m3/) · [Android](apps/mobile/) · [Tests](tests/)
- **Setup** · [Step by step](START.md) · [Technical reference](INSTALL.md) · [Security](SECURITY.md)
- **Follow** · [X @m3m3cryptos](https://x.com/m3m3cryptos)

---

Original software · [AGPL-3.0-only](LICENSE) · Third-party software and data retain their own terms.
