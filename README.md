<p align="center">
  <a href="README.md">English</a> · <a href="README.es.md">Español</a>
</p>

![M3M3 TRENCHER — Solana shadow mode. An event at 09:59 reaches the system at 10:03, after the 10:00 decision.](docs/design/readme/trencher.svg)

<p align="center">
  <a href="START.md"><strong>Run the demo</strong></a> &nbsp; · &nbsp;
  <a href="docs/analysis/reports/README.md">Campaign reports</a> &nbsp; · &nbsp;
  <a href="docs/README.md">Documentation</a> &nbsp; · &nbsp;
  <a href="CONTRIBUTING.md">Contribute</a> &nbsp; · &nbsp;
  <a href="LICENSE">AGPL-3.0-only</a>
</p>

# What did we actually know at 10:00?

A liquidity update is stamped **09:59**. It reaches us at **10:03**. A backtest sorted by event time could use it to make a decision at **10:00**. A live observer had to decide without it.

**M3M3 Trencher** is an open-source lab for studying Solana memecoins. It records the evidence available at each decision, tracks what happens next and lets you replay the decision offline.

> **Shadow mode only.** All decisions are simulated. Trencher never signs transactions or places orders. Profitability remains unproven.

## 11,546 decisions matched. Why did the run fail certification?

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

Check the [API capabilities](http://127.0.0.1:8766/api/v1/capabilities). The Android client is built separately. Follow the [USB and TLS guide](START.md) to connect your phone.

</details>

## Where to dig next

- **Research** · [Campaign archive](docs/analysis/reports/README.md) · [Roadmap](docs/VISION_AND_ROADMAP.md)
- **Code** · [Python engine](src/m3m3/) · [Android](apps/mobile/) · [Tests](tests/)
- **Setup** · [Step by step](START.md) · [Technical reference](INSTALL.md) · [Security](SECURITY.md)
- **Follow** · [X @m3m3cryptos](https://x.com/m3m3cryptos)

**Want to contribute?** A useful first test is a late liquidity update. Can you show that moving its arrival past the decision cutoff keeps it out of the replay? Include a minimal fixture and the expected decision in your [pull request](CONTRIBUTING.md).

---

Original software · [AGPL-3.0-only](LICENSE) · Third-party software and data retain their own terms.
