# Security

## Report a vulnerability

Report it privately. In this repository open **Security → Report a vulnerability** ([direct link](https://github.com/m3m3cryptos/M3M3-TRENCHER/security/advisories/new)). Do not open a public issue or pull request with the details.

Include the affected version or commit, the steps to reproduce it and the impact you expect. Remove your own keys, addresses and paths from logs before attaching them. Fixes go to the latest version of `main`.

## Scope

The project runs in shadow mode. It does not sign transactions, hold wallet keys or place orders. Anything that could change that is a serious vulnerability.

The dashboard has no authentication and must stay on 127.0.0.1. The Android API has its own login. See its [security notes](docs/architecture/MOBILE_API_V1.md#security-notes) before exposing it to a network.

## Secrets

Do not commit API keys, private keys, wallet seed phrases, passwords, access tokens, or production credentials.

Keep signing keystores outside the checkout.

If a secret is accidentally committed, rotate or revoke it immediately. Removing it from the history does not make it safe again.

For local development, copy `.env.example` to `.env` and keep `.env` untracked.
