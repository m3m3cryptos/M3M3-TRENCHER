# Test fixtures

Small, deterministic inputs for the test suite. They are not provider dumps.

- `gmgn_v1_*`, `gecko_v1/`: sanitized samples whose names, addresses and amounts are placeholders. Field names follow the provider formats so the parsers can be tested.
- `solana_transaction_v1/`: synthetic version-0 transaction. See [Solana transaction evidence](../../docs/architecture/SOLANA_TRANSACTION_EVIDENCE_V1.md).
- `evm_*`: synthetic logs and blocks with repeated-digit hashes and addresses. See [EVM swap evidence](../../docs/architecture/EVM_SWAP_EVIDENCE_V1.md) and [EVM wallet events](../../docs/architecture/EVM_WALLET_EVENT_ADAPTER_V1.md).
- `cohort_a_*`, `solana_broad_*`: this project's own admission profiles.
- `test_tokens.txt`: public token addresses.

Do not add raw provider responses. Write a minimal example with invented values instead.
