"""Strict offline parser for standard Solana JSON-RPC getTransaction results."""
from datetime import datetime, timezone

from m3m3.events.solana_transaction_v1 import (
    CHAIN, SolanaAccountKeyV1, SolanaInstructionV1, SolanaLamportDeltaV1,
    SolanaLogMessageV1, SolanaTokenBalanceV1, SolanaTokenDeltaV1,
    SolanaTransactionEvidenceV1, SolanaWalletDeltaProjectionV1,
    solana_address, solana_signature,
)
from m3m3.events.wallet_v1 import evidence_hash
from m3m3.ingestion.evm.wallet_v1 import decode_json


def _uint(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be an exact nonnegative integer")
    return value


def _json_value(value, name):
    if isinstance(value, float):
        raise ValueError(f"{name} cannot contain floats")
    if isinstance(value, dict):
        if any(not isinstance(key, str) for key in value):
            raise ValueError(f"{name} object keys must be strings")
        for item in value.values():
            _json_value(item, name)
    elif isinstance(value, list):
        for item in value:
            _json_value(item, name)
    elif value is not None and type(value) not in {str, int, bool}:
        raise ValueError(f"{name} contains unsupported JSON value")
    return value


def _exact_parsed_value(value, name):
    if isinstance(value, dict):
        if any(not isinstance(key, str) for key in value):
            raise ValueError(f"{name} object keys must be strings")
        exact_token_amount = (
            isinstance(value.get("amount"), str)
            and type(value.get("decimals")) is int
            and isinstance(value.get("uiAmountString"), str)
        )
        return {
            key: _exact_parsed_value(item, name)
            for key, item in value.items()
            if not (key == "uiAmount" and isinstance(item, float) and exact_token_amount)
        }
    if isinstance(value, list):
        return [_exact_parsed_value(item, name) for item in value]
    if isinstance(value, float):
        raise ValueError(f"{name} cannot contain floats")
    if value is not None and type(value) not in {str, int, bool}:
        raise ValueError(f"{name} contains unsupported JSON value")
    return value


def _account_keys(message, meta):
    raw = message.get("accountKeys")
    if not isinstance(raw, list) or not raw:
        raise ValueError("transaction message requires account keys")
    keys = []
    if all(isinstance(item, dict) for item in raw):
        for index, item in enumerate(raw):
            if set(item) - {"pubkey", "signer", "writable", "source"}:
                raise ValueError("parsed account key contains unsupported fields")
            keys.append(SolanaAccountKeyV1(
                index, solana_address(item.get("pubkey")), item.get("signer"),
                item.get("writable"), item.get("source")))
    elif all(isinstance(item, str) for item in raw):
        header = message.get("header")
        if not isinstance(header, dict) or set(header) != {
                "numRequiredSignatures", "numReadonlySignedAccounts", "numReadonlyUnsignedAccounts"}:
            raise ValueError("raw account keys require the standard message header")
        required = _uint(header["numRequiredSignatures"], "required signatures")
        readonly_signed = _uint(header["numReadonlySignedAccounts"], "readonly signed")
        readonly_unsigned = _uint(header["numReadonlyUnsignedAccounts"], "readonly unsigned")
        if required > len(raw) or readonly_signed > required or readonly_unsigned > len(raw) - required:
            raise ValueError("message header contradicts account keys")
        for index, address in enumerate(raw):
            signer = index < required
            writable = (index < required - readonly_signed if signer
                        else index < len(raw) - readonly_unsigned)
            keys.append(SolanaAccountKeyV1(
                index, solana_address(address), signer, writable, "transaction"))
    else:
        raise ValueError("account keys must use one standard representation")
    loaded = meta.get("loadedAddresses")
    if loaded is not None:
        if (not isinstance(loaded, dict) or set(loaded) != {"writable", "readonly"}
                or not all(isinstance(rows, list) for rows in loaded.values())):
            raise ValueError("loadedAddresses must contain writable and readonly lists")
        already_loaded = any(item.source == "lookupTable" for item in keys)
        if not already_loaded:
            for writable, address in (
                    [(True, item) for item in loaded["writable"]]
                    + [(False, item) for item in loaded["readonly"]]):
                keys.append(SolanaAccountKeyV1(
                    len(keys), solana_address(address), False, writable, "lookupTable"))
    return tuple(keys)


def _instruction(value, *, outer_index, inner_parent=None, inner_order=None):
    if not isinstance(value, dict):
        raise ValueError("instruction must be an object")
    allowed = {"program", "programId", "parsed", "accounts", "data", "stackHeight"}
    if set(value) - allowed or "programId" not in value:
        raise ValueError("instruction fields do not match supported standard JSON")
    accounts = value.get("accounts", [])
    if not isinstance(accounts, list):
        raise ValueError("instruction accounts must be a list")
    parsed = value.get("parsed")
    if parsed is not None:
        parsed = _exact_parsed_value(parsed, "parsed instruction")
    data = value.get("data")
    return SolanaInstructionV1(
        outer_instruction_index=outer_index, inner_parent_index=inner_parent,
        inner_order=inner_order, program=value.get("program"),
        program_id=solana_address(value["programId"], "program ID"),
        parsed_data=parsed, accounts=tuple(accounts), data=data)


def _instructions(message, meta):
    outer_raw = message.get("instructions")
    if not isinstance(outer_raw, list):
        raise ValueError("outer instructions must be a list")
    outer = tuple(_instruction(item, outer_index=index)
                  for index, item in enumerate(outer_raw))
    inner_raw = meta.get("innerInstructions")
    if inner_raw is None:
        inner_raw = []
    if not isinstance(inner_raw, list):
        raise ValueError("innerInstructions must be a list or null")
    inner, seen_parents = [], set()
    for group in inner_raw:
        if not isinstance(group, dict) or set(group) != {"index", "instructions"}:
            raise ValueError("inner instruction group is malformed")
        parent = _uint(group["index"], "inner parent index")
        if parent >= len(outer) or parent in seen_parents or not isinstance(group["instructions"], list):
            raise ValueError("inner instruction parent is invalid or duplicated")
        seen_parents.add(parent)
        for order, item in enumerate(group["instructions"]):
            inner.append(_instruction(
                item, outer_index=parent, inner_parent=parent, inner_order=order))
    return outer, tuple(inner)


def _token_balances(rows, accounts, name):
    if rows is None:
        rows = []
    if not isinstance(rows, list):
        raise ValueError(f"{name} must be a list or null")
    result, identities = [], set()
    for row in rows:
        if not isinstance(row, dict) or set(row) - {
                "accountIndex", "mint", "owner", "programId", "uiTokenAmount"}:
            raise ValueError(f"malformed {name} entry")
        index = _uint(row.get("accountIndex"), "token account index")
        if index >= len(accounts):
            raise ValueError("token account index outside effective account keys")
        amount = row.get("uiTokenAmount")
        if not isinstance(amount, dict) or not isinstance(amount.get("amount"), str):
            raise ValueError("uiTokenAmount requires exact raw amount string")
        raw = amount["amount"]
        if not raw.isdigit() or (len(raw) > 1 and raw.startswith("0")):
            raise ValueError("raw token amount must be canonical decimal uint")
        decimals = _uint(amount.get("decimals"), "token decimals")
        balance = SolanaTokenBalanceV1(
            account_index=index, account_address=accounts[index].address,
            mint=solana_address(row.get("mint"), "mint"),
            owner=None if row.get("owner") is None else solana_address(row["owner"], "owner"),
            program_id=(None if row.get("programId") is None
                        else solana_address(row["programId"], "token program")),
            raw_amount=int(raw), decimals=decimals)
        identity = (index, balance.mint)
        if identity in identities:
            raise ValueError("duplicate token balance identity")
        identities.add(identity)
        result.append(balance)
    return tuple(sorted(result, key=lambda item: (item.account_index, item.mint)))


def _token_deltas(pre, post):
    before = {(item.account_index, item.mint): item for item in pre}
    after = {(item.account_index, item.mint): item for item in post}
    result = []
    for identity in sorted(set(before) | set(after)):
        first, second = before.get(identity), after.get(identity)
        if first is not None and second is not None and first.decimals != second.decimals:
            raise ValueError("token decimals conflict across pre/post evidence")
        reference = first or second
        pre_amount = 0 if first is None else first.raw_amount
        post_amount = 0 if second is None else second.raw_amount
        owner_pre = None if first is None else first.owner
        owner_post = None if second is None else second.owner
        owner_status = ("OWNER_CONFLICT" if owner_pre is not None and owner_post is not None
                        and owner_pre != owner_post else
                        "CONSISTENT" if owner_pre is not None and owner_pre == owner_post else "UNKNOWN")
        lifecycle = ("ACCOUNT_APPEARED" if first is None else
                     "ACCOUNT_DISAPPEARED" if second is None else "PERSISTING")
        delta = post_amount - pre_amount
        result.append(SolanaTokenDeltaV1(
            account_index=reference.account_index, account_address=reference.account_address,
            mint=reference.mint, owner_pre=owner_pre, owner_post=owner_post,
            raw_pre_amount=pre_amount, raw_post_amount=post_amount, raw_delta=delta,
            decimals=reference.decimals,
            delta_status="INCREASE" if delta > 0 else "DECREASE" if delta < 0 else "ZERO",
            lifecycle_status=lifecycle, owner_status=owner_status))
    return tuple(result)


def parse_get_transaction_response(raw, *, source_identifier, expected_signature=None):
    value = decode_json(raw)
    if (not isinstance(value, dict) or value.get("jsonrpc") != "2.0"
            or "error" in value or not isinstance(value.get("result"), dict)):
        raise ValueError("successful standard getTransaction response required")
    result = value["result"]
    if set(result) - {
            "slot", "blockTime", "meta", "transaction", "transactionIndex", "version"}:
        raise ValueError("getTransaction result contains unsupported top-level fields")
    if "transactionIndex" in result:
        _uint(result["transactionIndex"], "transaction index")
    transaction, meta = result.get("transaction"), result.get("meta")
    if not isinstance(transaction, dict) or not isinstance(meta, dict):
        raise ValueError("transaction and metadata objects required")
    if set(transaction) != {"signatures", "message"}:
        raise ValueError("transaction object fields do not match standard JSON")
    signatures = transaction["signatures"]
    if not isinstance(signatures, list) or not signatures:
        raise ValueError("at least one transaction signature required")
    signature = solana_signature(signatures[0])
    if expected_signature is not None and signature != solana_signature(expected_signature):
        raise ValueError("response signature does not match requested signature")
    message = transaction["message"]
    if not isinstance(message, dict):
        raise ValueError("transaction message object required")
    accounts = _account_keys(message, meta)
    outer, inner = _instructions(message, meta)
    fee = _uint(meta.get("fee"), "transaction fee")
    pre_balances, post_balances = meta.get("preBalances"), meta.get("postBalances")
    if (not isinstance(pre_balances, list) or not isinstance(post_balances, list)
            or len(pre_balances) != len(accounts) or len(post_balances) != len(accounts)):
        raise ValueError("pre/post SOL balances must align with effective accounts")
    pre_balances = tuple(_uint(item, "pre balance") for item in pre_balances)
    post_balances = tuple(_uint(item, "post balance") for item in post_balances)
    lamport_deltas = tuple(SolanaLamportDeltaV1(
        account_index=index, address=account.address, pre_lamports=pre_balances[index],
        post_lamports=post_balances[index],
        delta_lamports=post_balances[index] - pre_balances[index],
        fee_adjusted_lamport_delta=(
            post_balances[index] - pre_balances[index] + fee if index == 0 else None),
    ) for index, account in enumerate(accounts))
    pre_tokens = _token_balances(meta.get("preTokenBalances"), accounts, "preTokenBalances")
    post_tokens = _token_balances(meta.get("postTokenBalances"), accounts, "postTokenBalances")
    logs = meta.get("logMessages")
    if logs is None:
        logs = []
    if not isinstance(logs, list) or any(not isinstance(item, str) for item in logs):
        raise ValueError("logMessages must be a string list or null")
    error = meta.get("err")
    _json_value(error, "transaction error")
    block_time = result.get("blockTime")
    if block_time is not None:
        _uint(block_time, "block time")
        block_time = datetime.fromtimestamp(block_time, timezone.utc).isoformat(
            timespec="microseconds").replace("+00:00", "Z")
    raw_hash = evidence_hash(raw)
    return SolanaTransactionEvidenceV1(
        signature=signature, slot=_uint(result.get("slot"), "slot"),
        block_time_utc=block_time, success=error is None, error=error,
        fee_lamports=fee, ordered_account_keys=accounts,
        signer_addresses=tuple(item.address for item in accounts if item.signer),
        writable_addresses=tuple(item.address for item in accounts if item.writable),
        fee_payer=accounts[0].address, outer_instructions=outer, inner_instructions=inner,
        pre_balances_lamports=pre_balances, post_balances_lamports=post_balances,
        lamport_deltas=lamport_deltas, pre_token_balances=pre_tokens,
        post_token_balances=post_tokens, token_deltas=_token_deltas(pre_tokens, post_tokens),
        log_messages=tuple(SolanaLogMessageV1(index, text) for index, text in enumerate(logs)),
        raw_evidence_hash=raw_hash, source_identifier=source_identifier,
        transaction_version=result.get("version", "legacy"),
    )


def project_solana_wallet_deltas(evidence, explicit_wallet_address):
    if not isinstance(evidence, SolanaTransactionEvidenceV1):
        raise ValueError("validated Solana transaction evidence required")
    wallet = solana_address(explicit_wallet_address, "explicit wallet address")
    indexes = tuple(item.account_index for item in evidence.ordered_account_keys
                    if item.address == wallet)
    raw_delta = sum(evidence.lamport_deltas[index].delta_lamports for index in indexes)
    is_fee_payer = wallet == evidence.fee_payer
    adjusted = raw_delta + evidence.fee_lamports if is_fee_payer else None
    token_deltas = tuple(item for item in evidence.token_deltas
                         if item.owner_pre == wallet or item.owner_post == wallet)
    flags = set()
    if indexes:
        flags.add("ACCOUNT_KEY_EVIDENCE")
    if token_deltas:
        flags.add("EXPLICIT_TOKEN_OWNER_EVIDENCE")
    if any(item.owner_status == "OWNER_CONFLICT" for item in token_deltas):
        flags.add("TOKEN_OWNER_CONFLICT")
    if not indexes and not token_deltas:
        flags.add("NO_EXPLICIT_WALLET_EVIDENCE")
    return SolanaWalletDeltaProjectionV1(
        evidence_id=evidence.evidence_id, signature=evidence.signature,
        wallet_address=wallet, wallet_account_indexes=indexes,
        wallet_is_signer=wallet in evidence.signer_addresses,
        wallet_is_fee_payer=is_fee_payer, raw_lamport_delta=raw_delta,
        fee_adjusted_lamport_delta=adjusted, token_deltas=token_deltas,
        mints=tuple(sorted({item.mint for item in token_deltas})),
        coverage_flags=tuple(sorted(flags)))
