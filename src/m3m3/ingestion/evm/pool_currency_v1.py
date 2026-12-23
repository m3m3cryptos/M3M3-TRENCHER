"""Offline explicit currency observations and deterministic in-memory joins."""
from dataclasses import dataclass

from m3m3.core.identity import canonical_chain
from m3m3.events.evm_pool_currency_v1 import (
    CurrencyV1, EvmPoolCurrencyEvidenceV1, ResolvedSwapCurrenciesV1, ZERO_ADDRESS,
)
from m3m3.events.evm_swap_v1 import _integer
from m3m3.events.wallet_v1 import evidence_hash
from . import abi
from .swap_v1 import SwapReplayV1, parse_swap_capture
from .wallet_v1 import _hex_data, _quantity, canonical_json, decode_json

V3_METADATA_SCHEMA = "evm-v3-pool-metadata-observation/v1"
FACTORY_CAPTURE_SCHEMA = "evm-v3-factory-pool-event-capture/v1"
FACTORY_POOL_TOPIC = "0x91ccaa7a278130b65168c3a0c8d3bcae84cf5e43704342bd3ec0b59e59c036db"
V4_INITIALIZE_CAPTURE_SCHEMA = "evm-v4-initialize-event-capture/v1"
MAX_V4_POOL_IDS = 32
MAX_V4_INITIALIZE_LOGS_PER_QUERY = 100
INITIALIZE_SIGNATURE = "Initialize(bytes32,address,address,uint24,int24,address,uint160,int24)"
# Ethereum Keccak-256 of INITIALIZE_SIGNATURE, not standardized SHA3-256.
INITIALIZE_TOPIC = "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438"
CALL_SELECTORS = {"token0": "0x0dfe1681", "token1": "0xd21220a7", "factory": "0xc45a0155"}


def _currency(address, *, native_allowed):
    if address == ZERO_ADDRESS and native_allowed:
        return CurrencyV1("NATIVE", None)
    return CurrencyV1("ERC20", address)


def parse_v3_metadata(raw: bytes):
    """Validate archived eth_call request/response pairs; never execute calls."""
    value = decode_json(raw)
    if not isinstance(value, dict) or value.get("schema_version") != V3_METADATA_SCHEMA:
        raise ValueError("unsupported V3 metadata observation")
    if not isinstance(value.get("chain"), str):
        raise ValueError("explicit chain namespace required")
    chain = canonical_chain(value.get("chain"))
    pool = _hex_data(value.get("pool_address"), 20, "pool address")
    block = value.get("block_number")
    _integer(block, 256)
    calls = value.get("calls")
    if not isinstance(calls, dict) or not {"token0", "token1"} <= calls.keys() or calls.keys() - CALL_SELECTORS.keys():
        raise ValueError("token0/token1 calls required; only optional factory allowed")
    addresses = {}
    for name, call in calls.items():
        if not isinstance(call, dict):
            raise ValueError("call must contain request/response")
        request, response = call.get("request"), call.get("response")
        if not isinstance(request, dict) or request.get("jsonrpc") != "2.0" or request.get("method") != "eth_call":
            raise ValueError("archived eth_call request required")
        if type(request.get("id")) not in (str, int):
            raise ValueError("explicit request id required")
        params = request.get("params")
        if not isinstance(params, list) or len(params) != 2 or not isinstance(params[0], dict):
            raise ValueError("call params required")
        target = params[0]
        if set(target) != {"to", "data"} or _hex_data(target["to"], 20, "call target") != pool:
            raise ValueError("call target must match pool; overrides are unsupported")
        if _hex_data(target["data"], 4, "call selector") != CALL_SELECTORS[name]:
            raise ValueError("call selector mismatch")
        if _quantity(params[1], "call block") != block:
            raise ValueError("call block mismatch")
        if (not isinstance(response, dict) or response.get("jsonrpc") != "2.0" or "error" in response
                or type(response.get("id")) is not type(request["id"]) or response.get("id") != request["id"]):
            raise ValueError("successful matching call response required")
        addresses[name] = abi.indexed_address(response.get("result"))
    return EvmPoolCurrencyEvidenceV1(
        chain=chain, pool_reference=pool, evidence_kind="V3_STYLE_POOL_METADATA",
        currency0=_currency(addresses["token0"], native_allowed=False),
        currency1=_currency(addresses["token1"], native_allowed=False),
        factory_address=addresses.get("factory"), block_number=block,
        observed_at_utc=value.get("observed_at_utc"), source_identifier=value.get("source_identifier"),
        raw_evidence_hash=evidence_hash(raw),
    )


def decode_factory_pool_log(log, *, chain, raw_evidence_hash, source_identifier):
    """Decode one explicit factory-style pool event without protocol attribution."""
    if not isinstance(log, dict) or not isinstance(log.get("topics"), list) or len(log["topics"]) != 3:
        raise ValueError("factory pool event requires exactly three topics")
    topic, token0, token1 = map(abi.bytes32, log["topics"])
    if topic != FACTORY_POOL_TOPIC:
        raise ValueError("unsupported factory pool topic")
    if log.get("removed", False) is not False:
        raise ValueError("removed factory pool log")
    pool = abi.indexed_address(log.get("data"))
    return EvmPoolCurrencyEvidenceV1(
        chain=chain, pool_reference=pool, evidence_kind="V3_STYLE_FACTORY_POOL_EVENT",
        currency0=_currency(abi.indexed_address(token0), native_allowed=False),
        currency1=_currency(abi.indexed_address(token1), native_allowed=False),
        factory_address=_hex_data(log.get("address"), 20, "factory"),
        tx_hash=_hex_data(log.get("transactionHash"), 32, "tx hash"),
        log_index=_quantity(log.get("logIndex"), "log index"),
        block_number=_quantity(log.get("blockNumber"), "block number"),
        source_identifier=source_identifier, raw_evidence_hash=raw_evidence_hash,
    )


def parse_factory_capture(raw: bytes):
    """Validate a sanitized, bounded eth_getLogs acquisition capture."""
    value = decode_json(raw)
    if not isinstance(value, dict) or value.get("schema_version") != FACTORY_CAPTURE_SCHEMA:
        raise ValueError("unsupported factory event capture")
    chain_id = value.get("chain_id")
    if type(chain_id) is not int or chain_id <= 0:
        raise ValueError("positive chain_id required")
    query = value.get("query")
    if not isinstance(query, dict) or set(query) != {"method", "params"} or query.get("method") != "eth_getLogs":
        raise ValueError("exact eth_getLogs query required")
    params = query.get("params")
    if not isinstance(params, list) or len(params) != 1 or not isinstance(params[0], dict):
        raise ValueError("one eth_getLogs filter required")
    log_filter = params[0]
    if set(log_filter) != {"address", "fromBlock", "toBlock", "topics"}:
        raise ValueError("unexpected eth_getLogs filter fields")
    factory = _hex_data(log_filter.get("address"), 20, "factory")
    if factory == ZERO_ADDRESS or _quantity(log_filter.get("fromBlock"), "from block") != 0:
        raise ValueError("nonzero factory and fromBlock zero required")
    to_block = _quantity(log_filter.get("toBlock"), "to block")
    topics = log_filter.get("topics")
    if not isinstance(topics, list) or len(topics) != 3 or abi.bytes32(topics[0]) != FACTORY_POOL_TOPIC:
        raise ValueError("exact factory pool topics required")
    token0, token1 = abi.indexed_address(topics[1]), abi.indexed_address(topics[2])
    _currency(token0, native_allowed=False)
    _currency(token1, native_allowed=False)
    rpc = value.get("rpc")
    if not isinstance(rpc, dict) or set(rpc) != {"chain_id", "logs"}:
        raise ValueError("sanitized RPC envelopes required")
    chain_response, logs_response = rpc["chain_id"], rpc["logs"]
    for name, response in (("chain_id", chain_response), ("logs", logs_response)):
        if not isinstance(response, dict) or response.get("jsonrpc") != "2.0" or "error" in response or "result" not in response:
            raise ValueError(f"successful {name} response required")
        if type(response.get("id")) is not int:
            raise ValueError(f"integer {name} response id required")
    if _quantity(chain_response["result"], "chain id") != chain_id:
        raise ValueError("chain id response mismatch")
    logs = logs_response["result"]
    if not isinstance(logs, list):
        raise ValueError("logs result must be a list")
    raw_hash = evidence_hash(raw)
    evidences = []
    for log in logs:
        evidence = decode_factory_pool_log(
            log, chain=f"eip155:{chain_id}", raw_evidence_hash=raw_hash,
            source_identifier=f"eth_getLogs-sha256:{raw_hash}",
        )
        if evidence.factory_address != factory or evidence.block_number > to_block:
            raise ValueError("log does not match bounded query")
        if evidence.currency0_address != token0 or evidence.currency1_address != token1:
            raise ValueError("log topics do not match bounded query")
        evidences.append(evidence)
    return tuple(sorted(evidences, key=lambda e: e.evidence_id))


def decode_initialize_log(log, *, chain, raw_evidence_hash, source_identifier, observed_at_utc=None):
    """Decode the exact ABI shape. Does not establish protocol or chain inclusion."""
    if not isinstance(log, dict) or not isinstance(log.get("topics"), list) or len(log["topics"]) != 4:
        raise ValueError("Initialize requires exactly four topics")
    topic, pool_id, currency0, currency1 = map(abi.bytes32, log["topics"])
    if topic != INITIALIZE_TOPIC:
        raise ValueError("unsupported Initialize topic")
    if log.get("removed", False) is not False:
        raise ValueError("removed Initialize log")
    fee, spacing, hooks, sqrt_price, tick = abi.words(log.get("data"), 5)
    return EvmPoolCurrencyEvidenceV1(
        chain=chain, pool_reference=pool_id, evidence_kind="V4_STYLE_INITIALIZE",
        pool_manager_address=_hex_data(log.get("address"), 20, "pool manager"),
        tx_hash=_hex_data(log.get("transactionHash"), 32, "tx hash"),
        log_index=_quantity(log.get("logIndex"), "log index"),
        block_number=_quantity(log.get("blockNumber"), "block number"),
        currency0=_currency(abi.indexed_address(currency0), native_allowed=True),
        currency1=_currency(abi.indexed_address(currency1), native_allowed=True),
        fee=abi.uint(fee, 24), tick_spacing=abi.sint(spacing, 24), hooks_address=abi.indexed_address(hooks),
        sqrt_price_x96=abi.uint(sqrt_price, 160), tick=abi.sint(tick, 24),
        source_identifier=source_identifier, raw_evidence_hash=raw_evidence_hash,
        observed_at_utc=observed_at_utc,
    )


def parse_v4_initialize_capture(raw: bytes):
    """Validate a sanitized set of bounded PoolManager Initialize queries."""
    value = decode_json(raw)
    expected_fields = {"schema_version", "chain_id", "pool_manager_address", "queries", "rpc", "payload_hash"}
    if not isinstance(value, dict) or set(value) != expected_fields or value.get("schema_version") != V4_INITIALIZE_CAPTURE_SCHEMA:
        raise ValueError("unsupported V4 Initialize capture")
    payload_hash = value.get("payload_hash")
    if not isinstance(payload_hash, str) or len(payload_hash) != 64:
        raise ValueError("canonical payload hash required")
    unsigned = dict(value)
    del unsigned["payload_hash"]
    if evidence_hash(canonical_json(unsigned)) != payload_hash:
        raise ValueError("canonical payload hash mismatch")
    chain_id = value.get("chain_id")
    if type(chain_id) is not int or chain_id <= 0:
        raise ValueError("positive chain_id required")
    manager = _hex_data(value.get("pool_manager_address"), 20, "pool manager")
    if manager == ZERO_ADDRESS:
        raise ValueError("nonzero pool manager required")
    queries = value.get("queries")
    if not isinstance(queries, list) or not 1 <= len(queries) <= MAX_V4_POOL_IDS:
        raise ValueError("one to 32 Initialize queries required")
    rpc = value.get("rpc")
    if not isinstance(rpc, dict) or set(rpc) != {"chain_id", "logs"} or not isinstance(rpc["logs"], list):
        raise ValueError("sanitized RPC envelopes required")
    if len(rpc["logs"]) != len(queries):
        raise ValueError("query/response count mismatch")
    chain_response = rpc["chain_id"]
    if (not isinstance(chain_response, dict) or set(chain_response) != {"jsonrpc", "id", "result"}
            or chain_response.get("jsonrpc") != "2.0" or chain_response.get("id") != 1
            or _quantity(chain_response.get("result"), "chain id") != chain_id):
        raise ValueError("matching chain response required")
    raw_hash = evidence_hash(raw)
    seen_pool_ids, evidences = set(), []
    for position, (query, response) in enumerate(zip(queries, rpc["logs"])):
        if not isinstance(query, dict) or set(query) != {"pool_id", "to_block", "method", "params"}:
            raise ValueError("exact Initialize query required")
        pool_id = abi.bytes32(query.get("pool_id"))
        if pool_id in seen_pool_ids:
            raise ValueError("duplicate PoolId query")
        seen_pool_ids.add(pool_id)
        to_block = query.get("to_block")
        _integer(to_block, 256)
        if query.get("method") != "eth_getLogs" or not isinstance(query.get("params"), list) or len(query["params"]) != 1:
            raise ValueError("one eth_getLogs filter required")
        log_filter = query["params"][0]
        if not isinstance(log_filter, dict) or set(log_filter) != {"address", "fromBlock", "toBlock", "topics"}:
            raise ValueError("unexpected eth_getLogs filter fields")
        topics = log_filter.get("topics")
        if (_hex_data(log_filter.get("address"), 20, "pool manager") != manager
                or _quantity(log_filter.get("fromBlock"), "from block") != 0
                or _quantity(log_filter.get("toBlock"), "to block") != to_block
                or not isinstance(topics, list) or len(topics) != 2
                or abi.bytes32(topics[0]) != INITIALIZE_TOPIC or abi.bytes32(topics[1]) != pool_id):
            raise ValueError("query does not match PoolManager, PoolId, or bounds")
        if (not isinstance(response, dict) or set(response) != {"jsonrpc", "id", "result"}
                or response.get("jsonrpc") != "2.0" or response.get("id") != position + 2
                or not isinstance(response.get("result"), list)):
            raise ValueError("matching logs response required")
        if len(response["result"]) > MAX_V4_INITIALIZE_LOGS_PER_QUERY:
            raise ValueError("logs response exceeds per-query limit")
        for log in response["result"]:
            evidence = decode_initialize_log(
                log, chain=f"eip155:{chain_id}", raw_evidence_hash=raw_hash,
                source_identifier=f"eth_getLogs-sha256:{raw_hash}",
            )
            if (evidence.pool_manager_address != manager or evidence.pool_reference != pool_id
                    or evidence.block_number > to_block):
                raise ValueError("Initialize log does not match bounded query")
            evidences.append(evidence)
    return tuple(sorted(evidences, key=lambda item: item.evidence_id))


@dataclass(frozen=True)
class PoolCurrencyReplayV1:
    swaps: SwapReplayV1
    pool_evidences: tuple[EvmPoolCurrencyEvidenceV1, ...]
    initialize_rejections: tuple[dict, ...]


def parse_pool_currency_capture(raw: bytes, *, chain=None, source_reference=None):
    # Reuse all existing receipt/block/log consistency and duplicate-index checks.
    swaps = parse_swap_capture(raw, chain=chain, source_reference=source_reference)
    value = decode_json(raw)
    namespace = canonical_chain(chain) if chain is not None else f"eip155:{value['chain_id']}"
    rejected_positions = {r["log_position"] for r in swaps.rejections}
    evidences, rejected = [], []
    for position, log in enumerate(value["rpc"]["receipt"]["result"]["logs"]):
        if position in rejected_positions or not log["topics"]:
            continue
        if abi.bytes32(log["topics"][0]) != INITIALIZE_TOPIC:
            continue
        try:
            evidences.append(decode_initialize_log(
                log, chain=namespace, raw_evidence_hash=swaps.raw_evidence_hash,
                source_identifier=f"receipt-sha256:{swaps.raw_evidence_hash}",
            ))
        except ValueError as exc:
            rejected.append({"log_position": position, "reason": str(exc)})
    return PoolCurrencyReplayV1(swaps, tuple(sorted(evidences, key=lambda e: e.evidence_id)), tuple(rejected))


class PoolCurrencyIndexV1:
    """Retains every distinct observation; lookups never use Transfers or prices."""

    def __init__(self, evidences=()):
        self._pools = {}
        for evidence in evidences:
            self.add(evidence)

    def add(self, evidence):
        if not isinstance(evidence, EvmPoolCurrencyEvidenceV1):
            raise ValueError("validated pool evidence required")
        self._pools.setdefault(evidence.pool_key, {})[evidence.evidence_id] = evidence

    @property
    def evidences(self):
        return tuple(sorted((e for pool in self._pools.values() for e in pool.values()), key=lambda e: e.evidence_id))

    def mappings(self):
        result = {"V3": [], "V4": []}
        for key, observations in sorted(self._pools.items()):
            pairs = {(e.currency0, e.currency1) for e in observations.values()}
            result["V3" if len(key) == 2 else "V4"].append({
                "pool_key": list(key), "conflict": len(pairs) > 1,
                "evidences": [observations[eid].to_dict() for eid in sorted(observations)],
            })
        return result

    def resolve(self, swap):
        key = ((swap.chain, swap.emitter_address) if swap.evidence_kind == "V3_STYLE"
               else (swap.chain, swap.emitter_address, swap.pool_id))
        observations = tuple(self._pools.get(key, {}).values())
        ids = tuple(sorted(e.evidence_id for e in observations))

        def result(status, reason, pair=(None, None), evidence_ids=ids):
            return ResolvedSwapCurrenciesV1(swap.evidence_id, status, *pair, evidence_ids, reason)

        if not observations:
            return result("UNRESOLVED", "NO_EXPLICIT_POOL_CURRENCY_EVIDENCE")
        pairs = {(e.currency0, e.currency1) for e in observations}
        if len(pairs) > 1:
            return result("CONFLICT", "CONTRADICTORY_ORDERED_CURRENCIES")
        eligible = []
        for evidence in observations:
            # A V3 call is a state snapshot, not proof of immutability. A factory
            # event, like Initialize, can evidence later swaps.
            if swap.evidence_kind == "V3_STYLE":
                if evidence.evidence_kind == "V3_STYLE_POOL_METADATA":
                    valid = evidence.block_number == swap.block_number
                else:
                    valid = evidence.block_number is not None and (
                        evidence.block_number < swap.block_number or (
                            evidence.block_number == swap.block_number and evidence.log_index is not None
                            and evidence.log_index < swap.log_index))
            else:
                valid = evidence.block_number is not None and (
                    evidence.block_number < swap.block_number or (
                        evidence.block_number == swap.block_number and evidence.log_index is not None
                        and evidence.log_index < swap.log_index))
            if valid:
                eligible.append(evidence)
        if not eligible:
            return result("UNRESOLVED", "NO_EVIDENCE_AT_APPLICABLE_BLOCK_OR_LOG_POSITION")
        # Both ingestion boundaries require both currencies. PARTIAL is reserved
        # in the result contract, never manufactured from an invalid observation.
        return result("RESOLVED", "EXPLICIT_ABI_CURRENCY_EVIDENCE", next(iter(pairs)),
                      tuple(sorted(e.evidence_id for e in eligible)))
