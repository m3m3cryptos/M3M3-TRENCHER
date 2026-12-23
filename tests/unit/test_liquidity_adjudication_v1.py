from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import json
import sqlite3

import pytest

from m3m3.campaign import liquidity_loss_v1 as loss, reference_coverage_v1 as coverage
from m3m3.campaign import liquidity_diagnostics_v1 as diagnostics
from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.decision.signal_contract_v1 import canonical_digest
from test_reference_coverage_v1 import at, capture


MINT = "Gmsawc8UyrGBAp8FCKfN5kb9uFqe17WYEFzRkxNHfxDJ"
ANCHOR = "9nEBrHiLGpXdrxDJqiQYoBKSYVXpKeJ8hd6hCGVfWorY"
ALT = "4ytJucm5iAuX14BoyLKXzgJsxgqMoBRgtbwbMMVmxoK1"
OBSERVED = "2026-12-15T17:22:42.545529Z"
EXPIRES = "2026-12-15T17:24:04.338074Z"


def pool(address=ANCHOR, reserve="0.0", mint=MINT, venue="meteora-dbc", created="2026-12-15T17:09:46Z"):
    return {"type": "pool", "id": f"solana_{address}",
            "attributes": {"address": address, "reserve_in_usd": reserve, "pool_created_at": created},
            "relationships": {"base_token": {"data": {"id": f"solana_{mint}"}},
                              "quote_token": {"data": {"id": "solana_quote"}},
                              "dex": {"data": {"id": venue}}}}


def observe(pools, stamp=OBSERVED, inventory=None, links=None):
    raw = json.dumps({"data": pools, "links": links or {}})
    return loss.pool_observation(raw, MINT, ANCHOR, stamp, inventory=inventory)


def test_nemo_later_created_at_is_not_a_contemporaneous_reserve():
    key = "admitted", MINT, "exit_600"
    raw = json.dumps({"data": [pool()]})
    original = loss.token_pool_verdict(raw, MINT, ANCHOR)
    assert original == loss.VERIFIED
    marks = {key: (original, None)}
    checked = {key: [{**observe([pool()]), "anchor": ANCHOR, "lookup_id": 326, "observed_at": OBSERVED,
                      "expires": EXPIRES}]}
    for point, lookup, stamp, balance in (
        ("exit_1800", 337, "2026-12-15T17:42:41.733222Z", "249720.548"),
        ("exit_3600", 357, "2026-12-15T18:12:56.070398Z", "254298.0144"),
    ):
        alt = pool(ALT, balance, venue="meteora-damm-v2", created="2026-12-15T17:21:55Z")
        checked["admitted", MINT, point] = [{**observe([alt, pool()], stamp), "lookup_id": lookup,
                                             "digest": "a" * 64, "observed_at": stamp}]
    decision, = coverage._adjudicate(marks, checked)
    assert decision["original_label"] == loss.VERIFIED
    assert decision["at_t"][0]["curve"] and not decision["at_t"][0]["alternatives"]
    assert decision["status"] == "UNKNOWN" and marks[key] == (loss.UNCERTAIN, None)
    assert [r["lookup_id"] for r in decision["later_discovery"]] == [337, 357]
    assert all(r["pool"] == ALT and r["created_at"] < EXPIRES for r in decision["later_discovery"])
    assert "249720" not in json.dumps(decision)
    frozen = json.dumps(decision, sort_keys=True)
    diagnostics.annotate([decision], checked, {key: EXPIRES}, "2026-12-15T22:02:00.360507Z")
    follow = decision["follow_up"]
    assert follow["category"] == "later_contradicting_evidence" and not follow["truncated"]
    assert follow["contradicting_lookup_ids"] == [337, 357]
    stats = diagnostics.counters()
    diagnostics.count(stats, original, loss.UNCERTAIN, True, decision)
    assert stats["original_losses_to_unknown"]["later_contradicting_evidence"] == 1
    assert stats["uncertain"] == stats["original_losses_to_unknown"]
    del decision["follow_up"]
    assert json.dumps(decision, sort_keys=True) == frozen


def test_only_independently_complete_zero_can_confirm_loss():
    inventory = loss.VerifiedPoolInventory(MINT, OBSERVED, OBSERVED, "RULED_OUT", frozenset({ANCHOR}), "a" * 64)
    assert observe([pool()], inventory=inventory)["economic_status"] == loss.VERIFIED
    for changes in ({"migration_state": "MIGRATED"}, {"migration_state": "PENDING"}, {"token": "wrong"},
                    {"indexed_through": at(0)}, {"zero_reserve_pools": {ANCHOR, ALT}}, {"evidence_digest": ""}):
        assert observe([pool()], inventory=replace(inventory, **changes))["economic_status"] == "UNKNOWN"
    assert observe([pool()], inventory=inventory, links={"next": "?page=2"})["economic_status"] == "UNKNOWN"
    assert observe([], inventory=inventory)["scope"] == "NO_INDEXED_POOLS"
    assert observe([pool(mint="wrong")], inventory=inventory)["scope"] == "INCOMPLETE"
    assert observe([pool(created=EXPIRES)], inventory=inventory)["economic_status"] == "UNKNOWN"


def test_alternative_on_another_page_is_not_excluded_by_page_one():
    first = observe([pool()], links={"next": "?page=2"})
    assert first["scope"] == "MORE_PAGES_POSSIBLE" and first["economic_status"] == "UNKNOWN"
    second = observe([pool(ALT, 500, venue="meteora-damm-v2")])
    assert second["economic_status"] == loss.ALTERNATIVE


@pytest.mark.parametrize("damage", ["none", "429", "bad_digest", "late"])
def test_adjudication_removes_unproved_exit_from_both_metrics_without_changing_pairs(tmp_path, damage):
    path, bridges, _ = capture(tmp_path, lookup_pools=[
        pool("loss", mint="loss", created=at(0)),
    ])
    if damage != "none":
        with closing(sqlite3.connect(path)) as db, db:
            if damage == "429":
                db.execute("UPDATE reference_liquidity_lookups_v1 SET http_code=429")
            elif damage == "bad_digest":
                db.execute("UPDATE reference_liquidity_lookups_v1 SET digest='damaged'")
            else:
                db.execute("UPDATE reference_liquidity_lookups_v1 SET observed_at=?", (at(420),))
    legacy = coverage.read_coverage_metrics(tmp_path, at(450), bridges)
    assert "liquidity_adjudication" not in legacy
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", liquidity_loss_verification=True,
                                       liquidity_adjudication=True)
    (tmp_path / "contract.json").write_text(json.dumps({"policy": policy.to_dict()}))
    result = coverage.read_coverage_metrics(tmp_path, at(450), bridges)
    row = result["rows"][0]
    assert result["liquidity_lookup_budget"] == legacy["liquidity_lookup_budget"]
    assert row["matured"] == legacy["rows"][0]["matured"] == 30
    assert row["known_outcome_coverage"]["unknown"] == row["economic_coverage"]["unknown"] == 1
    assert row["original_exit_reason_counts"] == legacy["rows"][0]["exit_reason_counts"]
    assert row["known_risk_outcomes"] == 0 and row["measured_return_pairs"] == 29
    decision, = result["liquidity_adjudication"]
    assert decision["status"] == "UNKNOWN" and decision["reason"] == loss.UNCERTAIN
    assert diagnostics.complete(result, policy.to_dict())
    stats = row["liquidity_by_universe"]["unknown"]
    assert stats["uncertain"]["points"] == stats["uncertain"]["insufficient_follow_up"] == 1
    assert stats["original_losses"] == stats["original_losses_to_unknown"]["points"] == int(damage == "none")
    assert stats["original_losses_to_unknown"]["truncated"] == int(damage == "none")
    assert decision["follow_up"]["truncated"]
    if damage == "none":
        assert sha256(json.dumps(legacy, sort_keys=True, indent=2).encode()).hexdigest() == (
            "af36ff8ab7fcfc888d061198e5e6a08ffeea38338ce6c62b0b98ee1b645b4c75"
        )
        assert legacy["rows"][0]["economic_coverage"]["covered"] == 30
        assert decision["original_label"] == loss.VERIFIED
    else:
        assert decision["at_t"][0]["scope"] == "UNAVAILABLE"


def test_full_page_without_next_is_not_an_inventory():
    addresses = [ANCHOR, *(f"pool-{i}" for i in range(loss.PAGE_SIZE - 1))]
    inventory = loss.VerifiedPoolInventory(MINT, OBSERVED, OBSERVED, "RULED_OUT", frozenset(addresses), "a" * 64)
    result = observe([pool(address) for address in addresses], inventory=inventory)
    assert result["scope"] == "MORE_PAGES_POSSIBLE" and result["economic_status"] == "UNKNOWN"


@pytest.mark.parametrize("bad_first", [False, True])
def test_bad_pool_preserves_independent_funded_alternative_but_cannot_prove_zero(bad_first):
    pools = [pool(ALT, "42"), pool("bad", "NaN")]
    result = observe(pools[::-1] if bad_first else pools)
    assert result["scope"] == "INCOMPLETE" and result["economic_status"] == loss.ALTERNATIVE
    assert [row["pool"] for row in result["alternatives"]] == [ALT]
    inventory = loss.VerifiedPoolInventory(MINT, OBSERVED, OBSERVED, "RULED_OUT", frozenset({ANCHOR}), "a" * 64)
    assert observe([pool(), {}], inventory=inventory)["economic_status"] == "UNKNOWN"
    assert observe([pool(ALT, 42), pool(ALT, 0)])["economic_status"] == "UNKNOWN"


def test_duplicate_anchor_cannot_supply_funded_follow_up():
    result = observe([pool(reserve=42), pool(reserve=0)])
    assert result["scope"] == "INCOMPLETE" and result["economic_status"] == "UNKNOWN"
    assert "funded_anchor_created_at" not in result


@pytest.mark.parametrize("original,count,expected", [
    (loss.VERIFIED, 1, loss.VERIFIED), (loss.UNVERIFIED, 1, "UNKNOWN"),
    (loss.VERIFIED, 2, "UNKNOWN"), (loss.ALTERNATIVE, 1, "UNKNOWN"),
])
def test_only_single_lookup_can_retain_original_verified_label(original, count, expected):
    key = "admitted", MINT, "exit_600"
    inventory = loss.VerifiedPoolInventory(MINT, OBSERVED, OBSERVED, "RULED_OUT", frozenset({ANCHOR}), "a" * 64)
    observation = dict(observe([pool()], inventory=inventory), anchor=ANCHOR, expires=EXPIRES)
    marks = {key: (original, None)}
    row, = coverage._adjudicate(marks, {key: [dict(observation, lookup_id=i) for i in range(count)]})
    assert row["original_label"] == original and row["status"] == expected
    assert marks[key] == (loss.UNCERTAIN if expected == "UNKNOWN" else loss.VERIFIED, None)


def test_later_discovery_overrides_otherwise_verified_loss():
    key = "admitted", MINT, "exit_600"
    inventory = loss.VerifiedPoolInventory(MINT, OBSERVED, OBSERVED, "RULED_OUT", frozenset({ANCHOR}), "a" * 64)
    checked = {key: [dict(observe([pool()], inventory=inventory), anchor=ANCHOR, expires=EXPIRES)]}
    marks = {key: (loss.VERIFIED, None)}
    control, = coverage._adjudicate(marks.copy(), checked)
    assert control["status"] == loss.VERIFIED
    stats = diagnostics.counters()
    diagnostics.count(stats, loss.VERIFIED, control["status"], True, control)
    assert stats["verified_losses"] == 1 and stats["uncertain"]["points"] == 0
    assert stats["independent_verification"] == "independently verified inventory"
    later = "2026-12-15T17:42:41.733222Z"
    alt = pool(ALT, "42", created="2026-12-15T17:21:55Z")
    checked["admitted", MINT, "exit_1800"] = [
        dict(observe([alt], later), observed_at=later, lookup_id=2, digest="b" * 64)
    ]
    decision, = coverage._adjudicate(marks, checked)
    assert decision["later_discovery"][0]["pool"] == ALT
    assert decision["status"] == "UNKNOWN" and marks[key] == (loss.UNCERTAIN, None)


@pytest.mark.parametrize("damage", ["none", "wrong_mint", "invalid_identity", "malformed", "429", "late", "at_expiry",
                                    "after_cutoff", "created_at_expiry", "no_alt", "funded_anchor", "truncated"])
def test_fixed_follow_up_split_and_boundaries(damage):
    key = "admitted", MINT, "exit_300"
    stamp = at({"late": 4020, "at_expiry": 420}.get(damage, 600))
    cutoff = at({"after_cutoff": 600, "truncated": 601}.get(damage, 4020))
    alternate = pool(ALT, 500, mint="other" if damage == "wrong_mint" else MINT,
                     created=at(420 if damage == "created_at_expiry" else 419))
    if damage == "invalid_identity":
        alternate["id"] = "solana_other"
    pools = [pool(created=at(0))] if damage == "no_alt" else [alternate]
    if damage == "funded_anchor":
        pools = [pool(reserve=1, created=at(0))]
    record = observe([{}] if damage == "malformed" else pools, stamp)
    if damage == "429":
        record = {"scope": "UNAVAILABLE", "alternatives": []}
    observations = {("admitted", MINT, "exit_600"): [
        dict(record, observed_at=stamp, lookup_id=7, digest="a" * 64)
    ]}
    decision, = coverage._adjudicate({key: (loss.UNVERIFIED, None)}, observations)
    diagnostics.annotate([decision], observations, {key: at(420)}, cutoff)
    follow = decision["follow_up"]
    assert follow["end_utc"] == at(4020)
    assert follow["truncated"] == (damage in ("after_cutoff", "truncated"))
    expected = ("later_contradicting_evidence" if damage in ("none", "at_expiry", "funded_anchor", "truncated") else
                "later_follow_up_without_contradiction" if damage in ("created_at_expiry", "no_alt") else
                "insufficient_follow_up")
    assert follow["category"] == expected
    stats = diagnostics.counters()
    diagnostics.count(stats, loss.UNVERIFIED, loss.UNCERTAIN, False, decision)
    assert stats["uncertain"][expected] == 1 and stats["original_losses_to_unknown"]["points"] == 0


def test_origin_market_requires_same_instant_across_timestamp_formats(tmp_path):
    path, bridges, _ = capture(tmp_path)
    with closing(sqlite3.connect(path)) as db, closing(sqlite3.connect(bridges["solana"])) as bridge:
        db.execute("UPDATE cohorts SET t=? WHERE kind='admitted'", (at(0).replace(".000000Z", "+00:00"),))
        for i, (token, state, stamp) in enumerate([
            ("loss", "launch_curve", at(0)), ("other-1", "dex", at(0).replace("000Z", "Z")),
            ("other-2", "dex", at(1)),
        ], 1):
            payload = {"source_name": "FUSED_SNAPSHOTS", "verdict": {"state": "ADMITTED", "market_state": state}}
            bridge.execute("INSERT INTO decision_intake_admission_v1 VALUES(?,'FUSED_SNAPSHOTS',?,?,?,?,?,?)",
                           (i, str(i), i, token, at(0), stamp, json.dumps(payload)))
        states = {}
        with closing(sqlite3.connect(tmp_path / coverage.REGISTER_FILENAME)) as register:
            coverage._origins(db, register, {"solana": bridge}, ("solana",), states)
        assert states == {("solana", "admitted", "loss"): "launch_curve", ("solana", "admitted", "other-1"): "dex"}


@pytest.mark.parametrize("case", ["short_page", "no_entry", "funded", "incomplete"])
def test_universe_denominators_and_disjoint_scenarios(tmp_path, case):
    def market(prices, now):
        if case == "no_entry" and now < 300:
            prices.pop("loss")
        if now > 300:
            prices.pop("other-1")

    pools = [pool("loss", mint="loss", created=at(0))]
    if case == "funded":
        pools.append(pool("alternative", 100, mint="loss", created=at(0)))
    if case == "incomplete":
        pools.append({})
    _, bridges, _ = capture(tmp_path, market=market, lookup_pools=pools)
    with closing(sqlite3.connect(bridges["solana"])) as bridge, bridge:
        for i, (token, state) in enumerate([("loss", "launch_curve"), ("loss", "dex"), ("other-1", "dex")], 1):
            payload = {"source_name": "FUSED_SNAPSHOTS", "verdict": {"state": "ADMITTED", "market_state": state}}
            bridge.execute("INSERT INTO decision_intake_admission_v1 VALUES(?,'FUSED_SNAPSHOTS',?,?,?,?,?,?)",
                           (i, str(i), i, token, at(0), at(i - 1 if i == 2 else 0), json.dumps(payload)))
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", liquidity_loss_verification=True,
                                       liquidity_adjudication=True)
    campaign._atomic_json(tmp_path / "contract.json", {"policy": policy.to_dict()})
    result = coverage.read_coverage_metrics(tmp_path, at(450), bridges)
    assert result == coverage.read_coverage_metrics(tmp_path, at(450), bridges)
    assert diagnostics.complete(result, policy.to_dict())
    row = result["rows"][0]
    groups = row["liquidity_by_universe"]
    assert row["independent_verification"] == "independent verification not available"
    assert groups["launch_curve"]["independent_verification"] == row["independent_verification"]
    assert groups["dex"]["missing_price"] == 1
    assert groups["unknown"]["priced_exits"] == 28
    curve = groups["launch_curve"]
    assert curve["verified_losses"] == curve["missing_price"] == 0
    assert curve["funded_alternative"] == int(case == "funded")
    assert curve["original_losses"] == int(case in ("short_page", "no_entry"))
    assert curve["original_losses_to_unknown"]["with_valid_entry"] == int(case == "short_page")
    assert sum(group["matured"] for group in groups.values()) == row["matured"] == 30
    assert row["measured_return_pairs"] == 28
    for group in groups.values():
        assert group["matured"] == (group["priced_exits"] + group["missing_price"] + group["funded_alternative"]
                                    + group["verified_losses"] + group["uncertain"]["points"])
        for split in (group["uncertain"], group["original_losses_to_unknown"]):
            assert sum(split[k] for k in diagnostics.CATEGORIES) == split["points"]
    assert row[diagnostics.SCENARIO] == {"points": int(case in ("short_page", "incomplete")),
                                         "return_fraction": -1.0, "observed_losses": False}
    assert row[coverage.SCENARIO]["points"] == 1 + int(case == "no_entry")
    assert row[coverage.SCENARIO]["with_captured_entry"] == 1


def test_follow_up_is_frozen_in_policy_before_start(tmp_path):
    policy = campaign.CampaignPolicyV1(reference_scheduler="v2", liquidity_loss_verification=True,
                                       liquidity_adjudication=True)
    contract = campaign.campaign_contract_v1(campaign.CampaignPathsV1.create("test", tmp_path), policy,
                                             created_at_utc=at(0), code_head="a" * 40)
    assert contract["policy"]["liquidity_follow_up_seconds"] == 3600
    assert campaign._policy_from_contract(contract) == policy
    for value in (1800, 3600.0, None):
        contract["policy"]["liquidity_follow_up_seconds"] = value
        contract["policy_digest"] = canonical_digest(contract["policy"])
        del contract["contract_digest"]
        contract["contract_digest"] = canonical_digest(contract)
        with pytest.raises(ValueError, match="LIQUIDITY_FOLLOW_UP_CONTRACT_MISMATCH"):
            campaign._policy_from_contract(contract)
