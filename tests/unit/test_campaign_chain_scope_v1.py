from contextlib import closing
from functools import partial
from pathlib import PurePosixPath
import sqlite3

import pytest

from m3m3.campaign import prospective_calibration_campaign_v1 as campaign
from m3m3.campaign import shadow_v1 as supervisor
from m3m3.decision.signal_contract_v1 import canonical_digest
from m3m3.ingestion.gecko import shadow_v1 as native
from m3m3.ingestion.gecko.client import GeckoClient
from m3m3.ingestion.gmgn import shadow_enrichment_v1 as enrichment
from m3m3.ingestion.gmgn import shadow_runner_v1 as discovery

from test_gecko_shadow_v1 import RecordingOpener, payload
from test_gmgn_shadow_enrichment_v1 import TokenInfoClient, _payload
from test_gmgn_shadow_runner_v1 import DiscoveryClient, _discovery_token


AT = "2026-12-08T00:00:00Z"


def test_default_scope_preserves_base_policy_and_contract_golden_digests():
    paths = campaign.CampaignPathsV1("golden", PurePosixPath("/fixture"))
    policy = campaign.CampaignPolicyV1()
    contract = campaign.campaign_contract_v1(paths, policy, created_at_utc=AT, code_head="59048db")
    assert policy.policy_digest == "a6725ad7f730246e31d5c48c34e096de2ead95ae125c31102a2cd4d369b44c4a"
    assert contract["contract_digest"] == "d5b7ebf3889b46a7d2a03bfd95d5149e25bb377e5ca54473c3cda9b396a755a3"
    assert "chains" not in contract["policy"]
    assert campaign._policy_from_contract(contract).chains == ("solana", "robinhood")
    legacy = {key: value for key, value in contract.items() if key not in {"chains", "contract_digest"}}
    assert campaign._policy_from_contract({**legacy, "contract_digest": canonical_digest(legacy)}) == policy


def test_scoped_campaign_refuses_scope_changes_on_resume(tmp_path, monkeypatch, capsys):
    policy = campaign.CampaignPolicyV1(chains=("solana",))
    paths = campaign.create_campaign_v1("scope", policy, repository_root=tmp_path, code_head="59048db",
                                        created_at_utc=AT)
    persisted = paths.contract.read_bytes()
    assert campaign.ProspectiveCalibrationCampaignV1(paths).policy == policy
    with pytest.raises(ValueError, match="CAMPAIGN_EFFECTIVE_POLICY_MISMATCH"):
        campaign.ProspectiveCalibrationCampaignV1(paths, campaign.CampaignPolicyV1())
    with pytest.raises(ValueError, match="IMMUTABLE_CAMPAIGN_CONTRACT_MISMATCH"):
        campaign.create_campaign_v1("scope", campaign.CampaignPolicyV1(), repository_root=tmp_path,
                                    code_head="59048db", created_at_utc=AT)
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    with pytest.raises(SystemExit) as error:
        campaign.main(["resume", "--campaign-id", "scope", "--chains", "solana"])
    assert error.value.code == 2 and "unrecognized arguments: --chains solana" in capsys.readouterr().err
    assert paths.contract.read_bytes() == persisted

    tampered = campaign._read_json(paths.contract)
    del tampered["contract_digest"]
    tampered["chains"].append("robinhood")
    tampered["contract_digest"] = canonical_digest(tampered)
    with pytest.raises(ValueError, match="CAMPAIGN_CHAIN_SCOPE_MISMATCH"):
        campaign._policy_from_contract(tampered)
    campaign._atomic_json(paths.contract, tampered)
    assert campaign.campaign_checkpoint_readiness_blockers_v1(paths) == ["CAMPAIGN_CHAIN_SCOPE_UNVERIFIABLE"]


def test_solana_scope_rejects_robinhood_admission_before_creating_a_run(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(campaign, "_repo_root", lambda: tmp_path)
    with pytest.raises(SystemExit) as error:
        campaign.main(["start", "--campaign-id", "scope", "--chains", "solana",
                       "--admission-profile-robinhood", "a" * 64])
    assert error.value.code == 2 and "--admission-profile-robinhood" in capsys.readouterr().err
    with pytest.raises(ValueError, match="ADMISSION_PROFILE_OUTSIDE_CAMPAIGN_CHAIN_SCOPE"):
        campaign.create_campaign_v1("scope", campaign.CampaignPolicyV1(chains=("solana",)),
                                    repository_root=tmp_path, admission_digests={"robinhood": "a" * 64})
    assert not (tmp_path / "data").exists()


def test_scoped_supervisor_commands_dispatch_only_solana_to_fake_providers(tmp_path, monkeypatch):
    db = tmp_path / "market.sqlite3"
    args = supervisor.build_parser().parse_args(["run", "--db", str(db), "--chains", "solana",
                                                "--gmgn-mode", "enabled"])
    config = supervisor._config_from_args(args)
    assert config.public_payload()["chains"] == ["solana"]
    workers = supervisor.build_worker_commands(config)
    assert set(workers) == {"native", "trenches", "enrichment", "fusion"}

    # Drive the actual worker parsers with the supervisor's commands. Only
    # provider transports and the wait between discovery cycles are faked.
    opener = RecordingOpener(payload())
    gecko = GeckoClient(opener=opener)
    waits = []

    def wait(seconds, **_):
        waits.append(seconds)
        return len(waits) == 2

    monkeypatch.setattr(native, "run_forever", partial(native.run_forever, client=gecko))
    monkeypatch.setattr(native, "_sleep_with_stop_check", wait)
    assert native.main(list(workers["native"].command[3:])) == 0
    assert waits == [25, 42.5]
    assert len(opener.calls) == 2
    assert all("/networks/solana/" in request.full_url for request, _ in opener.calls)

    token = _discovery_token("gmgn_v1_sol_discovery.json")
    gmgn = DiscoveryClient({"sol": {"new_creation": [token]}})
    monkeypatch.setattr(discovery, "run_forever", partial(discovery.run_forever, client=gmgn))
    assert discovery.main([*workers["trenches"].command[3:], "--once"]) == 0
    assert gmgn.calls == ["sol"]
    info = _payload("gmgn_v1_sol_token_info.json")
    token_info = TokenInfoClient({("sol", token["address"]): info})
    monkeypatch.setattr(enrichment, "run_forever", partial(enrichment.run_forever, client=token_info))
    assert enrichment.main([*workers["enrichment"].command[3:], "--once"]) == 0
    assert token_info.calls == [("sol", token["address"])]
    with closing(sqlite3.connect(db)) as conn:
        assert {chain for chain, in conn.execute("SELECT DISTINCT chain FROM shadow_v1_observations")} == {"sol"}
