import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from m3m3.ml.inference import runner


def test_ranker_discovers_both_chains(tmp_path, monkeypatch):
    d=tmp_path/'raw'; d.mkdir()
    for chain,ca in [('sol','A'*32),('robinhood','0x'+'b'*40)]:
        obj={'normalized':{'identity':{'address':ca,'chain':chain,'symbol':chain.upper()},'market':{}},'decision':{}}
        (d/f'{chain}_{ca}_20260908_120000.json').write_text(json.dumps(obj))
    monkeypatch.setattr(runner, 'predict', lambda o: {'probability_5m':.1,'probability_10m':.2,'probability_30m':.3,'meta_rank_score':.17,'features_present':44,'features_total':44})
    monkeypatch.setattr(runner, 'decision_for', lambda o: {'status': 'WATCH', 'candidate_score': 1})
    rows = runner.rank_directory(d)
    assert {row['chain'] for row in rows} == {'sol', 'robinhood'}


def test_outcome_grouping_is_chain_scoped():
    import outcome_validator_v1_9 as ov
    rows=[{'chain':'sol','ca':'SAME','timestamp':None}, {'chain':'robinhood','ca':'SAME','timestamp':None}]
    groups=ov.build_token_groups(rows)
    assert set(groups)=={'sol|SAME','robinhood|SAME'}
