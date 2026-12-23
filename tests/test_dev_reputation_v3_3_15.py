import tempfile
from pathlib import Path
import scanner.database as db
import scanner.dev_reputation as reputation


def test_dev_reputation_capture():
    with tempfile.TemporaryDirectory() as td:
        old = db.DB_PATH
        old_reputation_db = reputation.DB_PATH
        db.DB_PATH = Path(td) / 'trenches.db'
        reputation.DB_PATH = db.DB_PATH
        try:
            db.init_database()
            conn = db.get_connection()
            conn.execute("INSERT INTO tokens(chain,address,symbol,name,creator,first_seen) VALUES(?,?,?,?,?,?)", ('sol','TOKEN1','PUPSY','PUPSY','DEV1','2026-09-10T19:00:00'))
            conn.commit()
            token_id = conn.execute("SELECT id FROM tokens WHERE address='TOKEN1'").fetchone()[0]
            conn.close()
            creator = {'creator_address':'DEV1','creator_token_balance':123.0,'creator_token_status':'creator_hold'}
            holders = {'list': [
                {'address':'DEV1','balance':123,'buy_amount_cur':100,'buy_volume_cur':25.5,'buy_tx_count_cur':2,'sell_amount_cur':0,'sell_volume_cur':0,'sell_tx_count_cur':0,'current_buy_amount':100,'current_sell_amount':0,'netflow_usd':25.5,'netflow_amount':100,'realized_profit':149.53,'maker_token_tags':['creator','dev_team']},
                {'address':'W1','maker_token_tags':['dev_team','same_source']},
                {'address':'W2','maker_token_tags':['bundler']},
                {'address':'W3','maker_token_tags':['fresh_wallet']},
            ]}
            r1 = reputation.capture_dev_observation(token={'chain':'sol'}, token_id=token_id, creator=creator, holders_payload=holders, timestamp='2026-09-10T19:10:00')
            assert r1 == {'devs':1,'dev_tokens':1,'activity':1,'relations':3}
            r2 = reputation.capture_dev_observation(token={'chain':'sol'}, token_id=token_id, creator=creator, holders_payload=holders, timestamp='2026-09-10T19:20:00')
            assert r2 == {'devs':0,'dev_tokens':0,'activity':1,'relations':0}
            conn = db.get_connection()
            assert conn.execute('SELECT COUNT(*) FROM dev_entities').fetchone()[0] == 1
            assert conn.execute('SELECT COUNT(*) FROM dev_tokens').fetchone()[0] == 1
            assert conn.execute('SELECT COUNT(*) FROM dev_activity_snapshots').fetchone()[0] == 2
            assert conn.execute('SELECT COUNT(*) FROM wallet_relations').fetchone()[0] == 3
            assert conn.execute("SELECT outcome FROM dev_tokens").fetchone()[0] == 'UNKNOWN'
            row = conn.execute("SELECT buy_volume_cur,netflow_usd FROM dev_activity_snapshots ORDER BY timestamp LIMIT 1").fetchone()
            assert tuple(row) == (25.5,25.5)
            conn.close()
        finally:
            db.DB_PATH = old
            reputation.DB_PATH = old_reputation_db


def test_dev_activity_detection():
    from scanner.analyze_token import holder_metrics, build_snapshot
    holders = {'list': [
        {'address':'DEV1','amount_percentage':0.04,'buy_amount_cur':100,'buy_volume_cur':25.5,'buy_tx_count_cur':2,'sell_amount_cur':0,'sell_tx_count_cur':0,'maker_token_tags':['creator']},
        {'address':'W1','amount_percentage':0.02,'maker_token_tags':[]},
    ]}
    hm = holder_metrics(holders, 'DEV1', 1770000000)
    assert hm['dev_buying'] is True
    assert hm['dev_selling'] is False
    assert hm['dev_activity']['buy_volume'] == 25.5
    snap = build_snapshot({'symbol':'X','name':'X','dev':{'creator_address':'DEV1'}}, {}, {}, hm, 'sol', 'TOKEN1')
    assert snap['chip_dev_buying'] == 1
    assert snap['chip_dev_selling'] == 0
    assert snap['chip_dev_buy_volume'] == 25.5


if __name__ == '__main__':
    test_dev_reputation_capture()
    test_dev_activity_detection()
    print('DEV REPUTATION TESTS: OK')
