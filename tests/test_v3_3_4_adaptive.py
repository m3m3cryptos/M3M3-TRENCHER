import importlib.util
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('orch', ROOT / 'orchestrator_v3_3.py')
orch = importlib.util.module_from_spec(spec)
spec.loader.exec_module(orch)


def test_priority_intervals_and_ordering():
    now = datetime.now()
    state = {
        'last_sample': {},
        'priority': {
            'sol|A': 'REJECT',
            'sol|B': 'STRONG_CANDIDATE',
            'sol|C': 'CANDIDATE',
            'sol|D': 'WATCH',
        },
        'priority_intervals': {
            'NEW': 60, 'STRONG_CANDIDATE': 60, 'CANDIDATE': 120,
            'WATCH': 300, 'REJECT': 1800,
        },
    }
    rows = [
        {'address': x, 'chain': 'sol', 'token_first_seen': (now - timedelta(days=1)).isoformat(),
         'tracking_first_seen': None, 'status': 'TRACKING'} for x in 'ABCD'
    ]
    state['last_sample'] = {
        'sol|A': (now - timedelta(seconds=1801)).isoformat(),
        'sol|B': (now - timedelta(seconds=61)).isoformat(),
        'sol|C': (now - timedelta(seconds=121)).isoformat(),
        'sol|D': (now - timedelta(seconds=301)).isoformat(),
    }
    selected = orch.select(rows, [], state, max_new=10, max_total=10)
    assert selected == [('sol', 'B'), ('sol', 'C'), ('sol', 'D'), ('sol', 'A')]
    assert orch.priority_interval('STRONG_CANDIDATE', state) == 60
    assert orch.priority_interval('CANDIDATE', state) == 120
    assert orch.priority_interval('WATCH', state) == 300
    assert orch.priority_interval('REJECT', state) == 1800


def test_chain_address_identity_is_preserved():
    state = {'last_sample': {}, 'priority': {}, 'priority_intervals': {'NEW': 60}}
    rows = [
        {'address': 'SAME', 'chain': 'sol', 'token_first_seen': datetime.now().isoformat(), 'tracking_first_seen': None, 'status': 'TRACKING'},
        {'address': 'SAME', 'chain': 'robinhood', 'token_first_seen': datetime.now().isoformat(), 'tracking_first_seen': None, 'status': 'TRACKING'},
    ]
    selected = orch.select(rows, [], state, max_new=10, max_total=10)
    assert {tuple(x) for x in selected} == {('sol', 'SAME'), ('robinhood', 'SAME')}

def test_robinhood_and_sol_same_address_are_distinct():
    state = {'last_sample': {}, 'priority': {}, 'priority_intervals': {'NEW': 60}}
    rows = [
        {'address': 'SAME', 'chain': 'sol', 'token_first_seen': datetime.now().isoformat(), 'tracking_first_seen': None, 'status': 'TRACKING'},
        {'address': 'SAME', 'chain': 'robinhood', 'token_first_seen': datetime.now().isoformat(), 'tracking_first_seen': None, 'status': 'TRACKING'},
    ]
    selected = orch.select(rows, [], state, max_new=10, max_total=10)
    assert ('sol', 'SAME') in selected and ('robinhood', 'SAME') in selected

def test_failed_token_enters_cooldown():
    now = datetime.now()
    state = {
        'last_sample': {}, 'priority': {'sol|A': 'CANDIDATE'},
        'priority_intervals': {'NEW': 60, 'CANDIDATE': 120},
        'cooldown_until': {'sol|A': (now + timedelta(seconds=300)).isoformat()},
    }
    rows = [
        {'address': 'A', 'chain': 'sol', 'token_first_seen': (now - timedelta(days=1)).isoformat(), 'tracking_first_seen': None, 'status': 'TRACKING'},
        {'address': 'B', 'chain': 'sol', 'token_first_seen': (now - timedelta(days=1)).isoformat(), 'tracking_first_seen': None, 'status': 'TRACKING'},
    ]
    selected = orch.select(rows, [], state, max_new=10, max_total=10)
    assert ('sol', 'A') not in selected
    assert ('sol', 'B') in selected


def test_failure_backoff_is_bounded():
    assert orch.failure_backoff_seconds(1) == 60
    assert orch.failure_backoff_seconds(2) == 120
    assert orch.failure_backoff_seconds(3) == 240
    assert orch.failure_backoff_seconds(20) == 3600
