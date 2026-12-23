import importlib.util
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]

def load(rel,name):
    spec=importlib.util.spec_from_file_location(name,ROOT/rel); m=importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m

def test_batch_chain_parser():
    m=load('run_gmgn_batch.py','batch')
    assert m.clean_ca('sol|DiuTFs6an7KxRRHijPLPW4rZAuFcEnErFBE58HBApump') == ('sol','DiuTFs6an7KxRRHijPLPW4rZAuFcEnErFBE58HBApump')
    assert m.clean_ca('robinhood|0x'+'1'*40) == ('robinhood','0x'+'1'*40)

def test_canonical_adapter_normalizes_observation():
    from m3m3.ingestion.gmgn.adapter import normalize_gmgn
    snapshot = normalize_gmgn(
        {"info": {"address": "ABC123", "symbol": "TST", "price": {"price": 1.0}}},
        chain="sol",
        observed_at="2026-01-01T00:00:00Z",
    )
    assert snapshot.identity.chain == "sol"
    assert snapshot.identity.address == "ABC123"

def test_ingest_both_chains():
    from m3m3.ingestion.gmgn.ingest import ingest_file as canonical_ingest_file
    from scanner.ingest_gmgn_snapshots import ingest_file
    assert ingest_file is canonical_ingest_file

def test_orchestrator_chain_aware_queue():
    text=(ROOT/'orchestrator_v3_3.py').read_text()
    assert "lower(t.chain) IN ('sol','robinhood')" in text
    assert 'f"{c}|{a}"' in text

def test_orchestrator_select_is_chain_aware():
    m=load('orchestrator_v3_3.py','orch')
    rows=[
        {'chain':'sol','address':'ABC123','token_first_seen':None,'tracking_first_seen':None},
        {'chain':'robinhood','address':'ABC123','token_first_seen':None,'tracking_first_seen':None},
    ]
    chosen=m.select(rows, [('sol','ABC123')], {}, 10, 10)
    assert ('sol','ABC123') in chosen
    assert ('robinhood','ABC123') in chosen
    assert len(chosen)==2
