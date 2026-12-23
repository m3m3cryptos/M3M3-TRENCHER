#!/usr/bin/env python3
"""M3M3 TRENCHER - ORCHESTRATOR V3.3.17.

The orchestrator owns scheduling, queue selection, state and failure policy.
Domain implementations are invoked through canonical package boundaries.
Trading remains disabled.
"""
from __future__ import annotations

import argparse
import json
import signal
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

ROOT=Path(__file__).resolve().parent; DATA=ROOT/"data"; RAW=DATA/"raw"/"gmgn_adapter"; DB=DATA/"trenches.db"
BATCH_TARGET="m3m3.ingestion.gmgn.batch"; STATE=DATA/"orchestrator_v3_3_state.json"; DYNAMIC=DATA/"gmgn_batch_v3_3_dynamic.txt"
DISCOVERY_TARGET="m3m3.ingestion.gmgn"; INGEST_TARGET="m3m3.ingestion.gmgn.ingest"; DATASET_TARGET="m3m3.ml.dataset.builder"; OUTCOME_TARGET="m3m3.evaluation.validator"; LABEL_TARGET="m3m3.ml.labels"; TRAIN_TARGET="m3m3.ml.training"; RANK_TARGET="m3m3.ml.inference"; STOP=False

def now(): return datetime.now().isoformat(timespec="seconds")
def stop(sig,frame):
    global STOP; STOP=True; print("\n[V3.3.17] Stop requested. Finishing current step...")
def run(label,target,args=None,module=False):
    cmd=[sys.executable,"-m",target] if module else [sys.executable,str(target)]; cmd+=args or []; print("\n"+"="*110); print(f"[{now()}] {label}"); print("="*110)
    try: proc=subprocess.run(cmd,cwd=ROOT)
    except KeyboardInterrupt: return 130
    except Exception as exc: print("[ERROR]",exc); return 1
    print(f"[{label}] exit={proc.returncode}"); return proc.returncode

def load_state():
    defaults={"version":5,"cycles":0,"last_sample":{},"priority":{},"failure_count":{},"last_failure":{},"cooldown_until":{},"last_error":{},"priority_intervals":{"NEW":60,"STRONG_CANDIDATE":60,"CANDIDATE":120,"WATCH":300,"REJECT":1800},"last_ingest_mtime":None}
    if not STATE.exists(): return defaults
    try:
        state=json.loads(STATE.read_text(encoding="utf-8")); [state.setdefault(k,v) for k,v in defaults.items()]; return state
    except Exception: return defaults

def save(state):
    STATE.parent.mkdir(parents=True,exist_ok=True); tmp=STATE.with_suffix(".tmp"); tmp.write_text(json.dumps(state,indent=2,ensure_ascii=False),encoding="utf-8"); tmp.replace(STATE)
def clean_ca(value):
    value=value.strip().strip('"').strip("'").rstrip(",").split("#",1)[0].strip(); chain="sol"
    if "|" in value: chain,value=value.split("|",1); chain,value=chain.strip().lower(),value.strip()
    alphabet="123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    if chain=="robinhood" and value.startswith("0x") and len(value)==42:return chain,value
    if chain=="sol" and 32<=len(value)<=44 and all(c in alphabet for c in value):return chain,value
    return None
def seeds():
    for path in (DATA/"gmgn_batch.txt",DATA/"raw"/"gmgn_batch.txt"):
        if path.exists():
            out=[]; seen=set()
            for value in path.read_text(encoding="utf-8-sig").splitlines():
                ca=clean_ca(value)
                if ca and ca not in seen: seen.add(ca); out.append(ca)
            return out
    return []
def db_rows():
    if not DB.exists():return []
    conn=sqlite3.connect(DB); conn.row_factory=sqlite3.Row
    try:return [dict(r) for r in conn.execute("SELECT t.address,t.symbol,t.name,t.chain,t.first_seen token_first_seen,tt.first_seen tracking_first_seen,tt.status FROM tracked_tokens tt JOIN tokens t ON t.id=tt.token_id WHERE tt.status='TRACKING' AND lower(t.chain) IN ('sol','robinhood') AND t.address IS NOT NULL ORDER BY tt.first_seen DESC").fetchall()]
    finally:conn.close()
def dt(value):
    try:return datetime.fromisoformat(str(value)) if value else None
    except(TypeError,ValueError):return None
def age(row):
    value=dt(row.get("token_first_seen") or row.get("tracking_first_seen")); return 999999 if value is None else max(0,(datetime.now()-value).total_seconds()/60)
def priority_interval(priority,state):
    defaults={"NEW":60,"STRONG_CANDIDATE":60,"CANDIDATE":120,"WATCH":300,"REJECT":1800}; priority=str(priority or "NEW").upper()
    try:return max(1,int(state.get("priority_intervals",{}).get(priority,defaults.get(priority,300))))
    except(TypeError,ValueError):return defaults.get(priority,300)
def token_priority(row,state):return str(state.get("priority",{}).get(f"{str(row.get('chain') or 'sol').lower()}|{row['address']}","NEW")).upper()
def in_cooldown(key,state):
    try:return bool(state.get("cooldown_until",{}).get(key)) and datetime.now()<datetime.fromisoformat(str(state["cooldown_until"][key]))
    except(TypeError,ValueError):return False
def due(row,state):
    key=f"{str(row.get('chain') or 'sol').lower()}|{row['address']}"
    if in_cooldown(key,state):return False
    last=dt(state.get("last_sample",{}).get(key)); return last is None or (datetime.now()-last).total_seconds()>=priority_interval(token_priority(row,state),state)
def failure_backoff_seconds(failures,base=60,cap=3600):
    try:count=max(1,int(failures))
    except(TypeError,ValueError):count=1
    return min(cap,base*(2**min(count-1,6)))
def priority_rank(priority):return {"NEW":0,"STRONG_CANDIDATE":1,"CANDIDATE":2,"WATCH":3,"REJECT":4}.get(priority,3)
def select(rows,seed,state,max_new,max_total):
    chosen=[]; seen=set()
    for chain,address in seed:
        key=f"{chain}|{address}"; last=dt(state.get("last_sample",{}).get(key))
        if key not in seen and len(chosen)<max_total and not in_cooldown(key,state) and (last is None or (datetime.now()-last).total_seconds()>=priority_interval(state.get("priority",{}).get(key,"NEW"),state)):chosen.append((chain,address));seen.add(key)
    candidates=[]
    for row in rows:
        address=row["address"]; chain=str(row.get("chain") or "sol").lower(); key=f"{chain}|{address}"
        if not address or key in seen or not due(row,state):continue
        last=dt(state.get("last_sample",{}).get(key)); candidates.append((priority_rank(token_priority(row,state)),0 if last is None else 1,age(row),last.timestamp() if last else 0,row))
    candidates.sort(key=lambda x:(x[0],x[1],x[2],x[3]))
    for *_,row in candidates[:min(max_new,max(0,max_total-len(chosen)))]:chosen.append((str(row.get("chain") or "sol").lower(),row["address"]))
    return chosen[:max_total]
def write_batch(cas):
    DYNAMIC.parent.mkdir(parents=True,exist_ok=True); tmp=DYNAMIC.with_suffix(".tmp"); tmp.write_text("# Auto-generated by orchestrator_v3_3.py\n"+"\n".join(f"{c}|{a}" for c,a in cas)+"\n",encoding="utf-8"); tmp.replace(DYNAMIC)
def raw_count():return len([*RAW.glob("sol_*.json"),*RAW.glob("robinhood_*.json")]) if RAW.exists() else 0
def latest_raw_mtime():
    files=[*RAW.glob("sol_*.json"),*RAW.glob("robinhood_*.json")] if RAW.exists() else []; return max((p.stat().st_mtime for p in files),default=0.0)
def snapshot_count():
    if not DB.exists():return 0
    conn=sqlite3.connect(DB)
    try:return int(conn.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0])
    except sqlite3.Error:return 0
    finally:conn.close()
def update_manifest_state(state,args):
    manifests=sorted(RAW.glob("batch_validation_*.json"),key=lambda p:p.stat().st_mtime,reverse=True)
    if not manifests:return
    try:payload=json.loads(manifests[0].read_text(encoding="utf-8"))
    except Exception as exc:print(f"[WARN] Could not read adapter manifest: {exc}");return
    for item in payload.get("results",[]):
        key=f"{str(item.get('chain','sol')).lower()}|{item.get('ca')}"
        if item.get("returncode")==0:
            state.setdefault("last_sample",{})[key]=now(); state.setdefault("failure_count",{})[key]=0; state.setdefault("last_failure",{}).pop(key,None); state.setdefault("cooldown_until",{}).pop(key,None); state.setdefault("last_error",{}).pop(key,None)
            classification=str(item.get("classification") or item.get("status") or item.get("decision") or "WATCH").upper(); state.setdefault("priority",{})[key]=classification if classification in {"NEW","STRONG_CANDIDATE","CANDIDATE","WATCH","REJECT"} else "WATCH"
        else:
            failures=int(state.setdefault("failure_count",{}).get(key,0) or 0)+1; state["failure_count"][key]=failures; state.setdefault("last_failure",{})[key]=now(); state.setdefault("last_error",{})[key]=str(item.get("error") or f"adapter_returncode_{item.get('returncode')}")[:500]; cooldown=failure_backoff_seconds(failures,args.failure_backoff_base,args.failure_backoff_max); state.setdefault("cooldown_until",{})[key]=(datetime.now()+timedelta(seconds=cooldown)).isoformat(timespec="seconds"); state.setdefault("priority",{}).setdefault(key,"NEW")

def main(argv=None):
    parser=argparse.ArgumentParser(); parser.add_argument("--interval",type=int,default=300); parser.add_argument("--max-new",type=int,default=25); parser.add_argument("--max-total-cas",type=int,default=50); parser.add_argument("--train-every",type=int,default=12); parser.add_argument("--strong-interval",type=int,default=60); parser.add_argument("--candidate-interval",type=int,default=120); parser.add_argument("--watch-interval",type=int,default=300); parser.add_argument("--reject-interval",type=int,default=1800); parser.add_argument("--failure-backoff-base",type=int,default=60); parser.add_argument("--failure-backoff-max",type=int,default=3600); parser.add_argument("--once",action="store_true"); parser.add_argument("--skip-discovery",action="store_true"); parser.add_argument("--skip-training",action="store_true"); parser.add_argument("--dry-run",action="store_true"); args=parser.parse_args(argv)
    if args.interval<30 or args.max_new<0 or args.max_total_cas<1 or args.train_every<1:parser.error("invalid interval/budget/training settings")
    RAW.mkdir(parents=True,exist_ok=True); signal.signal(signal.SIGINT,stop)
    if hasattr(signal,"SIGTERM"):signal.signal(signal.SIGTERM,stop)
    state=load_state(); state["priority_intervals"]={"NEW":args.strong_interval,"STRONG_CANDIDATE":args.strong_interval,"CANDIDATE":args.candidate_interval,"WATCH":args.watch_interval,"REJECT":args.reject_interval}; seed=seeds(); cycle=int(state.get("cycles",0)); print("="*110);print("M3M3 TRENCHER - ORCHESTRATOR V3.3.17 | CANONICAL STAGE BOUNDARIES");print("="*110)
    while not STOP:
        cycle+=1; before_raw,before_sql=raw_count(),snapshot_count(); print(f"\n# V3.3.17 CYCLE {cycle} | {now()}"); discovery_rc=0
        if not args.skip_discovery and not STOP:discovery_rc=run("1/8 GMGN DISCOVERY",DISCOVERY_TARGET,module=True)
        if discovery_rc!=0:print("[WARN] Discovery failed. Continuing with existing TRACKING queue, but recording degraded discovery.")
        rows=db_rows();cas=select(rows,seed,state,args.max_new,args.max_total_cas);write_batch(cas);print(f"[QUEUE] TRACKING={len(rows)} | adapter queue={len(cas)}")
        if args.dry_run:state.update(cycles=cycle,last_cycle=now(),last_queue=cas,last_tracking_tokens=len(rows),last_raw_count=raw_count(),last_sql_snapshot_count=snapshot_count());save(state);break
        batch_rc=run("2/8 GMGN CANONICAL BATCH",BATCH_TARGET,[str(DYNAMIC)],module=True) if cas and not STOP else 0;update_manifest_state(state,args);after_raw=raw_count();print(f"[RAW] +{max(0,after_raw-before_raw)} snapshots | total={after_raw}")
        if STOP:break
        ingest_args=["--raw-dir",str(RAW)];
        if state.get("last_ingest_mtime"):ingest_args += ["--since",datetime.fromtimestamp(float(state["last_ingest_mtime"])).isoformat()]
        ingest_rc=run("3/8 INGEST RAW -> SQLITE",INGEST_TARGET,ingest_args,module=True);after_sql=snapshot_count();sql_delta=after_sql-before_sql;print(f"[SQLITE] snapshots before={before_sql} after={after_sql} delta={sql_delta}");state["last_ingest_mtime"]=latest_raw_mtime()
        if ingest_rc!=0:
            print("[CRITICAL] INGEST FAILED. Downstream stages 4-8 SKIPPED to prevent stale-data processing.");state.update(cycles=cycle,last_cycle=now(),last_queue=cas,last_tracking_tokens=len(rows),last_snapshot_count=after_raw,last_sql_snapshot_count=after_sql,last_sql_snapshot_delta=sql_delta,last_batch_exit=batch_rc,last_discovery_exit=discovery_rc,last_ingest_exit=ingest_rc,last_downstream_status="SKIPPED");save(state)
            if args.once:break
            time.sleep(args.interval);continue
        outcome_rc=run("4/8 OUTCOME VALIDATOR",OUTCOME_TARGET,module=True);dataset_rc=run("5/8 DATASET BUILDER",DATASET_TARGET,module=True)
        if dataset_rc!=0:print("[CRITICAL] DATASET BUILD FAILED. Labels/training/ranking skipped.");downstream="SKIPPED_AFTER_DATASET_FAILURE";label_rc=train_rc=rank_rc=1
        else:
            label_rc=run("6/8 LABEL BUILDER",LABEL_TARGET,module=True)
            if label_rc!=0:print("[CRITICAL] LABEL BUILD FAILED. Training/ranking skipped.");downstream="SKIPPED_AFTER_LABEL_FAILURE";train_rc=rank_rc=1
            else:
                train_rc=0 if args.skip_training else run("7/8 MODEL TRAINING",TRAIN_TARGET,module=True)
                if train_rc!=0:print("[CRITICAL] TRAINING FAILED. Ranking skipped.");downstream="SKIPPED_AFTER_TRAINING_FAILURE";rank_rc=1
                else:rank_rc=run("8/8 ML RANKING",RANK_TARGET,module=True);downstream="COMPLETED" if rank_rc==0 else "RANKING_FAILED"
        state.update(cycles=cycle,last_cycle=now(),last_queue=cas,last_tracking_tokens=len(rows),last_snapshot_count=after_raw,last_sql_snapshot_count=after_sql,last_sql_snapshot_delta=sql_delta,last_batch_exit=batch_rc,last_discovery_exit=discovery_rc,last_ingest_exit=ingest_rc,last_outcome_exit=outcome_rc,last_dataset_exit=dataset_rc,last_label_exit=label_rc,last_train_exit=train_rc,last_rank_exit=rank_rc,last_downstream_status=downstream);save(state)
        if args.once or STOP:break
        time.sleep(args.interval)
    print(f"\n[V3.3.17] stopped at cycle={cycle}");return 0

if __name__=="__main__":raise SystemExit(main())
