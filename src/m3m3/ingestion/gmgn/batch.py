"""Canonical GMGN batch validator.

Replaces the historical root batch subprocess wrapper while preserving its
useful CA queue, Solana/Robinhood, JSON/CSV and temporal validation contract.
No trading and no implicit database writes are performed here.
"""
from __future__ import annotations

import argparse
import csv
import json
import re
from datetime import datetime
from pathlib import Path

from m3m3.core.config import RAW_DIR
from m3m3.ingestion.gmgn.adapter import GMGNAdapter
from m3m3.ingestion.gmgn.client import GMGNClient
from m3m3.risk import assess
from m3m3.signals import decision_for
from m3m3.temporal import apply_temporal_decision, build_temporal

ROOT=Path(__file__).resolve().parents[4]
OUTDIR=RAW_DIR/"gmgn_adapter"
DEFAULT_INPUTS=(ROOT/"data"/"gmgn_batch.txt",ROOT/"data"/"raw"/"gmgn_batch.txt")
SOL_CA_RE=re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")
CSV_FIELDS=["chain","ca","returncode","symbol","name","market_cap","liquidity","holders","risk_score","quality_score","candidate_score","opportunity","status","risk_level","hard_reject","confidence","flow_score","momentum_score","wallet_score","creator_score","security_score","distribution","temporal_score","temporal_state","temporal_flags","temporal_available","temporal_source","temporal_snapshot_count","positive_factors","negative_factors","reject_reasons","json_file","error"]

def clean_ca(value):
    value=str(value).strip().strip('"').strip("'").rstrip(",")
    if not value or value.startswith("#"):return None
    value=value.split("#",1)[0].strip();chain="sol"
    if "|" in value:chain,value=value.split("|",1);chain,value=chain.strip().lower(),value.strip()
    if chain not in {"sol","robinhood"}:return None
    if SOL_CA_RE.fullmatch(value) or (chain=="robinhood" and value.startswith("0x") and len(value)==42):return chain,value
    return None

def load_cas(args):
    values=[]
    if args:
        for raw in args:
            path=Path(raw);values.extend(path.read_text(encoding="utf-8-sig").splitlines() if path.is_file() else [raw])
    else:
        path=next((p for p in DEFAULT_INPUTS if p.exists()),None)
        if path is None:raise SystemExit("No se han encontrado CAs. Crea data\\gmgn_batch.txt con una CA por línea.")
        values.extend(path.read_text(encoding="utf-8-sig").splitlines())
    result=[];seen=set()
    for value in values:
        item=clean_ca(value)
        if item and item not in seen:seen.add(item);result.append(item)
    if not result:raise SystemExit("No se han encontrado CAs válidas.")
    return result

def _num(value,default=None):
    try:return float(value)
    except(TypeError,ValueError):return default

def _int(value,default=0):
    try:return int(float(value))
    except(TypeError,ValueError):return default

def _list_text(value):
    if isinstance(value,(list,tuple)):return ", ".join(map(str,value))
    return "" if value is None else str(value)

def _flat_snapshot(snapshot):
    return {"normalized":{"identity":{"chain":snapshot.identity.chain,"address":snapshot.identity.address,"symbol":snapshot.identity.symbol,"name":snapshot.identity.name},"market":snapshot.market,"flow":snapshot.flow,"wallets":snapshot.wallets,"creator":snapshot.creator,"security":snapshot.security},"derived":snapshot.derived,"raw":snapshot.raw,"timestamp":snapshot.observed_at}

def _result_row(chain,ca,snapshot,risk,decision,temporal,rc=0,error=""):
    c=decision.get("component_scores") or {};row={f:"" for f in CSV_FIELDS};row.update({"chain":chain,"ca":ca,"returncode":rc,"symbol":snapshot.identity.symbol or "","name":snapshot.identity.name or "","market_cap":_num(snapshot.market.get("market_cap")),"liquidity":_num(snapshot.market.get("liquidity")),"holders":snapshot.market.get("holder_count"),"risk_score":decision.get("risk_score"),"quality_score":decision.get("quality_score"),"candidate_score":decision.get("candidate_score"),"opportunity":decision.get("opportunity_score"),"status":decision.get("status",""),"risk_level":(risk.metadata or {}).get("risk_level",""),"hard_reject":decision.get("hard_reject"),"confidence":decision.get("confidence",""),"flow_score":c.get("flow"),"momentum_score":c.get("momentum"),"wallet_score":c.get("wallet"),"creator_score":c.get("creator"),"security_score":c.get("security"),"distribution":c.get("distribution"),"temporal_score":temporal.get("temporal_score") if temporal.get("available") else None,"temporal_state":temporal.get("state",""),"temporal_flags":_list_text(temporal.get("flags")),"temporal_available":bool(temporal.get("available")),"temporal_source":temporal.get("temporal_source") or "","temporal_snapshot_count":temporal.get("snapshot_count",0),"positive_factors":_list_text(decision.get("positive_factors")),"negative_factors":_list_text(decision.get("negative_factors")),"reject_reasons":_list_text(decision.get("reject_reasons") or risk.reject_reasons),"error":error});return row

def validate_one(chain,ca,*,client,adapter,previous=None):
    response=client.run(["token","info","--chain",chain,"--address",ca,"--raw"])
    if response.returncode!=0:
        row={f:"" for f in CSV_FIELDS};row.update({"chain":chain,"ca":ca,"returncode":response.returncode,"status":"ERROR","error":response.stderr.strip() or "GMGN request failed"});return row,{"error":row["error"]}
    snapshot=adapter.normalize(response.payload,chain=chain,observed_at=datetime.now().isoformat(timespec="seconds"));observation=_flat_snapshot(snapshot)
    risk=assess(observation["normalized"],observation["derived"]);observation["risk_quality"]={"risk_score":risk.risk_score,"quality_score":risk.quality_score,"hard_reject":risk.hard_reject,"reject_reasons":list(risk.reject_reasons)}
    decision=decision_for(observation);temporal=build_temporal(observation,previous,address=ca);observation["decision"]=decision;observation["temporal"]=temporal;decision=apply_temporal_decision(observation);observation["decision"]=decision
    return _result_row(chain,ca,snapshot,risk,decision,temporal),observation

def write_raw_observation(chain,ca,observation,*,output_dir=OUTDIR):
    output_dir.mkdir(parents=True,exist_ok=True);path=output_dir/f"{chain}_{ca}.json";path.write_text(json.dumps(observation,indent=2,ensure_ascii=False,default=str),encoding="utf-8");return path

def write_outputs(rows,*,output_dir=OUTDIR):
    output_dir.mkdir(parents=True,exist_ok=True);stamp=datetime.now().strftime("%Y%m%d_%H%M%S_%f");json_path=output_dir/f"batch_validation_{stamp}.json";csv_path=output_dir/f"batch_validation_{stamp}.csv"
    json_path.write_text(json.dumps({"timestamp":datetime.now().isoformat(timespec="seconds"),"version":"canonical-batch-v1.3","results":rows},indent=2,ensure_ascii=False,default=str),encoding="utf-8")
    with csv_path.open("w",newline="",encoding="utf-8") as handle:
        writer=csv.DictWriter(handle,fieldnames=CSV_FIELDS);writer.writeheader();writer.writerows(rows)
    return json_path,csv_path

def print_table(rows):
    print("\n"+"="*122);print("M3M3 TRENCHER - CANONICAL GMGN BATCH VALIDATOR");print("="*122);print(f"{'SYMBOL':<14} {'STATUS':<24} {'SCORE':>7} {'RISK':>7} {'QUAL':>7} {'TEMP':>7} {'MC':>11} {'LIQ':>11} {'HOLD':>7}");print("-"*122)
    for r in rows:
        fmt=lambda x,d:"-" if x in (None,"") else f"{float(x):.{d}f}";hold="-" if r.get("holders") in (None,"") else f"{_int(r['holders']):,}";mc="-" if r.get("market_cap") in (None,"") else f"{_num(r['market_cap']):,.0f}";liq="-" if r.get("liquidity") in (None,"") else f"{_num(r['liquidity']):,.0f}"
        print(f"{str(r.get('symbol') or '?')[:14]:<14} {str(r.get('status') or 'ERROR')[:24]:<24} {fmt(r.get('candidate_score'),2):>7} {fmt(r.get('risk_score'),1):>7} {fmt(r.get('quality_score'),1):>7} {fmt(r.get('temporal_score'),1):>7} {mc:>11} {liq:>11} {hold:>7}")

def main(argv=None):
    parser=argparse.ArgumentParser(description="M3M3 GMGN canonical batch validator");parser.add_argument("inputs",nargs="*",help="CAs o archivos con una CA por línea");parser.add_argument("--output-dir",default=str(OUTDIR));args=parser.parse_args(argv);cas=load_cas(args.inputs);client,adapter=GMGNClient(),GMGNAdapter();rows=[];previous_by_key={}
    print("="*108);print("M3M3 TRENCHER - CANONICAL GMGN BATCH VALIDATOR");print("="*108);print(f"CAs: {len(cas)}")
    for index,(chain,ca) in enumerate(cas,1):
        print(f"[{index}/{len(cas)}] {chain} | {ca}")
        try:
            row,observation=validate_one(chain,ca,client=client,adapter=adapter,previous=previous_by_key.get(f"{chain}|{ca}"));
            if "error" not in observation:
                previous_by_key[f"{chain}|{ca}"]=observation;row["json_file"]=str(write_raw_observation(chain,ca,observation,output_dir=Path(args.output_dir)))
            rows.append(row);print(f"  {row.get('status','ERROR')} | {row.get('symbol') or '?'} | score={row.get('candidate_score','-')}")
        except Exception as exc:
            row={f:"" for f in CSV_FIELDS};row.update({"chain":chain,"ca":ca,"returncode":1,"status":"ERROR","error":str(exc)});rows.append(row);print(f"  ERROR | {exc}")
    json_path,csv_path=write_outputs(rows,output_dir=Path(args.output_dir));print_table(rows);print(f"JSON: {json_path}");print(f"CSV : {csv_path}");return 0 if all(r.get("returncode")==0 for r in rows) else 1

if __name__=="__main__":raise SystemExit(main())
