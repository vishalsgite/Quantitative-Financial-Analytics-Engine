"""Collect the mixed numerical assertions after all four independent readers exited successfully."""
import ast
import re
import csv
import math
import sys
from pathlib import Path
assert __debug__ and len(sys.argv)>2 and len(sys.argv[2:])%5==0

def summarize(name,route,series,marks,cold):
    def match(file,pattern):
        text=Path(file).read_text(encoding='utf8')
        assert 'Traceback' not in text and 'Exception in thread' not in text
        found=re.search(pattern,text)
        assert found, (file,pattern)
        return found.groups()
    minimum,maximum,digest=match(route,r'shards 65455 stages 201820 complete by 60 s \d+ offer bins (\d+) (\d+) ledger SHA-256 ([0-9a-f]{64})')
    counters,=match(series,r'chain checks Counter\((\{.+\})\)')
    assert ast.literal_eval(counters)=={'OI change':376,'attribution':376,'increment':304,'basis':96,'volume PCR':76,'reset':72}
    rank,=match(series,r"IV comparisons Counter\(\{'AVAILABLE': 344, 'INSUFFICIENT_HISTORY': 40\}\) max absolute rank error (\S+)")
    marks,errors,youngest,oldest=match(marks,r'checks Counter\((\{.+\})\) errors (\[.+\]) market to calculated seconds (\S+) (\S+)')
    assert ast.literal_eval(marks)=={'greek':9216,'price':1152,'IV':1152}
    price,iv,greek=ast.literal_eval(errors)
    assert 0<=price<1e-6 and 0<=iv<1e-8 and 0<=greek<1e-8
    assert 0<=float(youngest)<=float(oldest)<=58 and math.isfinite(float(rank))
    match(cold,r'COLD 96 chains and 384 contracts, two scopes, eight IV histories')
    return dict(trial=name,coordinates_sha256=digest,offer_min_hz=minimum,offer_max_hz=maximum,
                valuations=1152,greeks=9216,premium_max_abs_inr=price,iv_max_abs=iv,
                greek_max_scaled=greek,max_rank_error=rank,cold_chains=96,cold_contracts=384,
                rank_available=344,insufficient_history=40,**ast.literal_eval(counters))

rows=[summarize(*sys.argv[i:i+5]) for i in range(2,len(sys.argv),5)]
with Path(sys.argv[1]).open("x",encoding="utf8",newline="") as out:
    w=csv.DictWriter(out,rows[0],delimiter="\t",lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
