"""Retain adverse mixed trials. Never convert successful route delivery into financial acceptance."""
from pathlib import Path
import csv, sys, hashlib, re

assert __debug__ and len(sys.argv)>2 and len(sys.argv[2:])%3==0

def failure(name, log, base):
    f=Path(base)/"state/mixed.tsv"
    text=Path(log).read_text(encoding="utf8",errors="replace")
    assert 'java.lang.AssertionError: PREFIX_EVIDENCE_UNAVAILABLE' in text
    assert 'MIXED inventory 60000 journals 201820 stages 60000 complete 60000' in text
    with f.open() as raw:
        records=list(csv.DictReader(raw,delimiter='\t'))
    assert len(records)==60000
    times=[]
    for i,row in enumerate(records):
        assert int(row["offset"])==i
        assert int(row["token"])==[257,513,1026,1282,1538,1794,2050,2306,2562,2818,3074][i%11]
        assert int(row["mask"])==[63,15,63,23,23,23,23,23,23,39,39][i%11]
        sent,done=int(row["offer_ns"]),int(row["validated_ns"])
        assert 1_000_000*i<=sent<=done<=150_000_000_000
        times.append(done)
    published=dict(re.findall(r"^PROOF .*?publication\.committed.*?result=(\w+)\)\]\} count=(\d+)\.0$",text,re.M))
    assert set(published)<={'expired','unavailable','certificate'}
    covered=sum(map(int,published.values()))
    assert covered<=192
    return dict(trial=name,financial_status="FAIL",first_adverse_read="PREFIX_EVIDENCE_UNAVAILABLE",
                journals=len(records),complete_at_60=sum(t<=60_000_000_000 for t in times),
                final_route_s=max(times)/1e9,physical_submitted=192,
                recorded_certificates=published.get('certificate','0' if published else 'unobserved'),
                recorded_expired=published.get('expired','0' if published else 'unobserved'),
                recorded_unavailable=published.get('unavailable','0' if published else 'unobserved'),
                unclassified_by_publication_counter=192-covered,
                coordinates_sha256=hashlib.sha256(f.read_bytes()).hexdigest())

failed=[failure(*sys.argv[i:i+3]) for i in range(2,len(sys.argv),3)]
with Path(sys.argv[1]).open('x',newline='',encoding='utf8') as f:
    w=csv.DictWriter(f,list(failed[0]),delimiter='\t',lineterminator='\n')
    w.writeheader()
    w.writerows(failed)
