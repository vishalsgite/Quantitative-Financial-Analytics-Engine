"""Independent mixed observation ledger and per-stage terminal check."""
import csv,hashlib,sys,re
from collections import Counter
from pathlib import Path
assert __debug__
assert len(sys.argv)==3 or sys.argv[3:]==['certified']
log,work=map(Path,sys.argv[1:3])
certified=len(sys.argv)==4
data=work/'state/mixed.tsv'
tokens=[257,513,1026,1282,1538,1794,2050,2306,2562,2818,3074]
with data.open() as f:
    rows=list(csv.DictReader(f,delimiter='\t'))
assert len(rows)==60000
submitted=[]
done=[]
for i,item in enumerate(rows):
    assert int(item['offset'])==i and int(item['token'])==tokens[i%11]
    # journal, ingress, router, optional context and one or both expiries.
    channels=7
    if tokens[i%11]==513:channels|=8
    elif i%11<3:channels|=8+16+32
    elif tokens[i%11] in (2818,3074):channels|=32
    else:channels|=16
    assert int(item['mask'])==channels
    s,t=int(item['offer_ns']),int(item['validated_ns'])
    assert i*1_000_000<=s<=t<=150_000_000_000
    submitted.append(s)
    done.append(t)
assert submitted==sorted(submitted)
latency=sorted(t-s for s,t in zip(submitted,done))
h=Counter(t//1_000_000_000 for t in submitted)
s=log.read_text(encoding='utf8',errors='replace')
assert s.count('MIXED BROKER 60000 inputs, 192 requests, 96 terminals, evaluated=96 refused=0 positions=384')==1
assert s.count('PROJECTED chain=96 contracts=384 linked=384 eligible='+('480' if certified else '0'))==1
c=Counter(int(r['mask']) for r in rows)
stages=sum((k.bit_count()-1)*v for k,v in c.items())
checked=sum(t<=60_000_000_000 for t in done)
assert f'MIXED 60000 journals progress={stages} at60={checked} ' in s
assert re.search('latencyNs=([0-9,]+)',s)[1]==','.join(str(latency[n-1]) for n in [30000,57000,59400,59940,60000])
print('all committed',c,'shards',2*c[63]+c[23]+c[39],'stages',stages,'complete by 60 s',checked,'offer bins',
      min(h[i] for i in range(60)),max(h[i] for i in range(60)),'ledger SHA-256',hashlib.sha256(data.read_bytes()).hexdigest())
