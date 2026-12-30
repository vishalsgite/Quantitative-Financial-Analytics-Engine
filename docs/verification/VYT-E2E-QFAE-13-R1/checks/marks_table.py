"""Aggregate independent per-leg checks without treating partial coverage as a pass."""
import csv,sys,re
from pathlib import Path
assert __debug__
root=Path(sys.argv[1])
report=csv.DictReader(Path(sys.argv[2]).open(encoding='utf-8-sig'),delimiter='\t')
def row(*parts):
    print(*parts,sep='\t')
row('episode','requiredChains','eligiblePlanned','eligibleAdditional','price','IV','Greeks','maxPrice','maxIV','maxScaledGreek')
for entry in report:
    name=entry['episode']
    if name=='auditFinal':
        data=(root/'marksauditFinal.log').read_text()
        match=re.search('explicit eligible (\\d+) of 96, contracts (\\d+)',data)
        n,k=map(int,match.groups())
        more=0
    elif entry['inWindow'].isdigit():
        n,more=map(int,[entry['inWindow'],entry['subsequent']])
        k=int(entry['legs'])+int(entry['subsequentLegs'])
        f=root/('marks'+name+'.log')
        if not k or not f.exists():continue
        data=f.read_text()
    else:continue
    if not k:continue
    num={key:int(value) for key,value in re.findall("'(greek|price|IV)': (\\d+)",data)}
    assert num==dict(greek=k*24,price=k*3,IV=k*3),(name,num,k)
    errors=re.search(r' errors \[([^\]]+)\]',data)[1].split(', ')
    assert all(float(x)<tol for x,tol in zip(errors,[1e-6,1e-8,1e-8],strict=True))
    row(name,entry['planned'],n,more,num['price'],num['IV'],num['greek'],*errors)
