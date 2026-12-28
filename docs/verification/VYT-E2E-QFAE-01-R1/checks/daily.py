"""Independent variance-domain check for the daily SQL rehearsal."""
from statistics import variance, fmean
from math import log, sqrt
from pathlib import Path
import json
import sys

def expected(amend):
    prices=[(98,103,97,100),(99,112,88,105) if amend else (100,110,90,102),
            (104,108,101,107),(106,109,100,101)]
    cc=[log(row[3]/prev[3]) for prev,row in zip(prices,prices[1:])]
    overnight=[log(row[0]/prev[3]) for prev,row in zip(prices,prices[1:])]
    oc=[log(c/o) for o,h,l,c in prices]
    ranges=[log(h/l)**2 for o,h,l,c in prices]
    rs=[log(h/o)*log(h/c)+log(l/o)*log(l/c) for o,h,l,c in prices]
    k=.34/(1.34+4/2)
    return dict(closeToClose=variance(cc),parkinson=fmean(ranges)/(4*log(2)),
                garmanKlass=.5*fmean(ranges)-(2*log(2)-1)*fmean(r*r for r in oc),
                rogersSatchell=fmean(rs),
                yangZhang=variance(overnight)+k*variance(oc[1:])+(1-k)*fmean(rs[1:]))

assert __debug__
rows={}
for line in Path(sys.argv[1]).read_text().splitlines():
    if line.startswith("WINDOW "):
        _,name,data=line.split(' ',2)
        assert name not in rows
        rows[name]=json.loads(data)
assert list(rows)==['original','revised','original-cold']
assert rows['original']==rows['original-cold']
errors=[]
for name,v in rows.items():
    assert v['intradayRealizedVariance'] is None and v['bars']==4 and v['returns']==3
    for field,period in expected(name=='revised').items():
        errors.extend((abs(v[field]['annualVariance']-250*period),
                       abs(v[field]['annualVolatility']-sqrt(250*period))))
    print(name,v['closeToClose']['annualVariance'],v['yangZhang']['annualVariance'])
print(len(errors),'checks, max error',max(errors))
assert max(errors)<1e-12
