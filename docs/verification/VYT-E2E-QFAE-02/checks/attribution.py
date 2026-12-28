"""Differentiate the independent value, including the dividend shift, at 64 digits."""
from itertools import product
import json,sys,subprocess
from pathlib import Path
import mpmath as m

m.mp.dps=64
assert __debug__
cp,out=map(Path,sys.argv[1:])
out.mkdir()
subprocess.run(['javac','-proc:none','@'+str(cp),'-d',out,Path(__file__).with_name('AttributionProbe.java')],check=True)
import os
arg=out/'args'
arg.write_text(cp.read_text().replace('-cp "', '-cp "'+out.resolve().as_posix()+os.pathsep))
docs=iter(subprocess.check_output(['java','@'+str(arg),'AttributionProbe'],text=True).splitlines())
num=m.mpf
phi=lambda x:m.erfc(-x/m.sqrt(2))/2
errors=[]
near=[]
for fixed,sign in product((False,True),(1,-1)):
    def value(x,t,r,q,v):
        a=x*m.exp((-r if fixed else -q)*t)
        b=k*m.exp(-r*t)
        width=v*m.sqrt(t)
        h=m.log(a/b)/width
        return sign*(a*phi(sign*(h+width/2))-b*phi(sign*(h-width/2)))
    k=num(25000)
    for seconds in map(num,('86400','3600','60','1','.001','1e-9')):
        p=value(k,seconds/31536000,num('-.013'),num('.011'),num('.21'))
        actual=num(json.loads(next(docs))['price'])
        near.append(float(abs(actual-p)))
    for r,k in product(map(num,('-.012','.034','.073')),map(num,(24000,24950,25100,26000))):
        a=num(25000),num(21)/365,r,num('.012'),num('.21')
        b=num(25041),num(20)/365,r+num('.002'),num('.014'),num('.224')
        delta=[end-start for start,end in zip(a,b)]
        def effect(*idx):
            return m.diff(value,a,tuple(idx.count(j) for j in range(5)))*m.fprod(delta[j] for j in idx)
        ref=dict(delta=effect(0),theta=effect(1),rho=effect(2),**{'yield':effect(3)},vega=effect(4))
        first=sum(ref.values())
        ref.update(gamma=effect(0,0)/2,vanna=effect(0,4),volga=effect(4,4)/2,charm=effect(0,1))
        second=sum(ref.values())
        ref.update(firstOrder=first,selectedSecondOrder=second)
        doc=json.loads(next(docs))
        actual=doc.pop('components')
        actual.update(doc)
        exact=value(*b)-value(*a)
        ref.update(exactModelChange=exact,approximationResidual=exact-second,
                   frozenVolatilityChange=value(*b[:4],a[-1])-value(*a))
        assert set(actual)==set(ref)
        for key,x in ref.items():
            err=abs(num(actual[key])-x)
            errors.append((float(err),float(err/max(1,abs(x)))))
assert next(docs,None) is None and len(errors)==672 and len(near)==24
print('near prices',len(near),max(near),'attribution fields',len(errors),'max absolute, scaled',*[max(v) for v in zip(*errors)])
assert max(near)<1e-9 and max(e[1] for e in errors)<1e-9
