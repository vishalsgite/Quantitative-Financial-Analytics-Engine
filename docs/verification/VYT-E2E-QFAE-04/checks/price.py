"""Differentiate an independent high precision forward-payoff integral at each committed IV."""
import sys,json
from pathlib import Path
import mpmath as m
m.mp.dps=45
normal=lambda x:m.erfc(-x/m.sqrt(2))/2
worst={}
def compare(name,actual,ref):
    err=abs(actual-ref)
    rel=err/abs(ref) if abs(ref)>m.mpf('1e-10') else 0
    assert err<=m.mpf('2e-9')+m.mpf('3e-11')*abs(ref),(name,actual,ref)
    count,a,r=worst.get(name,(0,0,0))
    worst[name]=count+1,max(err,a),max(rel,r)
for pos in (0,2):
    obj=json.loads((Path(sys.argv[1])/f'committed{pos}.json').read_text(),parse_float=m.mpf)['reconstruction']
    bars={b['id']:b for b in obj['bars']}
    for chain in obj['chains']:
        for leg in chain['options']:
            if leg['iv']['status']!='CONVERGED': continue
            args=leg['input']
            k=leg['strike']
            sign=1 if args['call'] else -1
            spot=bars[chain['spot']]['close']
            def value(s,t,v,r):
                f=s*m.exp((r-m.mpf('.014'))*t)
                b=m.sqrt(t)*v
                z=m.log(f/k)/b-b/2
                return sign*m.exp(-r*t)*(f*normal(sign*(z+b))-k*normal(sign*z))
            vec=[m.mpf(spot),args['time'],leg['iv']['impliedVolatility'],m.mpf('.061')]
            fv=leg['inversionCheck']
            compare('price',fv['price'],value(*vec))
            for name,order in dict(delta=(1,0,0,0),gamma=(2,0,0,0),theta=(0,1,0,0),vega=(0,0,1,0),
                                    rho=(0,0,0,1),vanna=(1,0,1,0),volga=(0,0,2,0),charm=(1,1,0,0)).items():
                expected=m.diff(value,vec,order)*(-1 if order[1] else 1)
                compare(name,fv['greeks'][name],expected)
assert worst['price'][0]==84
for key,(n,a,r) in worst.items(): print(key,n,'abs %.5g rel %.5g'%(a,r))
