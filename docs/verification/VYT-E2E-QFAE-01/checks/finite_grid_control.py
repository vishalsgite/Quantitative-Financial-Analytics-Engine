"""Independent three-strike audit. Inputs are quote pairs, never the estimated volatilities."""
import csv
import itertools
import math
import statistics
import sys

import numpy as np
from scipy.optimize import linprog
from scipy.special import ndtr

def bisection(f,k,t,d,p,call=True):
    lo,hi=0.,5.
    sign=1 if call else -1
    for _ in range(90):
        v=(hi+lo)/2
        w=v*math.sqrt(t)
        a=math.log(f/k)/w+w/2
        price=sign*d*(f*ndtr(sign*a)-k*ndtr(sign*(a-w)))
        if price<p:
            lo=v
        else:
            hi=v
    return (lo+hi)/2

def reference_projection(y,A,b):
    # Exhaust all intersections of up to 3 linearly independent active planes.
    ans=None
    for size in range(4):
        for indices in itertools.combinations(range(len(b)),size):
            idx=list(indices)
            if idx and np.linalg.matrix_rank(A[idx])!=size:
                continue
            trial=y.copy()
            if idx:
                trial-=np.linalg.lstsq(A[idx],A[idx]@y-b[idx],rcond=None)[0]
            if (A@trial<=b+2e-9).all():
                loss=float(np.dot(trial-y,trial-y))
                if ans is None or loss<ans[0]:
                    ans=loss,trial
        if ans is not None and ans[0]==0:
            break
    assert ans is not None
    return ans[1]

def calculate(row):
    k=float(row['centerK'])+np.array([-50.,0.,50.])
    t=float(row['days'])/365
    d=math.exp(-.065*t)
    f=float(row['spot'])*math.exp(.053*t)
    h=d*(f-k)
    sides=np.array([[float(row[a+'_'+r+'_'+s]) for r in ('C','P') for s in ('bid','ask')]
                    for a in ('lower','center','upper')])
    cb,ca,pb,pa=sides.T
    lo=np.maximum.reduce([cb,pb+h,0*h,h])
    hi=np.minimum.reduce([ca,pa+h,d*f+0*h])
    slopes=np.diff(np.eye(len(k)),axis=0)/np.diff(k)[:,None]
    A=np.vstack([np.eye(3),-np.eye(3),slopes,-slopes,-np.diff(slopes,axis=0)])
    b=np.r_[hi,-lo,0.,0.,d,d,0.]
    result=linprog(np.zeros(3),A_ub=A,b_ub=b,bounds=(None,None),method="highs")
    assert result.status in (0,2)
    if row['mode']=='stale':
        return ['WITHHELD']
    if not result.success:
        return ['INFEASIBLE']
    x=reference_projection((cb+ca+pb+pa+2*h)/4,A,b)
    w=np.array([bisection(f,j,t,d,c if j>=f else c-hh,j>=f)**2*t for j,c,hh in zip(k,x,h)])
    atm=math.sqrt(np.interp(0,np.log(k/f),w)/t)
    return ['FEASIBLE',*x,atm]

if __name__=='__main__':
    cases=list(csv.DictReader(open(sys.argv[1],encoding='utf-8-sig')))
    errors=[]
    results=[]
    with open(sys.argv[2],'w',newline='') as stream:
        wr=csv.writer(stream)
        wr.writerow(['mode','days','vol','spot','result','left','center','right','atmIv'])
        for row in cases:
            res=calculate(row)
            if row['mode']=='tick':
                errors.append(abs(float(row['vol'])-res[-1])*100)
            assert res[0]==dict(stale='WITHHELD',tick='FEASIBLE',theory='FEASIBLE',
                                outside='INFEASIBLE',bow='INFEASIBLE')[row['mode']]
            results.append(res[0])
            wr.writerow([row[f] for f in ['mode','days','vol','spot']]+res)
    print('LP and active sets',len(cases),'feasible',results.count('FEASIBLE'),'rounded ATM error pp',
          statistics.mean(errors),max(errors))
    original=list(csv.DictReader(open(sys.argv[3],encoding='utf-8-sig')))
    diffs=[]
    for row in original:
        x,k,t,r,q,s,p=map(float,[row[key] for key in ['coordinate','strike','years','rate','yield','sigma','target']])
        f=x if int(row['fixedF']) else x*math.exp((r-q)*t)
        root=bisection(f,k,t,math.exp(-r*t),p,int(row['call']))
        diffs.append(abs(root-float(row['estimated_iv'])))
    print('Bisections',len(diffs),'max absolute difference vs Brent',max(diffs))
    assert len(cases)==500 and len(diffs)==300 and max(diffs)<1e-8
