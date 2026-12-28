"""Independent constrained optimum on uneven, asymmetric, term-varying quote grids."""
from pathlib import Path
from itertools import product
import subprocess as sp
import sys
import numpy as np
from scipy.special import ndtr
from scipy.optimize import linprog, minimize

assert __debug__
work=Path(sys.argv[1]).resolve()
work.mkdir()
cp=Path(sys.argv[2]).resolve(strict=True)
sp.run(['javac','-proc:none','@'+str(cp),'-d',work,Path(__file__).with_name("ProjectionWitness.java")],check=True)
cases=[]
inputs=[]
rng=np.random.default_rng(4021)
for days,r,q,scale in product([.005,1,4,17,42],[-.01,.035,.075],[0,.014],[1,4]):
    t=days/365
    d=np.exp(-r*t)
    f=25000*np.exp((r-q)*t)
    k=np.array([24750.,24915.,24960.,25005.,25070.,25250.,25500.])
    a=(.159 + 9*np.log(k/f)**2-.27*np.log(k/f))*np.sqrt(t)
    x=np.log(f/k)/a+a/2
    c=d*(f*ndtr(x)-k*ndtr(x-a))
    h=d*(f-k)
    p=c-h
    def band(v):
        b=np.maximum(0,.05*np.floor(v/.05)-rng.integers(0,8,size=len(k))*.05*scale)
        u=.05*np.ceil(v/.05)+rng.integers(1,12,size=len(k))*.05*scale
        return b,u
    cb,ca=band(c)
    pb,pa=band(p)
    for change in [0,5]:
        lo=np.maximum.reduce([cb,pb+h,np.zeros_like(k),h])
        hi=np.minimum.reduce([ca,pa+h,np.full_like(k,d*f)])
        target=(cb+ca+pb+pa+2*h)/4
        if change:
            lo[3]=hi[3]+change
        diff=np.diff(np.eye(len(k)),axis=0)/np.diff(k)[:,None]
        matrix=np.vstack([diff,-diff,-np.diff(diff,axis=0)])
        rhs=np.repeat([0,d,0],[6,6,5])
        bounds=list(zip(lo,hi))
        lp=linprog(np.zeros(len(k)),A_ub=matrix,b_ub=rhs,bounds=bounds,method='highs')
        assert lp.status==(2 if change else 0)
        if change:
            optimum=None
        else:
            residual=rhs-matrix@target
            # SLSQP on displacements avoids a large common absolute price scale.
            fit=minimize(lambda z:z@z*.5,lp.x-target,jac=lambda z:z,method='SLSQP',
                         constraints=dict(type='ineq',fun=lambda z:residual-matrix@z,jac=lambda z:-matrix),
                         bounds=list(zip(lo-target,hi-target)),options=dict(ftol=1e-13,maxiter=800))
            assert fit.success,fit.message
            optimum=target+fit.x
        inputs.append(' '.join(map(str,[d,*k,*lo,*hi,*target])))
        cases.append((lo,hi,matrix,rhs,optimum))
p=sp.run(['java','-cp',str(work)+__import__('os').pathsep+cp.read_text().split('"')[1],
          'com.qfae.volatility.implied.ProjectionWitness'],capture_output=True,text=True,input='\n'.join(inputs)+'\n',check=True)
errors=[]
for row,(lo,hi,a,b,y) in zip(p.stdout.splitlines(),cases,strict=True):
    state,*v=row.split()
    if y is None:
        assert state=='EMPTY',row
        continue
    assert state=='SOLVED',state
    z=np.array(v,float)
    assert max(max(lo-z),max(z-hi),max(a@z-b))<=1e-10
    errors.append(max(abs(y-z)))
print('eligible',len(errors),'infeasible',len(cases)-len(errors),'max absolute call displacement vs SLSQP',max(errors))
assert len(errors)==60 and max(errors)<1e-8
