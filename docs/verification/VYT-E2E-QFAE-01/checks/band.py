import csv,math,collections
import numpy as np
from scipy.optimize import linprog
from scipy.special import ndtr
obs=list(csv.DictReader(open("ext.csv")))
legs=list(csv.reader(open("legs.csv")))
tot=collections.Counter()
qout=[]
for i,row in enumerate(obs):
 M=row["mode"]
 block=legs[6*i:6*(i+1)]
 assert all([row["mode"],row["days"],row["vol"],row["spot"]]==L[:4] for L in block)
 S=float(row["spot"]);T=float(row['days'])/365.;D=math.exp(-.065*T);F=S*math.exp(.053*T)
 K=np.array([float(l[4]) for l in block[::2]])
 v=np.array([[float(l[-2]),float(l[-1])] for l in block])
 fair=D*(F-K)
 res=v[::2].mean(axis=1)-v[1::2].mean(axis=1)-fair
 lo=np.maximum(v[::2,0],v[1::2,0]+fair);lo=np.maximum(lo,np.maximum(0,fair))
 hi=np.minimum(v[::2,1],v[1::2,1]+fair);hi=np.minimum(hi,D*F)
 # P=C-D(F-K). Existence of calls consistent with both quoted sides.
 A=np.array([[-1,1,0],[0,-1,1],[1,-1,0],[0,1,-1],[-1,2,-1]])
 b=np.array([0,0,50*D,50*D,0])
 if M=='stale': ok=None
 elif max(lo-hi)>1e-8:ok=False
 else:
  fit=linprog([0.,0.,0.],A_ub=A,b_ub=b,bounds=list(zip(lo-1e-9,hi+1e-9)),method='highs')
  ok=fit.success
  if ok:
   assert (A@fit.x<=b+1e-7).all() and (lo<=fit.x+1e-7).all() and (hi>=fit.x-1e-7).all()
  else:assert fit.status==2
 if M=='tick':
  vol=float(row['vol']); w=vol*math.sqrt(T);d=np.log(F/K)/w+w/2
  c=D*(F*ndtr(d)-K*ndtr(d-w))
  assert (c>=lo-1e-8).all() and (c<=hi+1e-8).all() and (A@c<=b+1e-8).all()
 tot[(M,ok,row['bandsContainingF'],row['atm']=='NA',row["flags"])]+=1
 data=dict(row,forward=F,centerK=K[1],midResidualCenter=res[1],worstAbsResidual=max(abs(res)),feasible=('NOT_EVALUATED' if ok is None else 'YES' if ok else 'NO'))
 for j,l in enumerate(block):
  for col,pos in [('bid',-2),('ask',-1)]:data[['lower','center','upper'][j//2]+'_'+l[5]+'_'+col]=l[pos]
 qout.append(data)
print(tot)
with open("bands.csv","w") as stream:
 w=csv.DictWriter(stream,qout[0]); w.writeheader(); w.writerows(qout)
print([x for x in qout if x['mode']=='tick' and x['days']=='7' and x['vol']=='0.12' and x['spot']=='26000'])
