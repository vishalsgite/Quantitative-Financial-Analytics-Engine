import mpmath as m
from itertools import product
import subprocess,collections
m.mp.dps=50
cdf=lambda z: m.erfc(-z/m.sqrt(2))/2
cases=[]
for f,c,d,dist,vol in product([0,1],[0,1],[1/1440,1,7,30,90],[-1,-.3,0,.3,1],[.12,.25,.55]):
 s=26000.; t=d/365.; r=.065; q=.012
 k=round(s*float(m.exp(dist*vol*m.sqrt(t)))/50)*50
 x,T,R,V,Q,K=map(m.mpf,[s,t,r,vol,q,k]); sign=1 if c else -1
 def price(x,T,R,V):
  fw=x if f else x*m.exp((R-Q)*T)
  a=V*m.sqrt(T)
  d1=m.log(fw/K)/a+a/2
  return sign*m.exp(-R*T)*(fw*cdf(sign*d1)-K*cdf(sign*(d1-a)))
 p=(x,T,R,V)
 fun=lambda *ord: m.diff(price,p,ord)
 y=list(map(float,[price(*p),fun(1,0,0,0),fun(2,0,0,0),-fun(0,1,0,0),fun(0,0,0,1),fun(0,0,1,0),fun(1,0,0,1),fun(0,0,0,2),-fun(1,1,0,0)]))
 cases.append(([f,c,s,k,t,r,q,vol,y[0]],y))
run=subprocess.run(['java','-Xmx96m','@args','Probe'],input=''.join(' '.join(map(str,p))+'\n' for p,y in cases),text=True,capture_output=True,check=True)
err=[0]*9; iv_err=0; statuses=collections.Counter()
assert len(run.stdout.splitlines())==len(cases)
for (p,y),line in zip(cases,run.stdout.splitlines()):
 data=line.split()
 for i,v in enumerate(y):
  got=float(data[i]); d=abs(v-got)
  err[i]=max(err[i],d)
  assert d < 1e-8*max(1,abs(v)),(i,p,v,got)
 statuses[data[9]]+=1
 if data[10]!='null':iv_err=max(iv_err,abs(float(data[10])-p[7]))
 if p[:4]==[0,1,26000,26000] and p[4]==7/365. and p[7]==.12: print(line)
print('Cases',len(cases),'maxAbsErr',err,'IVmax',iv_err,statuses)
import csv,json
with open("values.csv","w",newline="") as f:
 w=csv.writer(f)
 names=['premium','delta','gamma','theta','vega','rho','vanna','volga','charm']
 w.writerow(['fixedF','call','coordinate','strike','years','rate','yield','sigma','target']+['ref_'+n for n in names]+['java_'+n for n in names]+['status','estimated_iv'])
 for (p,y),line in zip(cases,run.stdout.splitlines()):w.writerow(p+y+line.split())
print('distinct',len(set(tuple(p) for p,y in cases)))
