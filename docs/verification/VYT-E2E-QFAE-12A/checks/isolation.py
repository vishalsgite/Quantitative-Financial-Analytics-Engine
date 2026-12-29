"""Independent Gil-Pelaez exercise probabilities under money-market and forward numeraires."""
from pathlib import Path
import sys,re
import mpmath as m
m.mp.dps=56
root=Path(sys.argv[1])
t=m.mpf(7)/365
sigma,mu,sd,lam=map(m.mpf,['0.12','-0.08','0.14','.5'])
forward=strike=m.mpf(25000)
def exponent(z):
    return t*(sigma**2*z*(z-1)/2+lam*(m.expm1(z*mu+sd**2*z*z/2)-z*m.expm1(mu+sd**2/2)))
def p(k):
    def kernel(x):
        return m.im(m.exp(exponent(k+1j*x)+1j*x*m.log(forward/strike)))/x
    return m.mpf('.5')+m.quad(kernel,[0,2,8,32,128,256,512,1024])/m.pi
price=forward*p(1)-strike*p(0)
before=(root/'defects2.log').read_text()
after=(root/'after.log').read_text()
assert 'ResearchPortfolio.java:109' in before and 'INVALID_INITIAL_VARIANCE' in before
assert after.count('[SETTLED, PARTIALLY_SETTLED]')==3
rows=[s.split(' Path[')[1] for s in after.splitlines() if s.startswith('Heston present=')]
assert len(rows)==2 and rows[0]==rows[1] and 'REPRICED' in rows[0]
for name,expected,tol in [('modelPrice',price,'1e-8'),('pnl',65*(price-300),'1e-6')]:
    got=m.mpf(re.search(name+r'=([-0-9.]+)',rows[0])[1])
    assert abs(got-expected)<m.mpf(tol)
    print(name,m.nstr(expected,19),'abs',m.nstr(abs(got-expected),6))
