from mpmath import mp as m
m.dps=65
for days in (31,49):
    t=m.mpf(days)/365
    f=m.mpf("100.45")
    discount=m.exp(-m.mpf("0.064")*t)
    rows=[]
    for i,(strike,vol) in enumerate(zip(["88","97.50","104","112"],[".29",".235",".23",".26"])):
        k=m.mpf(strike)
        w=m.mpf(vol)*m.sqrt(t)
        x=m.log(f/k)/w+w/2
        n=lambda a: m.erfc(-a/m.sqrt(2))/2
        c=discount*(f*n(x)-k*n(x-w))
        parity=discount*(f-k)
        a,b=[m.floor(p*20)/20 for p in (c,c-parity)]
        u=a+m.mpf(".05")*(1+i%3)
        v=b+m.mpf(".05")*(1+(i+1)%2)
        # The separate L2 minima already satisfy convexity and vertical spreads on this grid.
        lo=max(a,b+parity,m.zero,parity)
        hi=min(u,v+parity,discount*f)
        assert lo<=c<=hi
        value=max(lo,min(hi,((a+u)/2+(b+v)/2+parity)/2))
        rows.append((k,value))
        print("            {"+", ".join(map(str,[days,float(k),float(a),float(u),float(b),float(v),float(value)]))+"},")
    slopes=[(y1-y0)/(x1-x0) for (x0,y0),(x1,y1) in zip(rows, rows[1:])]
    assert slopes==sorted(slopes) and -discount<min(slopes)<max(slopes)<0
