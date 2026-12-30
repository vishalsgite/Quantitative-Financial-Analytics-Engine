"""R1 descriptive GPD controls. Needs NumPy, SciPy, JDK 21 and the candidate test classpath.
python tail_reference.py PATH_TO_JAVA_ARGUMENT_FILE
The Java argument file should contain -cp and the quoted Surefire classpath.
Writes scratch results to the current directory, never to the source tree.
"""
from pathlib import Path
from fractions import Fraction
import json
import subprocess
import sys
import numpy as np
from scipy import stats

D = Fraction.from_float
fixture = {}
def add(name, data, u=.001, higher=.00125, minimum=8, quiet=0, p=.02):
    fixture[name] = (u, higher, minimum, quiet, p, [float(v) for v in data])

def population():
    rng = np.random.default_rng(317)
    for shape in [-.2, 0, .18, .4]:
        values = stats.genpareto.rvs(shape,scale=.00085,size=4096,random_state=rng)
        add(f'gpd{shape}',values,minimum=40,p=.01)
        if shape == 0:
            for factor in [1e-12, .05, 1e6, 1e12]:
                add(f'scale{factor}',values*factor,u=.001*factor,higher=.00125*factor,minimum=40,p=.01)
            add("rounded",np.round(values,6),minimum=40,p=.01)
            add("offSupport",values,minimum=40,p=1e-6)
            add("declustered",values,minimum=40,quiet=1,p=.01)
            add("badTick",np.r_[values[:4095],50],minimum=40,p=.01)
            add("sparse",np.r_[values[:8],np.zeros(100)],minimum=40,p=.01)
    for n in [7,8,9,10,11,12,15,16,19,22,28,31,32,39,41,42,48,63,64,80,100,128,192,255,256,512,1000]:
        for ratio in [1e-10,1.,1e9]:
            samples = np.zeros(max(128,2*n))
            samples[:2*n:2] = .03*ratio
            add(f'tie-{n}-{ratio}',samples,u=.01*ratio,higher=.015*ratio)
            samples[0]=np.nextafter(samples[0], float('inf'))
            add(f'near-{n}-{ratio}',samples,u=.01*ratio,higher=.015*ratio)
    add("original",np.r_[np.tile([0,.003,0],12),np.zeros(220)],higher=.0025,u=.002,minimum=10,quiet=1)
    add("plateau",np.r_[np.full(30,.003),np.full(100,.0011)])
    add("endpoint",np.r_[np.full(11,.02),.03,np.zeros(116)],u=.01,higher=.015)
    add("deletion",np.r_[np.full(11,.02),.50,np.zeros(116)],u=.01,higher=.015)

def data_excess(values,u,gap):
    # Independent grouping on the index gaps between threshold hits.
    ids=np.flatnonzero(np.array(values)>u)
    blocks=np.split(ids,np.flatnonzero(np.diff(ids)>gap)+1)
    return [max(values[i] for i in block)-u for block in blocks if len(block)],len(ids)

def pwm(values):
    # Original survival-rank estimator with exact rational arithmetic. No adjacent-spacing identity.
    a=sorted(map(D,values))
    n=len(a)
    mu=sum(a)/n
    b1=sum((n-1-i)*v for i,v in enumerate(a))/(n*(n-1))
    delta=mu-2*b1
    if delta==0: return None
    xi=2-mu/delta
    sc=2*mu*b1/delta
    return float(xi),float(sc),sc+xi*a[-1]>0

def verify(rows):
    results={}
    assert rows.keys()==fixture.keys()
    for name,(u,higher,minimum,gap,p,values) in fixture.items():
        observed=rows[name]
        sample,hits=data_excess(values,u,gap)
        assert (hits,len(sample))==(observed['exceedances'],observed['peaks'])
        assert observed['frequency']==hits/len(values)
        status=observed['status']
        item=dict(n=len(values),hits=hits,peaks=len(sample),status=status)
        results[name]=item
        if name.startswith(('tie-', 'near-')) or name in ('sparse','original'):
            if name.startswith('tie-') or name=='original':assert pwm(sample) is None
            assert status=='INSUFFICIENT_OR_TIED' and all(observed[x] is None for x in ('shape','scale','quantile','es'))
            continue
        xi,scale,support=pwm(sample)
        item.update(referenceShape=xi,referenceScale=scale)
        if not support:
            assert status=='INVALID_SUPPORT' and observed['es'] is None
            continue
        dx=abs(observed['shape']-xi)
        ds=abs(observed['scale']/scale-1)
        item.update(shapeError=dx,relativeScaleError=ds)
        assert dx<5e-11 and ds<5e-11
        z,_=data_excess(values,higher,gap)
        for key,subset in [('leaveMaxOut',sorted(sample)[:-1]),('higherShape',z)]:
            model=pwm(subset) if len(subset)>1 else None
            if model is None or not model[2]:
                assert observed[key] is None
            else:
                assert abs(observed[key]-model[0])<5e-11
        if name.startswith(('gpd','scale')) or name=='rounded':
            assert status=='DESCRIPTIVE', (name,observed)
            conditional=p*len(values)/hits
            law=stats.genpareto(xi)
            v=law.isf(conditional)
            refq=u+scale*v
            refes=u+scale*law.expect(lb=v,conditional=True)
            dq=abs(observed['quantile']/refq-1)
            de=abs(observed['es']/refes-1)
            item.update(relativeQuantileError=dq,relativeEsError=de)
            assert dq<1e-9 and de<1e-7
            if name.startswith('gpd'):
                assert abs(observed['quantile']-refq)<1e-11 and abs(observed['es']-refes)<1e-8
                assert abs(observed['shape']-float(name[3:]))<.14
        else:
            assert status!='DESCRIPTIVE' and observed['quantile'] is None and observed['es'] is None
    return results

if __name__=='__main__':
    population()
    with Path('samples.tsv').open('w') as f:
        for name, (u,higher,minimum,gap,p,v) in fixture.items():
            print(name,u,higher,minimum,gap,p,','.join(map(str,v)),sep='\t',file=f)
    plan='@'+str(Path(sys.argv[1]).resolve())
    Path('probe').mkdir(exist_ok=True)
    runtime=Path('runtime.args')
    cp=Path(sys.argv[1]).read_text('utf8')
    import os
    runtime.write_text(cp.replace('"','"'+Path('probe').resolve().as_posix()+os.pathsep,1),encoding='utf8')
    subprocess.run(['javac',plan,'-d','probe',str(Path(__file__).resolve().with_name('TailWitness.java'))],check=True)
    data=subprocess.check_output(['java','-XX:ActiveProcessorCount=2','-Xmx512m','@runtime.args','com.qfae.ingestion.shadow.TailWitness','samples.tsv'],text=True)
    Path('tail-trial.txt').write_text(data)
    rows={k:json.loads(r) for k,r in (line.split('\t') for line in data.splitlines() if '\t' in line)}
    summary=verify(rows)
    byStatus={s:sum(v['status']==s for v in summary.values()) for s in sorted({a['status'] for a in summary.values()})}
    worst={s:max(v.get(s,0) for v in summary.values()) for s in ['shapeError','relativeScaleError','relativeQuantileError','relativeEsError']}
    compact=dict(fixtures=len(summary),directions=2,byStatus=byStatus,errors=worst,
        details={k:v for k,v in summary.items() if not k.startswith(('tie-','near-'))})
    Path('tail-report.json').write_text(json.dumps(compact,indent=2))
    print(len(summary),byStatus,worst)
