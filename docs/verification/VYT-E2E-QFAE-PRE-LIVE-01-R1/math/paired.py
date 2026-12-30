"""Q2-LEG-18 and Q2-ID-12. Invoke from a new scratch directory, assertions enabled.
python -B paired.py PATH_TO_JDK_CLASSPATH_ARGS PATH_TO_PACKAGE PATH_TO_TEST_CLASSES
"""
import json
import sys
import os
import hashlib
import subprocess
from collections import defaultdict
from pathlib import Path
from decimal import Decimal as D, getcontext

getcontext().prec=70
def log(a,b):
    return (D(a)/b).ln()
def variance(xs):
    return (sum(x*x for x in xs)-sum(xs)**2/len(xs))/(len(xs)-1)

def expected(level,addition):
    # Synthetic four-day path. The final day-two candle contains the only intraday change.
    jump=log(level,25000)
    move=log(level+addition,level)
    close=[jump+move,-move,D(0)]
    overnight=[jump,-move,D(0)]
    intraday=[move,D(0),D(0)]
    ln2=D(2).ln()
    k=D('.34')/(D('1.34')+2)
    metrics=dict(closeToClose=variance(close),parkinson=move**2/(16*ln2),
                 garmanKlass=(D('1.5')-2*ln2)*move**2/4,rogersSatchell=D(0),
                 yangZhang=variance(overnight)+k*variance(intraday))
    return metrics,sum(z*z for z in close),move**2,list(zip(overnight,intraday))

cases={'flat':expected(25000,0),'jump':expected(25250,0),'corrected':expected(25250,3)}
short=[log(101,100),log(99,101)]
errors=[]
def close(x,y):
    err=abs(D(str(x))-y)
    assert err<=max(D('1e-18'),abs(y)*D('1e-12')),(x,str(y),err)
    errors.append(err)
def verify(x):
    for label,(values,rv,minute,components) in cases.items():
        cohort=x[label][0]
        window=cohort[5]
        assert window['status']=='COMPLETE' and len(window['members'])==4
        assert len(window['decomposition'])==3 and cohort[6]=='COMPLETE'
        close(window['realizedVariance'],rv)
        close(window['realizedVolatility'],rv.sqrt())
        close(cohort[7],minute)
        for metric,v in values.items():
            actual=window[metric]
            close(actual['variance'],v)
            close(actual['volatility'],v.sqrt())
            close(actual['annualVariance'],246*v)
            close(actual['annualVolatility'],(246*v).sqrt())
        for item,(o,i) in zip(window['decomposition'],components):
            for key,v in dict(overnight=o,intraday=i,overnightSquare=o**2,intradaySquare=i**2,
                              closeSquare=(o+i)**2,cross=2*o*i).items():
                close(item[key],v)
    initial,changed=x['jump'][0],x['corrected'][0]
    assert initial==x['restore'][0] and changed[1]==initial[0]
    assert initial[2]!=changed[2] and initial[3]<changed[3]
    assert [r[-1] for r in initial[4]]==[r[-1] for r in changed[4]]
    assert [a!=b for a,b in zip(initial[5]['members'],changed[5]['members'])]==[False,True,True,False]
    assert [a!=b for a,b in zip(initial[8],changed[8])]==[False]*4+[True]
    gap=x['missing'][0]
    assert gap[4][1][5:8]==[5,4,'MISSING_SLOT'] and gap[4][2][4] is None
    assert gap[6]=='MISSING_COVERAGE' and gap[7] is None
    assert gap[5]['status']=='MISSING_COVERAGE' and gap[5]['decomposition']==[]
    assert all(gap[5][k] is None for k in [*values,'realizedVariance','realizedVolatility'])
    assert [p[0] for p in x['short']]==[180,120]
    for width,status,n,ss,annual,ids in x['short']:
        assert n==2 and len(set(ids))==3
        close(ss,sum(v*v for v in short))
        if width==180:
            assert status=='COMPLETE'
            close(annual['annualVariance'],variance(short))
        else:
            assert status=='INCOMPATIBLE_PERIODS' and annual is None
    t1,t2=x['terms'][0]
    n=x['notice'][0][0]
    assert t1['expiresAt']!=t2['expiresAt'] and t1['binding']['canonicalId']==n['canonical']
    assignment=n['projection']['status']
    assert assignment['action']=='NO_TRADE' and n['projection']['continuity']=='UNPROVEN'
    assert assignment['starts_at']==x['silent'][0][1] and assignment['ends_at']==initial[4][0][1]
    assert assignment['ends_at']<n['available']<x['silent'][1][1]
    assert x['unscoped']==[['Incompatible upstream evidence']]
    assert [row[2] for row in x['silent']]==['PAGE_COVERAGE']*2
    assert x['withheld']==[[i,5,0,['CANDLE_AUTHORITY_MISSING']] for i in (0,1)]
    first,second=x['session']
    assert first[0:2]==[3600,'UNTRADED_BASE'] and first[2]>0
    assert second==[0,'UNTRADED_PROOF',None]

if __name__=='__main__':
    args,jar,classes=map(Path,sys.argv[1:])
    output=Path('paired').resolve()
    output.mkdir(exist_ok=True)
    src=Path(__file__).resolve().with_name('PairedHistory.java')
    subprocess.run(['javac','-J-Xmx240m','-J-XX:ActiveProcessorCount=1','@'+str(args),'-d',str(output),str(src)],check=True)
    config=Path('pair.args')
    config.write_text(args.read_text('utf8').replace('"','"'+output.as_posix()+os.pathsep,1),encoding='utf8')
    jvm=['java','-Xmx288m','-XX:ActiveProcessorCount=1']
    name='com.qfae.ingestion.shadow.PairedHistory'
    direct=subprocess.check_output(jvm+['@'+str(config),name])
    packaged=subprocess.check_output(jvm+['-Dloader.main='+name,
          '-Dloader.path='+str(output)+','+str(classes.resolve()),'-cp',str(jar),
          'org.springframework.boot.loader.launch.PropertiesLauncher'])
    assert direct==packaged
    data=defaultdict(list)
    for line in direct.decode().splitlines():
        if line.startswith('row:'):
            label,body=json.loads(line[4:])
            data[label].append(body)
    verify(data)
    summary=dict(checks=len(errors),maxAbsoluteError=float(max(errors)),jarMatchesDirect=True,
                 stdoutHash=hashlib.sha256(direct).hexdigest())
    print(summary)
    Path('paired.json').write_text(json.dumps(dict(summary=summary,rows=data),indent=2)+'\n',encoding='utf8')
