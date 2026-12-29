"""Generate the existing packaged driver with another input population only, then check projections."""
import sys, json
from pathlib import Path
scratch=Path(sys.argv[1])
if len(sys.argv)==2:
    source=Path('src/test/java/com/qfae/ingestion/shadow/HistoryRehearsal.java').read_text()
    assert 'var initial=save(job,root);' in source and 'var corrected=save(next,root);' in source
    def variant(name,count):
        return f"""
        {name}=change(PositioningTest.enable({name},"ONE_MINUTE"),v->{{
            nodeAt(v,"/slices/4").put("volume","SESSION_COUNTER");
            nodeAt(v,"/policy/units/0").put("unit","UNDERLYING_UNITS");
            nodeAt(v,"/policy/positioning/volumeUnits/0").put("effectiveTo",T.plusSeconds(60).toString());
            for(int i=0;i<2;i++) {{
                ContinuityTest.field(v,4,i,"openInterest",100+i*10);
                ContinuityTest.field(v,4,i,"volume",i==0 ? {count} : 110);
                for(var price:List.of("open","close","low","high")) ContinuityTest.field(v,4,i,price,101+i);
            }}
        }});
        """
    source=source.replace('class HistoryRehearsal','class CounterRehearsal')
    for key,name,count in [('initial','job',100),('corrected','next',95)]:
        line=f'var {key}=save({name},root);'
        source=source.replace(line,variant(name,count)+line)
    (scratch/'CounterRehearsal.java').write_text(source)
else:
    def load(n):
        answer=json.loads((scratch/f'committed{n}.json').read_bytes())['reconstruction']
        row=answer['positioning']['cuts'][1]['instruments'][0]
        assert row['movement']['classification']=='LONG_BUILDUP_PROXY'
        assert row['movement']['unitsChange']==10 and abs(row['movement']['unitsPerSecond']-10/60)<1e-14
        assert row['mark']['interval'] is None
        return next(b for b in answer['bars'] if b['id']==row['mark']['id'])
    x,y=load(0),load(2)
    assert x==load(1)
    assert (x['volume'],y['volume'])==(10,15)
    assert x['id']!=y['id'] and x['origin']['logical']==y['origin']['logical']
    print(x['origin']['logical'],x['id'],y['id'])
