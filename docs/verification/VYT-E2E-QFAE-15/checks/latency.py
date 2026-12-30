"""Observer endpoints, never impute an actual broker or database commit instant."""
from pathlib import Path
from datetime import datetime,timezone
import csv,re,math,json,sys
assert __debug__
root,report,reader=map(Path,sys.argv[1:])
parse=datetime.fromisoformat
def stats(a):
    v=sorted(a)
    return '/'.join(f'{v[math.ceil(p*len(v))-1]:.4f}' for p in (.5,.95,.99,1)) if v else '-'
def write(*r):print(*r,sep='\t')
write('episode','eligible','timed','event_to_input','input_to_calc','calc_to_committed_reader',
      'calc_to_sql_insert','cut_to_later_observer','seconds_after_p99_from_cut','event_to_later_observer','seconds_after_p99_from_event','v2_after_parent_availability')
for r in csv.DictReader(report.open(encoding='utf-8-sig'),delimiter='\t'):
    label=r['episode']
    if r['cadence']=='explicit' or r['inWindow']=='-':continue
    text=(root/(label+'.log')).read_text(errors='replace')
    def clock(key):
        return {id:parse(stamp) for id,stamp in re.findall(r'^'+key+r' (\S+) (\S+)',text,re.M)}
    broker,sql=clock('COMMITTED_BY'),clock('SQL_WRITTEN')
    state=root/label/'state'
    start=int((state/'origin').read_text())/1e3
    readings=[[],[],[],[],[],[]]
    seen=timed=0
    for line in next(state.glob('*-chain.jsonl')).open():
        ev=json.loads(line)
        if not ev['eligibleForPointInTime']:continue
        at=parse(ev['cutoffAt'])
        if at.timestamp()-start>int(r['cadence'])*int(r['planned'])//2:continue
        seen+=1
        known=parse(ev['inputKnownAt'])
        calc=parse(ev['calculatedAt'])
        t=ev['eventId']
        legs=[l['input'] for l in ev['payload']['legs']]
        readings[0].extend((parse(f['knownAt'])-parse(f['eventAt'])).total_seconds() for f in legs)
        readings[1].append((calc-known).total_seconds())
        if t in broker:readings[2].append((broker[t]-calc).total_seconds())
        if t in sql:readings[3].append((sql[t]-calc).total_seconds())
        if t in broker and t in sql:
            timed+=1
            end=max(broker[t],sql[t])
            readings[4].append((end-at).total_seconds())
            readings[5].append((end-min(parse(f['eventAt']) for f in legs)).total_seconds())
    assert seen==int(r['inWindow'])
    def residual(v):
        return f'{60-sorted(v)[math.ceil(.99*len(v))-1]:.4f}' if v and timed==seen else '-'
    write(label,seen,timed,*map(stats,readings[:5]),residual(readings[4]),stats(readings[5]),residual(readings[5]),'-')
files=list(reader.glob('v2-*.json'))
if files:
    lag=[]
    for p in files:
        report=json.loads(p.read_bytes())['parent']
        lag.append(p.stat().st_mtime-parse(report['available']).timestamp())
    write('private_v2_batch_file_after_delivery',len(files),len(lag),*['-']*8,stats(lag))
