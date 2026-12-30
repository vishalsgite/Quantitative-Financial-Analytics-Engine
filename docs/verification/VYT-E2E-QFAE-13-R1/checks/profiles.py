from pathlib import Path
import json,subprocess as sp,collections
import sys
for f in map(Path,sys.argv[1:]):
 events=json.loads(sp.check_output(['jfr','print','--json','--stack-depth','48','--events','jdk.ThreadPark,jdk.ExecutionSample,jdk.ObjectAllocationSample,jdk.ThreadSleep,jdk.JavaMonitorWait',str(f)]))['recording']['events']
 print(f.name,len(events))
 c=collections.Counter()
 d=collections.Counter()
 a=collections.Counter()
 for event in events:
  v=event['values']
  if not ((v.get('sampledThread') or v.get('eventThread') or {}).get('javaName') or '').endswith('StreamThread-1'): continue
  frames=[e['method']['type']['name'].split('/')[-1]+'.'+e['method']['name'] for e in (v['stackTrace'] or {}).get('frames',[])]
  k=next((t for t in frames if t.startswith(('Shadow','Shard','Mbdc','Canonical','Cut'))),frames[min(4,len(frames)-1)] if frames else '-')
  if 'duration' in v:d[tuple(frames[2:7])]+=round(float(v['duration'][2:-1])*1000)
  elif 'weight' in v:a[k]+=v['weight']//1000
  else:c[k]+=1
 print(d.most_common(3),c.most_common(5),a.most_common(5))
