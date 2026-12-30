"""Run after report.py. Print measured stages and missing schedule keys without inferring eligibility."""
from pathlib import Path
from datetime import datetime,timezone,timedelta
import csv,sys,re,json,collections
assert __debug__
root=Path(sys.argv[1])
report=csv.DictReader(Path(sys.argv[2]).open(encoding='utf-8-sig'),delimiter='\t')
def row(*v):
    print(*v,sep='\t')
def join(items):
    return ','.join(map(str,items)) or '-'
row('episode','verdictOfHarness','acknowledged','inputJournalCount','peakIngressAgeMs',
    'admissionsCertified','retryDecisions','knownCutMissingByExpiry_s','subsequentByExpiry_s',
    'attestorProbeAndWaitTotalMs','admissionAgeMaxMs','stageVisits','snapshotOrFailure')
for item in report:
    name=item['episode']
    text=(root/(name+'.log')).read_text(errors='replace')
    def count(label):
        hits=re.findall(r'cut\.(?:attestation|admission)\x27.*result='+label+r'\).*count=(\d+)',text)
        return sum(map(int,hits))
    def first(pattern):
        hit=re.search(pattern,text)
        return hit[1] if hit else '-'
    data=root/name/'state'
    wait={k:round(float(n),2) for k,n in re.findall(r'cut\.broker.*operation=(\w+)\).* ms=([0-9.]+)',text)}
    calls={}
    for f in data.glob('*.log'):
        for stage,n in re.findall(r'STAGE .*stage.service.*stage=(\w+).* n=(\d+)',f.read_text(errors='replace')):
            calls[f.stem+'/'+stage]=int(n)
    missing=later='-'
    if item['inWindow']!='-' and item['cadence']!='explicit':
        origin=datetime.fromtimestamp(int((data/'origin').read_text())/1000,timezone.utc)
        released=[json.loads(l) for l in next(data.glob('*-chain.jsonl')).open()]
        qualified={(datetime.fromisoformat(ev['cutoffAt']),datetime.fromisoformat(ev['payload']['expiry']))
                   for ev in released if ev['eligibleForPointInTime']}
        cadence=int(item['cadence'])
        roster=sorted({datetime.fromisoformat(e['shard']['expiresAt']) for e in json.loads((Path(sys.argv[3])/'fixture.json').read_text())['placements']})
        plan={(origin+timedelta(seconds=cadence*i),e) for i in range(1,int(item['planned'])//2+1) for e in roster}
        def keys(pairs):
            if pairs==plan:return 'ALL'
            return join(f'{(t-origin).total_seconds():g}/T{1+roster.index(e)}' for t,e in sorted(pairs))
        missing=keys(plan-qualified)
        later=keys(qualified-plan)
    failure=first(r'Exception in thread "main" java.lang.AssertionError: ([^\n]+)')
    row(name,'FAIL' if 'Traceback' in text else 'PASS',first(r'MIXED inventory .*complete (\d+)'),
        first(r'MIXED inventory (\d+)'),first(r'ingressMaxAgeMs=(\d+)'),count('certified'),count('PREFIX_RETRY_QUEUED'),
        missing,later,json.dumps(wait,sort_keys=True),first(r'cut.admission.age.* max=([0-9.]+)'),json.dumps(calls,sort_keys=True),failure)
