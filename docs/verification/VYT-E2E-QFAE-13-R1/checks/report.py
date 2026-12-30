"""Reconcile the offered schedule by market cut, exact expiry, contract, parent and content."""
from pathlib import Path
import sys, re, json, math
from collections import Counter
from datetime import datetime,timedelta,timezone
assert __debug__
root,fixture=map(Path,sys.argv[1:])
roster={}
for ref in json.loads((fixture/'fixture.json').read_text())['references']['entries']:
    if ref['binding']['product']=='OPTION':
        roster.setdefault(datetime.fromisoformat(ref['expiresAt']),set()).add(ref['binding']['canonicalId'])
def table(*row):
    print(*row,sep='\t')
def stats(values):
    v=sorted(values)
    return '/'.join(f'{v[math.ceil(q*len(v))-1]:.3f}' for q in (.5,.95,.99,1)) if v else '-'
def counter(log,key):
    found=re.findall(r'cut.admission.*result='+key+r'\).*count=(\d+)',log)
    return sum(map(int,found))
def rows(path):
    for line in path.open():yield json.loads(line)
def instant(s):return datetime.fromisoformat(s)
table('episode','workers','rate','cadence','sent','actual/s','unique','stages','atEnd','peak','drainSeconds','routingMs50/95/99/max','routePerS','planned','inWindow','missing','subsequent','requiredLegs','legs','subsequentLegs','SQL','linked','calculated_s50/95/99/max','observer_s50/95/99/max','calculatedDuringOffer','late','prefixFailures','expired','workerCpuMs','GCcount','pauseMs','heapMiB','sampledAllocMiB','proofJournalMs','probeCount','probeMs','stageTotalsMs','memoHits','excluded')
for d in sorted(root.iterdir()):
    folder=d/'state'
    path=folder/'mixed.tsv'
    if not path.exists() or not (d/'Backlog.java').exists():continue
    log=(root/(d.name+'.log')).read_text(errors='ignore')
    result=re.search(r'MIXED (\d+) journals progress=(\d+) at(\d+)=(\d+) peak=(\d+).*lastSubmitNs=(\d+) finalNs=(\d+) latencyNs=([\d,]+)',log)
    if not result:continue
    n,stages,duration,byEnd,peak,sent,end,ages=result.groups()
    n,duration,sent,end=int(n),int(duration),int(sent)*1e-9,int(end)*1e-9
    rate=n//duration
    validation=[]
    total=0
    for i,line in enumerate(path.read_text().splitlines()[1:]):
        source,token,start,seen,mask=map(int,line.split())
        assert source==i
        maskExpected=7+({257:56,513:8,1026:56}.get(token,32 if token>=2818 else 16))
        assert mask==maskExpected and seen>=start
        total+=mask.bit_count()-1
        validation.append((seen-start)*1e-6)
    assert total==int(stages) and len(validation)==n
    cpu=re.findall(r'MIXED worker process CPU ms before termination=(\d+)',log)
    gc=[];alloc=[];service={};memo={}
    for f in sorted(folder.glob('*.log')):
        data=f.read_text(errors='ignore')
        gc.extend(re.findall(r'Pause .+? (\d+)M->.+? ([0-9.]+)ms',data))
        snapshots=re.findall(r'RESOURCE \d+ (\d+) \d+',data)
        if snapshots:alloc.append(max(map(int,snapshots)))
        for key,count,ms in re.findall(r'STAGE .*stage.service.*stage=(\w+).* n=(\d+) ms=([\d.]+)',data):
            service[f.stem+'/'+key]=round(float(ms),1)
        for key,value in re.findall(r'WIRE .*stage=(\w+).* n=(\d+)',data):memo[f.stem+'/'+key]=int(value)
    def broker(op):
        sample=re.search(r'operation='+op+r'\).* n=(\d+) ms=([\d.]+)',log)
        return sample.groups() if sample else ('-','-')
    cadence=re.search(r'var t=start.plusSeconds\((\d+)\*\(dueCut', (d/'Backlog.java').read_text())
    evidence=list(folder.glob('*-chain.jsonl'))
    planned=2*duration//int(cadence[1]) if cadence else 96
    included=missing=outside=contracts=other=sql=linked=during=late='-'
    ages=[];latency=[]
    if cadence and evidence:
        origin=datetime.fromtimestamp(int((folder/'origin').read_text())/1000,timezone.utc)
        step=int(cadence[1])
        expected={(origin+timedelta(seconds=i),e) for i in range(step,duration+1,step) for e in roster}
        assert len(expected)==planned
        events=set(); physical=set(); allKeys=set(); actual=set(); children={}; during=late=contracts=other=0
        for value in rows(evidence[0]):
            assert value['eventId'] not in events
            events.add(value['eventId'])
            when=instant(value['cutoffAt'])
            maturity,slot,known=map(instant,value['logicalKey'].split('/')[-3:])
            assert slot==known==when and maturity in roster
            assert (when,maturity) not in physical
            physical.add((when,maturity))
            t=(when-origin).total_seconds()
            assert 0<t<=duration+32 and t%step==0
            if not value['eligibleForPointInTime']:
                assert value['reasons']
                continue
            assert value['payload']['coverage']['sourcePrefixVerified']
            key=instant(value['cutoffAt']),instant(value['payload']['expiry'])
            assert key==(when,maturity) and key not in allKeys
            allKeys.add(key)
            legs=value['payload']['legs']
            assert len(legs)==len(roster[key[1]]) and {v['contract'] for v in legs}==roster[key[1]]
            for leg in legs:
                children[value['eventId'],leg['contract']]=(value['revisionId'],value['cutoffAt'],leg)
            if key in expected:
                actual.add(key)
                contracts+=len(legs)
                elapsed=(instant(value['calculatedAt'])-key[0]).total_seconds()
                ages.append(elapsed)
                late+=int(elapsed>25 or elapsed<0)
                during+=int((instant(value['calculatedAt'])-origin).total_seconds()<=sent)
            else:
                after=(key[0]-origin).total_seconds()
                assert duration<after<=duration+32 and after%step==0
                other+=len(legs)
        for child in rows(next(folder.glob('*-contract.jsonl'))):
            if not child['eligibleForPointInTime']:continue
            assert child['eventId'] not in events
            events.add(child['eventId'])
            assert children.pop((child['chainEventId'],child['contract']['contract']))==(child['chainRevisionId'],child['marketCut'],child['contract'])
        assert not children
        included=len(actual);missing=len(expected-actual);outside=len(allKeys-actual)
        snap=re.search(r'SQL_SNAPSHOT \{chains=(\d+), contracts=(\d+), eligible=(\d+), linked=(\d+)',log)
        if snap:
            sql,linked=snap[3],snap[4]
            assert int(sql)==len(allKeys)+contracts+other and int(linked)==contracts+other
        if (folder/'automatic.tsv').exists():
            latency=[int(r[3])*1e-9 for line in (folder/'automatic.tsv').read_text().splitlines() if (r:=line.split()) and int(r[3])>0]
    if not cadence and list(folder.glob('audit-*-chain.jsonl')):
        origin=datetime.fromtimestamp(int((folder/'origin').read_text())/1000,timezone.utc)
        obligations={(origin+timedelta(seconds=i),e) for i in range(48) for e in roster}
        paid=set()
        contracts=during=late=other=outside=0
        for value in rows(next(folder.glob('audit-*-chain.jsonl'))):
            if not value['eligibleForPointInTime']:continue
            key=instant(value['cutoffAt']),instant(value['payload']['expiry'])
            assert key in obligations and key not in paid
            paid.add(key)
            elapsed=(instant(value['calculatedAt'])-key[0]).total_seconds()
            ages.append(elapsed)
            late+=int(elapsed>58 or elapsed<0)
            during+=int((instant(value['calculatedAt'])-origin).total_seconds()<=sent)
            contracts+=len(value['payload']['legs'])
        included,missing=len(paid),len(obligations-paid)
        check=re.search(r'PROJECTED chain=96 contracts=384 linked=(\d+) eligible=(\d+)',log)
        if check:
            linked,sql=check.groups()
            assert int(sql)==contracts+included and int(linked)==contracts
    exceptions=Counter()
    if cadence and evidence:
        for event in rows(evidence[0]):
            t=instant(event['cutoffAt'])
            if not event['eligibleForPointInTime']:
                loc='inside' if origin<t<=origin+timedelta(seconds=duration) else 'outside'
                exceptions[loc+' +'+str(int((t-origin).total_seconds()))+'s '+str(event['reasons'])]+=1
    table(d.name,1 if "MIXED INTERRUPT" in log else len(cpu),rate,cadence[1] if cadence else 'explicit',n,round(n/sent,2),len(validation),stages,byEnd,peak,
          round(end-sent,3),stats(validation),round(n/end,2),planned,included,missing,outside,planned*4,contracts,other,
          sql,linked,stats(ages),stats(latency),during,late,counter(log,'PREFIX_EVIDENCE_UNAVAILABLE'),counter(log,'ADMISSION_DEADLINE'),
          '+'.join(cpu),len(gc),round(sum(float(x) for _,x in gc),2),max([int(x) for x,_ in gc],default='-'),
          round(sum(alloc)/1048576,2) if alloc else '-',broker('journal')[1],*broker('visible_gap_poll'),json.dumps(service),json.dumps(memo),json.dumps(exceptions))
