"""Reconcile each R1 path against actual R2 witness records. Run after the two application and financial checks."""
from collections import defaultdict,Counter
from decimal import Decimal
from pathlib import Path
import csv,json,sys

here=Path(__file__).resolve().parents[1]
old=here.with_name("VYT-E2E-QFAE-01-R1")
review,combined,handoff,calendar,out=map(Path,sys.argv[1:6])
assert __debug__
def loads(s):
    return json.loads(s,parse_float=Decimal)
def scan(suffix):
    f,=review.glob("*"+suffix+".json")
    return loads(f.read_text(encoding='utf8'))
def nd(file):
    return [loads(line) for line in file.read_text(encoding='utf8').splitlines() if line.strip()]
def leaves(doc,prefix=""):
    if isinstance(doc,list):
        for item in doc: yield from leaves(item,prefix+"[]")
    elif isinstance(doc,dict):
        for k,v in doc.items():yield from leaves(v,prefix+"."+k if prefix else k)
    else: yield prefix,doc
values=defaultdict(list)
def add(route,row):
    for path,v in leaves(row):values[route,path].append(v)
    # Some R1 paths were learned on a null or empty envelope, including
    # parents which are not leaves when this kind carries a binding.
    if route in ('dhan','option'):
        if route=='dhan' and isinstance(row.get('binding'),dict):
            values[route,'binding'].append(row['binding'])
        if row.get('observations'): values[route,'observations'].append(row['observations'])
    if route=="TICK_NORMALIZED" and row['payload'].get('marketDepth') is not None:
        values[route,'payload.marketDepth'].append(True)
for key in ['status','history','quarantine','calendar','selection','interruption','option','dhan']:
    for doc in nd(handoff/(key+'.jsonl')): add(key,doc)
days=nd(calendar)
assert len(days)==10
for day in days:
    add('calendar',day)
    if day['exceptions']: values['calendar','exceptions'].append(day['exceptions'])
transitions=review.parent/'transitions.tsv'
for line in transitions.read_text(encoding='utf8').splitlines():
    phase,read_time,doc=line.split('\t',2)
    add('selection',loads(doc))
if len(sys.argv)>6:
    extra=Path(sys.argv[6])
    members=(extra/'members.tsv').read_text(encoding='utf8').splitlines()
    assert len(members)==6
    if len(sys.argv)>8:
        call,=[loads(l.split(' ',2)[2]) for l in (Path(sys.argv[8])/'members.tsv').read_text(encoding='utf8').splitlines()
               if l.startswith('1282 ')]
        pick=call['decision']['selection']['selected']
        assert pick['PRICE']['source']=='DHAN' and pick['OI']['source']=='KITE'
        assert pick['OI']['clocks']==pick['DAY']['clocks'] and pick['OI']['clocks']['exchange']
        assert pick['OI']['fields']['OI']['number']==5000000
        add('selection',call)
    for line in members:
        token,at,doc=line.split(" ",2)
        add('selection',loads(doc))
    gap=loads((extra/'review/gap.json').read_text(encoding='utf8'))
    assert gap['kind']=='COVERAGE_UNCONFIRMED' and gap['missingCount'] is None
    assert gap['lastObservedAt'] and gap['lastObservedAt'].startswith(gap['until'][:10])
    add('interruption',gap)
add('rolling',loads((here.parents[2]/'src/test/resources/mbdc/rolling-reference.json').read_text(encoding='utf8')))
for file in [combined]:
    for rec in nd(file):
        doc=loads(rec['value'])
        add(doc['metadata']['eventType'],doc)
for key in ['wide','dhan']:
    for doc in scan('fixture.'+key): add(key,doc)
if len(sys.argv)>7:
    wide_dir=Path(sys.argv[7])/'review'
    more=loads((wide_dir/'fixture.wide.json').read_text(encoding='utf8'))
    assert Counter(doc['data']['security'] for doc in more)=={21:3,31:5,32:1}
    for doc in more:
        instrument=doc['binding']['instrument']
        sec=doc['data']['security']
        assert doc['schema']==2 and doc['analyticsEligible'] is False
        assert doc['observations'][0]['fields']['BIDS']['levels'][4]['quantity']==4294967295
        if sec!=21:
            assert instrument['strikePrice']==Decimal('25000.00')
            assert instrument['optionType']==('CE' if sec==31 else 'PE')
        add('wide',doc)
for doc in scan('notice.v1'):
    if doc['kind']=='HISTORY':add('history',doc)
    if doc['kind']=='QUARANTINE':add('quarantine',doc)
journal={x['observation']['source']['eventId']:x['observation'] for x in scan('.journal')}
assert len(journal)==16
verified=Counter()
def destination(path):
    if path.startswith('metadata.'):
        k=path.split('.')[1]
        return {'canonicalInstrumentId':'instrument.canonicalId','timestamp':'clocks.upstreamPublishedAt',
            'sourceInstanceId':'source.instanceId'}.get(k,'source.'+k)
    if path.startswith('payload.wireObservation.'):
        return path.replace('payload.wireObservation.','source.wire.').replace('wire.fields.','wire.')
    return {'payload.exchangeTimestamp':'clocks.exchangeAt','payload.instrumentToken':'instrument.providerToken',
            'payload.systemIngressTimestamp':'clocks.upstreamReceivedAt','payload.lastTradedTimestamp':'clocks.lastTradeAt',
            'payload.timestampSource':'clocks.source'}.get(path,path.replace("payload.","body."))
for tick in scan('ticks.normalized'):
    if tick['metadata']['instrumentToken']==769:
        assert tick['metadata']['eventId'] not in journal
        continue
    add('TICK_NORMALIZED',tick)
    row=journal[tick['metadata']['eventId']]
    leaves_by_path=defaultdict(list)
    for k,v in leaves(row):leaves_by_path[k].append(v)
    indices=Counter()
    for k,v in leaves(tick):
        path=destination(k)
        slot=indices[k]
        indices[k]+=1
        if v is None:continue
        assert slot<len(leaves_by_path[path]),(k,path,slot)
        target=leaves_by_path[path][slot]
        assert type(v)==type(target) or {type(v),type(target)}=={int,Decimal},(k,v,target)
        assert v==target,(k,path,v,target)
        verified[k]+=1
    if tick['payload'].get('marketDepth') is not None:
        assert row['body']['marketDepth']==tick['payload']['marketDepth']
        verified['payload.marketDepth']+=1
with (old/'08-FIELDS.tsv').open(encoding='utf8') as file:
    rows=list(csv.DictReader(file,delimiter='\t'))
assert len(rows)==len(set(r['row'] for r in rows))==1055
assert sum(r['row'].startswith('PATH-') for r in rows)==892
with out.open("x",encoding='utf8',newline='') as f:
    writer=csv.writer(f,delimiter='\t',lineterminator='\n')
    inherited=['wire type or original units','null contract','source transform','source identity','MBDC store','broker contract',
               'QFAE reader','calculation or control','persistence and output','replay and change','witness or verification boundary']
    writer.writerow(['id' ,'source','path','field','disposition','destination','nonnull_values','explicit_nulls','matched_tick_values','R2 evidence boundary','R2 representation']+['R1 '+x for x in inherited])
    stats=Counter()
    for row in rows:
        route,k=row['route'],row['path']
        vs=values[route,k]
        matched=verified[k] if route=='TICK_NORMALIZED' else 0
        added=sum(v is not None for v in vs)
        if not row['row'].startswith('PATH-'): why='Control or protocol mapping, see original offset and stated test'
        elif matched: why='Committed source to journal equality including rank order. financial.py tests economic examples'
        elif not added:why='Non-null value not established by this scan'
        elif route in ('dhan','wide','option'):why='Whole evidence retention in application. No generic economic grant'
        elif route=='rolling':why='Loopback HTTP, RollingEvidenceTest, independent prices size IV OI and ingestion time, immutable reference row'
        elif route.startswith('CANDLE'):why='Supplementary packet populated. ApplicationProbe checks selected decoded values'
        elif route=='calendar':why='S1 packed schedule and independent dated bounds in sessions.py. No automatic QFAE calendar grant.'
        elif route=='selection':why='Reference fixture populated. No universal analytical use'
        else:why='Notice fixture populated. Independent control checks selected fields'
        if row['row'].startswith('PATH-') and not added:
            if route=='selection' and k.startswith('decision.contract.bindings[].'):
                why='HybridAuthority calls HistoricalContracts.at with KITE. The optional Dhan historical approval join is disabled for this branch.'
            if route=='selection' and k in ('decision.contract.instrument.createdAt','decision.contract.instrument.updatedAt','decision.contract.instrument.contractValidFrom'):
                why='HistoricalContracts.read deliberately supplies null here. Read authority from the effective interval on the binding.'
            if k.endswith('.contractValidFrom'):
                why='No independent valid-from value on this instrument. Approval and binding dates cannot be substituted.'
            if route=='option' and k=='observations':
                why='Empty list on vendor option product. The provider leg is evidence in data.result.providerLeg.'
            if route=='option' and k.endswith('underlying.instrument.contractValidTo'):
                why='This spot underlying has no contract expiry. No end date assumed.'
            if route in ('dhan','wide') and k=='observations[].revises':
                why='No explicit delivery revision in this ordinary or wide group. A repeated trade is not a correction.'
            if route=='history' and k.startswith('request.'):
                why='Fixed-bar notice, quarantine-only request field. Use the reviewed OHLCV and OI payload.'
            if route=='quarantine' and k=='request.conflict':
                why='No competing fixed-history candidate in this accepted quarantine request.'
            if route=='interruption' and k=='missingCount':
                why='Unknown by contract for an unwitnessed interval. Never infer count from elapsed time.'
            if route=='option' and 'underlying.instrument.' in k and k.split('.')[-1] in ['strikePrice','optionType','expiryDate']:
                why='Inapplicable to the synthetic spot underlying. Option leg separately bound.'
            if route=='wide' and k in ['binding.instrument.optionType','binding.instrument.strikePrice']:
                why='Inapplicable to futures book at these bindings. No evidence for optional option metadata here.'
            if route in ('selection','wide','dhan') and '.clocks.' in k:
                why='No such provider clock witnessed on this group. Do not substitute receipt time.'
        types=sorted(set(type(v).__name__ for v in vs))
        stats[why]+=1
        writer.writerow([row['row'],route,k,row['item'],row['disposition'],destination(k) if matched else row['financial state'],
                         added,vs.count(None),matched,why,','.join(types)]+[row[x] for x in inherited])
print(dict(stats))

# Keep discovered leaves distinct from the fixed, reviewed 1,055-row denominator.
if len(sys.argv)>7:
    original={(v['route'],v['path']) for v in rows if v['row'].startswith('PATH-')}
    observed={k for k,v in values.items() if v}
    extra=out.with_name(out.stem+'-supplemental.tsv')
    with extra.open('x',encoding='utf8',newline='') as f:
        w=csv.writer(f,delimiter='\t',lineterminator='\n')
        w.writerow(['source','path','types','nonnull','null','handling','verification'])
        for route,k in sorted(observed-original):
            seen=values[route,k]
            witness='Decision export only, no serving inference'
            use='Control-plane metadata only'
            if route=='calendar':
                use='Schedule exception, retain event, time and uncertainty'
                witness='sessions.py / dated fixture, open end remains null'
            elif route=='wide':
                assert k=='observations[].fields.DAY_CLOSE.number' and seen==[Decimal('97.25')]*5
                use='Native INR reference only, no new trade'
                witness='Five FULL CE packets, financial.py byte 50 and readback.py SQL value'
            elif k.startswith('decision.selection.selected.DAY.'):
                use='Kite reference group only. Keep clock and delivery distinct from price.'
                witness='Members.java, six reference decisions including CE with DAY'
                leaf=k.rsplit('.',1)[-1]
                if leaf in ['number','unit','source','providerUpdate']:
                    expected={'unit':'INR','source':'KITE','providerUpdate':None}
                    if leaf=='number':
                        amount={'OPEN':98,'HIGH':110,'LOW':90,'PRIOR_CLOSE':97}[k.split('.')[-2]]
                    else:amount=expected[leaf]
                    assert seen and all(v==amount for v in seen)
            elif k.startswith('decision.selection.withheld.'):
                assert set(seen)=={'NO_QUALIFIED_OBSERVATION'}
                use='No current reference for this group'
                witness='Exact reason checked in hybrid export'
            elif k.startswith('decision.specialist.'):
                use='Requested capacity, excludes simultaneous specialist authority'
                expected={'provider':['DHAN']*2,'simultaneous':[False]*2,'status':['UNAVAILABLE']*2,
                          'requested':[20,200],'unit':['INR_PROVIDER_QUANTITY_ORDERS']*2}
                assert Counter(seen)==Counter(expected[k.rsplit('.',1)[1]])
                witness='Both withheld depth decisions checked'
            else:
                assert route=='selection' and (k.startswith('policy.') or k in ('recordedAt','decision.kiteSession')),k
            w.writerow([route,k,','.join(sorted(set(type(v).__name__ for v in seen))),
                        sum(v is not None for v in seen),seen.count(None),use,witness])
    print('Additional leaves including policy metadata', len(observed-original))
