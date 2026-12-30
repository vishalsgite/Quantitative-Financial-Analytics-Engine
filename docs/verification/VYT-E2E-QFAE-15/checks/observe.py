from pathlib import Path
import os,json
exec(Path('docs/verification/VYT-E2E-QFAE-13-R1/checks/observe.py').read_text())
s=s.replace('if(times.putIfAbsent(key,System.nanoTime())!=null)', 'System.out.println("COMMITTED_BY "+node.get("eventId").asText()+" "+Instant.now()); if(times.putIfAbsent(key,System.nanoTime())!=null)')
if os.environ.get('ROSTER'):
    entries=json.loads((Path(os.environ['ROSTER'])/'fixture.json').read_bytes())['references']['entries']
    order=sorted(entries,key=lambda x:x['binding']['providerToken'])
    terms=[x['binding']['providerToken'] for x in order]
    exps=sorted(set(r['expiresAt'] for r in order if r['expiresAt']))
    slotsByRole=[1 if r['binding']['product']=='SPOT' and r['binding']['underlyingId']!=order[0]['binding']['underlyingId']
                 else 0 if r['binding']['product']!='OPTION' else 3 if r['expiresAt']==exps[0] else 9 for r in order]
    assert len(exps)==2 and slotsByRole.count(1)==1
    cycle=list(range(len(order)))
    if os.environ.get('CONCENTRATE'):
        atm=sorted({r['binding']['strike'] for r in order if r['binding']['strike']})
        cycle += [i for i,r in enumerate(order) if r['binding']['strike']==atm[len(atm)//2]]*int(os.environ['CONCENTRATE'])
    shape=[slotsByRole[i] for i in cycle]
    def java(a):return ','.join(map(str,a))
    s=s.replace('257,513,1026,1282,1538,1794,2050,2306,2562,2818,3074',java(terms))
    s=s.replace('size()==11','size()=='+str(len(terms)))
    for a in ['n','i']:s=s.replace('roster.get('+a+'%11)','roster.get(index('+a+'))')
    s=s.replace('n%11','role(n)')
    s=s.replace('int contexts=total/11*3+Math.min(3,total%11);','int contexts=(int)java.util.stream.IntStream.range(0,total).filter(n->role(n)<3).count();')
    s=s.replace('int vixContexts=total/11+(total%11>=2?1:0);','int vixContexts=(int)java.util.stream.IntStream.range(0,total).filter(n->role(n)==1).count();')
    s=s.replace('public static void main(String[] args)',f'''static final int[] ORDER={{{java(cycle)}}}, ROLES={{{java(shape)}}};
    static int index(int n) {{return ORDER[n%ORDER.length];}}
    static int role(int n) {{return ROLES[n%ROLES.length];}}
    public static void main(String[] args)''')
