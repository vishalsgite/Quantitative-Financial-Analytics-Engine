"""Derive isolated drivers from the published R2 load, leaving the original tests unchanged."""
from pathlib import Path
import subprocess as sp,sys
assert __debug__
root=Path.cwd()/'docs/verification/VYT-E2E-QFAE-01-R2/checks'
out=Path(sys.argv[1]).resolve()
assert not out.is_relative_to(Path.cwd()/'src') and not out.exists()
out.mkdir()
variant=out.with_name(out.name+'-harness')
variant.mkdir()
mode=sys.argv[6]
for name in ('mixed.inc','BacklogProjection.java','projected.py','mixed.py','certified.py'):
    text=(root/name).read_text(encoding='utf8').replace('not work.is_relative_to(Path.cwd())','not work.is_relative_to(Path.cwd()/"src")')
    if mode.startswith('auto'):
        if name=='BacklogProjection.java':
            label='    public void close()'
            assert text.count(label)==1
            text=text.replace(label,"""    void counts() {
        var counts=observer.queryForMap("select (select count(*) from shadow_chain_observation) chains,"+
                "(select count(*) from shadow_contract_observation) contracts,(select count(*) from shadow_result_target) eligible,"+
                "(select count(*) from shadow_chain_observation c cross join lateral jsonb_array_elements(c.payload#>'{payload,legs}') leg "+
                "join shadow_contract_observation k on k.chain_event_id=c.event_id and k.contract_id=(leg->>'contract')::uuid "+
                "and k.payload->'contract'=leg where k.payload->>'chainRevisionId'=c.payload->>'revisionId' "+
                "and k.payload->>'marketCut'=c.payload->>'cutoffAt') linked");
        System.out.println("SQL_SNAPSHOT "+counts);
    }

"""+label)
        if name=='mixed.inc':
            hz=int(mode[4:])
            assert hz in (48,96,240,480,1000)
            text=text.replace('60_000, rate=1000',f'{96*hz}, rate={hz}')
            text=text.replace('t.plusMillis(n%rate)','t.plusMillis((n%rate)*1000L/rate)').replace('1_000_000L*n','1_000_000_000L*n/rate')
            text=text.replace('frontier>=(dueCut+1)*rate','frontier>=(dueCut+1)*2*rate')
            start=text.index('                        var t=start.plusSeconds(dueCut)')
            end=text.index('                        dueCut++;',start)
            text=text[:start]+'''                        var t=start.plusSeconds(2*(dueCut+1));
                        for(var schedule:manifest.autoCuts()) {
                            var req=schedule.at(plan.epoch(),manifest.references().generation(),t);
                            offered.put(t+"|"+schedule.expiry(),initial+2_000_000_000L*(dueCut+1));
                            expected.computeIfAbsent(t,key->new HashSet<>()).add(schedule.expiry());
                            submitted.put(req.id().toString(),req);
                        }
'''+text[end:]
            text=text.replace('60000 journals','"+total+" journals').replace('at60=','at96=').replace('<=60_000_000_000L','<=96_000_000_000L')
            for p,i in [(50,29999),(95,56999),(99,59399),(99.9,59939),(100,59999)]:
                text=text.replace('elapsed['+str(i)+']','elapsed['+str(int(96*hz*p/100)-1)+']')
        if name=='certified.py':
            text=text.replace("s=replace(s,'cuts.requests(),0,knowledge','cuts.admissions(),0,knowledge')","assert 'cuts.requests(),0,knowledge' not in s")
            text=text.replace('Instant.now().plusSeconds(25).truncatedTo(java.time.temporal.ChronoUnit.SECONDS)','Instant.ofEpochSecond((Instant.now().getEpochSecond()/2+13)*2)')
            text=text.replace('.buildCuts(cuts,worker,List.of(),List.of(),true,ticks)', '.buildCuts(cuts,worker,manifest.autoCuts(),List.of(),true,ticks)')
            text=text.replace('save(\'mixed.py\',driver)', '''driver=driver.replace("out=work.with_name", "exec(Path(sys.argv[1]).with_name(Path(sys.argv[1]).name+'-harness').joinpath('observe.py').read_text())\\nout=work.with_name")
save('mixed.py',driver)''')
    if mode=='auto48' and sys.argv[1].endswith('long48'):
        if name=='certified.py':
            text=text.replace('getEpochSecond()/2+13)*2','getEpochSecond()/20+2)*20')
            text=text.replace('manifest.autoCuts(),List.of(),true','manifest.autoCuts(),List.of(),true')
        if name=='BacklogProjection.java':
            text=text.replace('Duration.ofSeconds(150)','Duration.ofSeconds(1060)')
        if name=='mixed.inc':
            text=text.replace('4608, rate','46080, rate').replace('(dueCut+1)*2*rate','(dueCut+1)*20*rate')
            text=text.replace('plusSeconds(2*(dueCut+1))','plusSeconds(20*(dueCut+1))').replace('+2_000_000_000L*(dueCut','+20_000_000_000L*(dueCut')
            text=text.replace('150_000_000_000L','1050_000_000_000L').replace('96_000_000_000L','960_000_000_000L').replace('at96=', 'at960=')
            for p in [50,95,99,99.9,100]:
                text=text.replace('elapsed['+str(int(4608*p/100)-1)+']','elapsed['+str(int(46080*p/100)-1)+']')
    (variant/name).write_text(text,encoding='utf8')
if mode.startswith("auto"):
    observer=Path(__file__).with_name('observe.py').read_text()
    if mode=='auto48' and sys.argv[1].endswith('long48'):
        import json,shutil
        src=Path(sys.argv[2])
        observed=variant/'inputs'
        observed.mkdir()
        config=json.loads((src/'fixture.json').read_text())
        for plan in config['autoCuts']:plan['cadenceSeconds']=20
        (observed/'fixture.json').write_text(json.dumps(config))
        shutil.copy(src/'marketdata.ticks.normalized.json',observed)
        sys.argv[2]=str(observed)
        observer=observer.replace('+128_000_000_000L','+992_000_000_000L')
        observer+='\ns=s.replace("Duration.ofSeconds(180)","Duration.ofSeconds(1060)")\n'
    (variant/'observe.py').write_text(observer,encoding='utf8')
    sys.argv[6]='overload'
cmd='projected.py' if mode in ('burst','overlap') else 'certified.py'
if mode=='burst':sys.argv[6]='overload'
sp.run([sys.executable,'-B',variant/cmd,*sys.argv[1:]],check=True)
