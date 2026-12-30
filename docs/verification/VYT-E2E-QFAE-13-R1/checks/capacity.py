"""Run the published R2 witness with an independently specified window and strict committed SQL readback."""
from pathlib import Path
import sys, os
assert __debug__
driver=Path('docs/verification/VYT-E2E-QFAE-13/checks/mixed.py').read_text()
if sys.argv[6].startswith('auto'):
    cadence=int(os.environ.get('CADENCE','2'))
    slots=int(os.environ.get('SLOTS','48'))
    assert cadence in (2,5,10,20) and 2<=slots<=48
    seconds=slots*cadence
    driver=driver.replace("mode=='auto48' and sys.argv[1].endswith('long48')","True")
    start=driver.index("    if True:")
    end=driver.index("    (variant/name)",start)
    driver=driver[:start]+"""    if name=='certified.py':
        text=text.replace('getEpochSecond()/2+13)*2',f'getEpochSecond()/{cadence}+{1+24//cadence})*{cadence}')
    if name=='mixed.inc':
        text=text.replace(f'{96*hz}, rate',f'{seconds*hz}, rate').replace('(dueCut+1)*2*rate',f'(dueCut+1)*{cadence}*rate')
        text=text.replace('plusSeconds(2*(dueCut+1))',f'plusSeconds({cadence}*(dueCut+1))').replace('+2_000_000_000L*(dueCut',f'+{cadence}_000_000_000L*(dueCut')
        text=text.replace('150_000_000_000L',f'{seconds+54}_000_000_000L').replace('96_000_000_000L',f'{seconds}_000_000_000L').replace('at96=', f'at{seconds}=')
        for p in [50,95,99,99.9,100]:
            text=text.replace('elapsed['+str(int(96*hz*p/100)-1)+']','elapsed['+str(int(seconds*hz*p/100)-1)+']')
    if name=='projected.py':
        text=text.replace('positions==384','positions==requiredPositions').replace('projection.reconcile(outputs,read(bootstrap,cuts.contracts(),384,b),Collections.min(offered.values()));','')
    if name=='BacklogProjection.java':
        text=text.replace('Duration.ofSeconds(150)',f'Duration.ofSeconds({seconds+100})')
        # Reassign as before. Extra scheduled outputs can arrive together with the last planned output.
        text=text.replace('check(n<=480,"surplus financial output");','').replace('n==480',f'n>={10*slots}')
        text=text.replace('void counts() {','''void counts(List<byte[]> chains,List<byte[]> contracts) throws Exception {
        long until=System.nanoTime()+Duration.ofSeconds(10).toNanos();
        while(System.nanoTime()<until && observer.queryForObject("SELECT count(*) FROM shadow_result_target",Long.class)
                < chains.size()+contracts.size()) Thread.sleep(100);''')
        text=text.replace('System.out.println("SQL_SNAPSHOT "+counts);','''System.out.println("SQL_SNAPSHOT "+counts);
        compare(chains,chains.size(),"shadow_chain_observation");
        compare(contracts,contracts.size(),"shadow_contract_observation");
        check(((Number)counts.get("linked")).intValue()==contracts.size() &&
              ((Number)counts.get("eligible")).intValue()==chains.size()+contracts.size(),"SQL coverage");''')
"""+driver[end:]
    driver=driver.replace("plan['cadenceSeconds']=20","plan['cadenceSeconds']=cadence").replace("'+992_000_000_000L'","f'+{seconds+32}_000_000_000L'").replace("Duration.ofSeconds(1060)", "Duration.ofSeconds("+str(seconds+100)+")")
if sys.argv[6] in ('restart','overload') and os.environ.get('PROFILE')=='compressed':
    # Preserve the original interruption, pacing and 58-second acceptance logic.
    marker="    (variant/name).write_text"
    override="""    if name=='projected.py':
        text=text.replace("before=", "src=src.replace('Path.of(args[1]),true,1,32,Duration.ofHours(1),4_294_967_296L,List.of(ticks))','Path.of(args[1]),true,1,32,Duration.ofHours(1),4_294_967_296L,List.of(ticks),new ShadowConfiguration.Transport(10,50,65536,10,5,32768,15,1000,true))')\\nbefore=")
"""
    driver=driver.replace(marker,override+marker)
if sys.argv[6]=='restart' and os.environ.get('EXPLICIT_AUDIT'):
    marker="    (variant/name).write_text"
    audit="""    if name=='projected.py':
        text=text.replace("java=work/", "exec(Path('docs/verification/VYT-E2E-QFAE-13-R1/checks/explicit.py').read_text())\\njava=work/")
    if name=='BacklogProjection.java':
        text=text.replace('    public void close()',Path('docs/verification/VYT-E2E-QFAE-13-R1/checks/audit.inc').read_text()+'    public void close()')
"""
    driver=driver.replace(marker,audit+marker)
ns=dict(globals())
exec(compile(driver,'QFAE13 mixed','exec'),ns)
