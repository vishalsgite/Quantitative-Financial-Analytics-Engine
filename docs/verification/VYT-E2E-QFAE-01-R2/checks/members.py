"""Request all six initial hybrid decisions, a dated option day quote and last-observed gap evidence.
Use bridge.py's arguments, optionally ending with wide or automatic.
The automatic rehearsal also requests the independent Kite OI reference on calls.
"""
import subprocess,sys
from pathlib import Path
assert __debug__ and len(sys.argv) in (6,7)
work=Path(sys.argv[4]).resolve()
assert not work.is_relative_to(Path.cwd())
root=Path(__file__).resolve().parent
driver=(root/'bridge.py').read_text(encoding='utf8')
edit="(driver/'Continuous.java.inc').write_text(code,encoding='utf8')"
assert driver.count(edit)==1
driver=driver.replace(edit,"""\
for marker,addition in [
    ('        "marketdata.hybrid.rules[4].price=DHAN",','        "marketdata.hybrid.rules[4].day=KITE",'),
    ('            JsonNode doc=authority.current(token,key);',
     '            java.nio.file.Files.writeString(java.nio.file.Path.of("members.tsv"), token+" "+Instant.now()+" "+doc+System.lineSeparator(),java.nio.file.StandardOpenOption.CREATE,java.nio.file.StandardOpenOption.APPEND);')]:
    writer="(out/name).write_text(test,encoding='utf8')"
    assert script.count(writer)==1
    script=script.replace(writer, "assert test.count("+repr(marker)+")==1\\ntest=test.replace("+repr(marker)+","+repr(marker+'\\n'+addition)+")\\n"+writer)
(driver/'driver.py').write_text(script,encoding='utf8')
gap='            gap.put("id",incident)'
assert code.count(gap)==1
code=code.replace(gap,'            gap.put("lastObservedAt",stamp.toString());\\n'+gap)
key='                p.send(new ProducerRecord<>(NOTICE,"gateway/1",gap.toString())).get();'
assert code.count(key)==1
code=code.replace(key,key+'\\n                Files.writeString(dir.resolve("gap.json"),gap.toString());')
"""+edit)
# Optional second population. Generate wide option quantities on the input wire.
# Retain every existing assertion and adjust only expectations caused by that new input.
if sys.argv[6:]==['automatic']:
    # The passive cadence run has no explicit commands or gateway notice injection.
    driver=driver[:driver.index("gap='            gap.put")]+driver[driver.index(edit):]
    for name in ['redis.inc','automatic.inc']:
        marker='Path(__file__).resolve().with_name("'+name+'")'
        if marker not in driver:
            marker=marker.replace('"',"'")
        assert driver.count(marker)==1
        driver=driver.replace(marker,'Path('+repr(str(root/name))+')')
    marker='        "marketdata.hybrid.rules[4].day=KITE",'
    assert driver.count(marker)==1
    driver=driver.replace(marker, marker+'\\n        "marketdata.hybrid.rules[4].oi=KITE",')
elif sys.argv[6:]:
    assert sys.argv[6:]==['wide']
    sys.argv.pop()
    patch=[
        ('id==21 && i==4?-1:11+i', '(id==21 || id==31 || id==32) && i==4?-1:11+i'),
        ('event.at("/data/security").asInt()==21;', 'java.util.Set.of(21,31,32).contains(event.at("/data/security").asInt());'),
        ('ids[n-1]==21 && rank==4', 'java.util.Set.of(4,5,6,8,9,10,11,12,13).contains(n) && rank==4'),
        ('dhanCount==19 ? 3 : dhanCount-12,wideCount', 'java.util.Map.of(13,3,14,4,15,5,19,9).get(dhanCount).intValue(),wideCount')]
    writer="(out/name).write_text(test,encoding='utf8')"
    update=''.join(f'assert test.count({old!r})==1\ntest=test.replace({old!r},{new!r})\n' for old,new in patch)
    assert driver.count(edit)==1
    driver=driver.replace(edit,
        f'assert script.count({writer!r})==1\nscript=script.replace({writer!r},{update+writer!r})\n'
        "(driver/'driver.py').write_text(script,encoding='utf8')\n"+edit)
    oracle="""d=distinct(rows('dhan')+rows('wide'),lambda v:v['delivery'])"""
    checks="""
assert len(rows('dhan'))==11 and len(rows('wide'))==9 and len(d)==20
assert Counter(doc['data']['security'] for doc in rows('wide'))=={21:3,31:5,32:1}
for doc in rows('wide'):
    security=doc['data']['security']
    instrument=doc['binding']['instrument']
    assert doc['schema']==2
    if security in (31,32):
        assert instrument['optionType']==('CE' if security==31 else 'PE')
        assert instrument['strikePrice']==D('25000.00')
    else:
        assert instrument['optionType'] is None and instrument['strikePrice'] is None
"""
    for orig,repl in [(oracle,oracle+checks),('(sec,i)==(21,4)','sec in (21,31,32) and i==4')]:
        write="(driver/'financial.py').write_text(financial,encoding='utf8')"
        assert driver.count(write)==1
        driver=driver.replace(write,f'assert financial.count({orig!r})==1\nfinancial=financial.replace({orig!r},{repl!r})\n'+write)
scratch=work.with_name(work.name+'-variant.py')
with scratch.open('x',encoding='utf8') as f:f.write(driver)
subprocess.run([sys.executable,'-B',scratch,*sys.argv[1:]],check=True)
