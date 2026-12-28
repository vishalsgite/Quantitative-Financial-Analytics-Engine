"""Supplement the existing committed Kafka volatility test with V26 SQL and listener replacement."""
from pathlib import Path
import os
import re
import subprocess as sp
import sys

root=Path.cwd()
here=Path(__file__).resolve().parent
work=Path(sys.argv[1]).resolve()
cp=Path(sys.argv[2]).resolve(strict=True)
url=sys.argv[3]
assert __debug__ and not work.is_relative_to(root)
assert re.fullmatch('jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test',url)
work.mkdir()
test=(root/'src/test/java/com/qfae/ingestion/shadow/VolatilityCertificationKafkaTest.java').read_text(encoding='utf8')
test=test.replace('VolatilityCertificationKafkaTest','RealizedWitness')
def extend(old,new):
    global test
    assert test.count(old)==1,old
    test=test.replace(old,new)
extend('class RealizedWitness {','class RealizedWitness {\n'+(here/'Realized.java.inc').read_text(encoding='utf8'))
extend('names.addAll(cuts.all());','names.addAll(cuts.all()); names.add(RevisionQueueTest.TOPIC); names.add("mbdc.market.notice.v1");')
extend('var readTopics = List.of(','''try (var sql=new Projection(servers,namespace,deployment,cuts.volatility(),state)) {
                var readTopics = List.of(''')
extend('var advanced = attestor.sample(','''sql.check(capture,false);
                        sql.close();
                        var advanced = attestor.sample(''')
extend('assertThat(capture.eligible()).isEqualTo(5);','''assertThat(capture.eligible()).isEqualTo(5);
                        sql.boot();
                        sql.until(capture.results.size());''')
extend('workOffsetLag);','''workOffsetLag);
                sql.check(capture,true);
                sql.scope(capture,first);
                }''')
src=work/'RealizedWitness.java'
src.write_text(test,encoding='utf8')
args=work/'args'
args.write_text(cp.read_text().replace('-cp "', '-cp "'+work.as_posix()+os.pathsep))
sp.run(['javac','-proc:none','-encoding','UTF-8','@'+str(cp),'-d',work,src],check=True)
sp.run(['java','-XX:ActiveProcessorCount=3','-Xmx640m','-Duser.timezone=UTC','-Djava.net.preferIPv4Stack=true',
        '-Dqfae.chain.projection-test=true','-Dqfae.chain.jdbc-url='+url,'@'+str(args),
        'com.qfae.ingestion.shadow.RealizedWitness',work],check=True,timeout=260)
