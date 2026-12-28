"""Execute ShadowLoadTest on a moving source clock. Keep the original controls and deadline."""
import sys
import subprocess as sp
import os
from pathlib import Path

scratch=Path(sys.argv[1]).resolve()
report=Path(sys.argv[2]).resolve(strict=True)
count=int(sys.argv[3])
rate=int(sys.argv[4])
assert __debug__ and 0<count<=60000 and 0<rate<=1000
assert not scratch.is_relative_to(Path.cwd())
scratch.mkdir(exist_ok=False)
original=Path('src/test/java/com/qfae/ingestion/shadow/ShadowLoadTest.java').read_text(encoding='utf8')
def patch(key,value):
    global original
    assert original.count(key)==1
    original=original.replace(key,value)
patch("class ShadowLoadTest {",'''public class MovingLoad {
    public static void main(String[] args) throws Exception {
        var runner=new MovingLoad();
        runner.state=Path.of(args[0]);
        runner.pacedSpotFanoutReachesBothShards();
    }
    static java.time.Instant expected(int i) {
        return java.time.Instant.parse("2026-12-10T04:15:02Z").plusMillis(2L*(i/2));
    }''')
patch("            events.add(JSON.writeValueAsBytes(fixture));",'''            var stamp=expected(i);
            var p=(ObjectNode)fixture.get("payload");
            metadata.put("timestamp",stamp.plusMillis(250).toString());
            p.put("exchangeTimestamp",stamp.toString());
            p.put("systemIngressTimestamp",stamp.plusMillis(100).toString());
            p.put("lastTradedTimestamp",stamp.minusMillis(400).toString());
            ((ObjectNode)p.at("/marketDepth/bids/0")).put("quantity",10+i%53);
            p.put("totalVolume",1200+i%5000);
            events.add(JSON.writeValueAsBytes(fixture));''')
key='assertThat(((CanonicalObservation.Quote)row.body()).lastPrice()).isEqualByComparingTo("101.05");'
patch(key,key+'''
                            var body=(CanonicalObservation.Quote)row.body();
                            assertThat(row.clocks().marketAt()).isEqualTo(expected(at));
                            assertThat(body.marketDepth().bids().getFirst().quantity()).isEqualTo(10+at%53);
                            assertThat(body.totalVolume()).isEqualTo(1200L+at%5000);''')
p=scratch/'MovingLoad.java'
p.write_text(original,encoding='utf8')
cp=report.read_text().replace('-cp "', '-cp "'+scratch.as_posix()+os.pathsep)
(scratch/'args').write_text(cp)
sp.run(['javac','-proc:none','-encoding','UTF-8','@args','-d','.',p],check=True,cwd=scratch)
sp.run(['java','-Xmx880m','-XX:ActiveProcessorCount=6','-Duser.timezone=UTC',
        f'-Dqfae.shadow.load-count={count}',f'-Dqfae.shadow.load-rate={rate}',
        '@args','com.qfae.ingestion.shadow.MovingLoad',scratch],check=True,cwd=scratch)
