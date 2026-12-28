"""Run the read-only packaged MBDC hybrid harness and QFAE together on one embedded broker."""
from pathlib import Path
import os
import sys
import subprocess as sp
import shutil
import zipfile
import xml.etree.ElementTree as ET

here = Path(__file__).resolve().parent
prior = here.parents[1]/"VYT-E2E-QFAE-01/checks"
q = here.parents[3]
root, day, bss, out = [Path(x).resolve(strict=i<3) for i,x in enumerate(sys.argv[1:5])]
url = sys.argv[5]
assert __debug__ and not any(out.is_relative_to(d) for d in [q,root,day,bss.parent])
assert (day/'BOOT-INF/classes').is_dir() and bss.is_file()
out.mkdir(parents=True, exist_ok=False)
env = {k:v for k,v in os.environ.items() if k.upper() in (
    "USERPROFILE LOCALAPPDATA APPDATA PATH JAVA_HOME SYSTEMROOT SYSTEMDRIVE HOMEPATH HOMEDRIVE "
    "TEMP TMP USERNAME PROGRAMFILES NUMBER_OF_PROCESSORS OS PATHEXT WINDIR COMSPEC").split()}
report = next((q/"target/surefire-reports").glob("TEST-*.xml"))
paths = [Path(p).resolve(strict=True) for p in ET.parse(report).find(
    ".//property[@name='java.class.path']").get("value").split(os.pathsep) if p]
assert paths[:2] == [q/"target/test-classes",q/"target/classes"]
jar = Path(shutil.copyfile(next((q/"target").glob("*.jar")),out/"candidate.jar"))
shutil.copytree(q/"src/test/resources/revisions",out/"src/test/resources/revisions")
with zipfile.ZipFile(jar) as z:
    for n in z.namelist():
        if n.startswith("BOOT-INF/classes/"):
            z.extract(n,out)
qa = out/'qargs'
qa.write_text('-cp "'+os.pathsep.join(p.as_posix() for p in (
    out,out/'BOOT-INF/classes',paths[0],*paths[2:]))+'"')
original = (prior/'ApplicationProbe.java').read_text(encoding='utf8')
probe = original[:original.index('    static void setup()')]
probe += original[original.index('    static void boot('):original.index('    static final Map')]
probe = probe.replace('mbdc.dhan.observations.v1','fixture.dhan').replace('mbdc.dhan.observations.v2','fixture.wide')
probe = probe.replace('chain-cuts-enabled=false','chain-cuts-enabled=true')
probe = probe.replace('"--qfae.shadow.chain-causal-enabled=false",','''"--qfae.shadow.chain-causal-enabled=false",
                "--qfae.shadow.chain-projection-enabled=true","--qfae.shadow.chain-projection-topic="+CUT.observations(),
                "--qfae.revisions.enabled=true","--qfae.revisions.servers="+brokers,
                "--qfae.revisions.topic="+NS+".v1-revisions",''')
probe = probe.replace('"marketdata.ticks.normalized","marketdata.candles.1m","marketdata.candles.corrected"','"marketdata.ticks.normalized"')
probe += (here/'Continuous.java.inc').read_text(encoding='utf8')
(out/'ApplicationProbe.java').write_text(probe,encoding='utf8')
sp.run(['javac','-encoding','UTF-8','-proc:none','-d',out,'@'+str(qa),out/'ApplicationProbe.java'],check=True,cwd=out,env=env)
arg=out/'args'
cp=(day/'args').read_text()
assert cp.startswith('-cp "'+day.as_posix()+os.pathsep)
arg.write_text(cp.replace('-cp "', '-cp "'+out.as_posix()+os.pathsep))
# Keep producer-side assertions in the read-only upstream fixture. Add three side effects in a scratch copy.
upstream=(root/'src/test/java/com/marketdata/historical/archive/MarketReviewTest.java').read_text(encoding='utf8')
def link(marker,addition):
    global upstream
    assert upstream.count(marker)==1,marker
    upstream=upstream.replace(marker,marker+"\n"+addition)
upstream=upstream.replace('class MarketReviewTest {','class FreshMarketReviewTest {')
link('class FreshMarketReviewTest {',(here/'FreshReview.java.inc').read_text(encoding='utf8'))
link('assertEquals(replay,f.tx.execute(s->store.apply(p.id())));','            handoff(f,"history",root,p.id(),false);')
link('assertEquals(2,db.queryForObject("SELECT count(*) FROM market_revision",Integer.class));',
     '            handoff(f,"withdraw",root,withdraw.id(),false);')
link('assertEquals(2,db.queryForObject("SELECT count(*) FROM market_tick_observations",Integer.class));',
     '            handoff(f,"quarantine",root,p.id(),true);')
shutil.copytree(root/'src/main/resources/db/migration',out/'src/main/resources/db/migration')
(out/'FreshMarketReviewTest.java').write_text(upstream,encoding='utf8')
sp.run(['javac','-proc:none','-encoding','UTF-8','-d',out,'@'+str(arg),out/'FreshMarketReviewTest.java'],cwd=out,env=env,check=True)
audit=root/'docs/verification/VYT-E2E-10A/rehearsal/Audit.java'
name='HybridGatewayTest.java'
test=(root/'src/test/java/com/marketdata'/name).read_text(encoding='utf8')
def patch(old,new):
    global test
    assert test.count(old)==1,old
    test=test.replace(old,new)
# The upstream cron reconciles every third IST minute. The fixture owns a temporary manual
# roster during its one-minute candle. Choose a complete minute that can finish before that scan.
patch('        // The first partial minute cannot have complete mapping authority.', '''
        var zone=ZoneId.of("Asia/Kolkata");
        var ready=java.time.ZonedDateTime.now(zone);
        if (ready.plusMinutes(1).getMinute()%3==2)
            await().atMost(Duration.ofSeconds(65)).until(() ->
                    java.time.ZonedDateTime.now(zone).getMinute()!=ready.getMinute());
        // The first partial minute cannot have complete mapping authority.''')
patch('                .until(() -> !Instant.now().isBefore(start));','''                .until(() -> !Instant.now().isBefore(start));
        if (start.atZone(zone).getMinute()%3==0)
            await().atMost(Duration.ofSeconds(8)).until(() -> Instant.now().isAfter(start.plusSeconds(3)));''')
extra=[(1794+i*256, 7+i, 'R'+str(i), i>=4,25000+[-50,-50,50,50,0,0][i],['CE','PE'][i%2]) for i in range(6)]
listings=''.join('                            %s,%s,%s,ROOT,0,%s,%s,0.05,65,%s,NFO-OPT,NFO\n' %
    (token,ex,sym,'%2$s' if later else '%1$s',strike,side) for token,ex,sym,later,strike,side in extra)
patch('                            1793,7,',listings+'                            1793,7,')
patch('""".formatted(EXPIRY));','""".formatted(EXPIRY,EXPIRY.plusDays(7)));')
patch('        syntheticSession(db);','''        syntheticSession(db);
        int[] extra={1794,2050,2306,2562,2818,3074};
        var args=new java.util.ArrayList<>(java.util.List.of(
            java.nio.file.Path.of(System.getProperty("java.home"),"bin","java").toString(),
            "-Xmx280m","-XX:ActiveProcessorCount=2","-Duser.timezone=UTC","@qargs",
            "com.qfae.ingestion.shadow.ApplicationProbe",System.getProperty("observer.jar"),
            System.getProperty("observer.url"),broker.getBrokersAsString(),EXPIRY.toString()));
        for(int token:java.util.stream.IntStream.concat(java.util.Arrays.stream(TOKENS),java.util.Arrays.stream(extra)).toArray())
            args.add(token+"="+mappings.live(token,false).orElseThrow().canonical());
        var observer=new ProcessBuilder(args).redirectErrorStream(true).redirectOutput(new File("observer.log")).start();
        try {
        waitSignal(observer,"started");''')
patch('    }\n    static ByteBuffer side(','''        java.nio.file.Files.createFile(java.nio.file.Path.of("original"));
        waitSignal(observer,"restarted");
        heartbeat.recordActivity(primary.getConnectionId());
        for(int i=0;i<extra.length;i++) {
            var t=Instant.now();
            var b=mappings.live(extra[i],false).orElseThrow();
            subscriptions.upsert(new SubscriptionRecord(UUID.randomUUID(),extra[i],"R"+i,"NFO",
                SubscriptionMode.FULL,SubscriptionStatus.DISPATCHED,SubscriptionPriority.MANUAL_AD_HOC,id,"fixture",
                t,t,null,null,b.master(),null,null,null,null,b.segment(),0,null,null,null,null,SubscriptionMode.FULL));
        }
        int stamp=(int)Instant.now().getEpochSecond();
        byte[] base=kite(stamp);
        int[] prices={12800,7800,7800,12800,15000,15000};
        ByteBuffer packet=ByteBuffer.allocate(2+34+8*186).putShort((short)9).put(base,2,34)
            .put(base,base.length-2*186,2*186);
        for(int i=0;i<extra.length;i++) {
            int at=packet.position();
            packet.put(base,base.length-186,186).putInt(at+2,extra[i]).putInt(at+6,prices[i]);
            packet.putInt(at+14,prices[i]).putInt(at+30,prices[i]).putInt(at+34,prices[i]+100)
                .putInt(at+38,prices[i]-100).putInt(at+42,prices[i]);
            for(int rank=0;rank<10;rank++)
                packet.putInt(at+6+64+rank*12,prices[i]+(rank<5 ? -5*(rank+1) : 5*(rank-4)));
        }
        ingress.handleIncomingBinaryFrame(packet.array(),id);
        java.nio.file.Files.writeString(java.nio.file.Path.of("injected"),String.valueOf(stamp));
        await().atMost(Duration.ofSeconds(45)).until(() -> db.queryForObject(
                "SELECT count(*) FROM market_tick_deliveries",Integer.class)==17);
        assertTrue(observer.waitFor(125,java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(0,observer.exitValue());
        } finally {
            if(observer.isAlive()){
                java.nio.file.Files.writeString(java.nio.file.Path.of("cancel"),"cancel");
                if (!observer.waitFor(30,java.util.concurrent.TimeUnit.SECONDS)) {
                    observer.descendants().forEach(p -> p.destroyForcibly());
                    observer.destroyForcibly();
                }
            }
        }
    }
    static void waitSignal(Process observer,String signal) throws Exception {
        await().atMost(Duration.ofSeconds(210)).until(()->!observer.isAlive() ||
            java.nio.file.Files.exists(java.nio.file.Path.of(signal)));
        assertTrue(observer.isAlive(),"observer failed "+signal);
    }
    static ByteBuffer side(''')
test=test.replace('new File("observer.log")','new java.io.File("observer.log")')
patch("class HybridGatewayTest {","class HybridGatewayTest {\n"+(here/'Peer.java.inc').read_text())
patch("        try {\n        waitSignal(observer,", """        try (var networkKite=new Peer(); var networkRef=new Peer()) {
        networkDhan=networkRef;
        waitSignal(observer,""")
patch("feed.socket,frame.flip(),true","feed.socket,networkDhan.packet(frame.flip()),true")
for member in ["41,security,capacity","51,security,capacity","41,security,2"]:
    data="side(capacity,"+member+")"
    patch(data,"networkDhan.packet("+data+")")
patch("ingress.handleIncomingBinaryFrame(kite(s),id);","ingress.handleIncomingBinaryFrame(networkKite.roundTrip(kite(s)),id);")
assert test.count("ingress.handleIncomingBinaryFrame(resumed,id);")==2
test=test.replace("ingress.handleIncomingBinaryFrame(resumed,id);","ingress.handleIncomingBinaryFrame(networkKite.roundTrip(resumed),id);")
patch("ingress.handleIncomingBinaryFrame(packet.array(),id);","""try(var reconnected=new Peer()) {
            ingress.handleIncomingBinaryFrame(reconnected.roundTrip(packet.array()),id);
            assertEquals(1,reconnected.frames);
        }
        assertEquals(3,networkKite.frames);
        assertEquals(20,networkDhan.frames);
        System.out.println("JDK WS exact frame round trips KITE 3+1, DHAN 20");""")
patch("        waitSignal(observer,\"restarted\");","""        sessions.restart();
        sessions.issue(2);
        await().atMost(Duration.ofSeconds(20)).until(()->dhanAuth.hasUsableCredentials());
        assertTrue(dhanAuth.dataDenied());
        assertFalse(gateway.canConnect());
        System.out.println("Dhan replacement still fenced by independent entitlement denial");
        waitSignal(observer,"restarted");""")
key = 'authority.current(1026,key)'
sites = ['suspended', 'secondary', 'heartbeat', 'reopening', 'recovered', 'mixed',
         'denied', 'denied', 'withdrawn', 'withdrawn']
assert test.count(key) == len(sites)
parts = test.split(key)
test = parts[0] + ''.join(f'observe("{label}",{key})' + rest for label, rest in zip(sites, parts[1:]))
start = 'JsonNode doc=authority.current(token,key);'
assert test.count(start) == 1
test = test.replace(start, start + '\n            if (token==1026) observe("initial",doc);')
start = 'var mixed=receipt.at("/decision/selection");'
assert test.count(start) == 1
test = test.replace(start, start + '\n        observe("prior",authority.replay(receipt.path("decisionId").asLong()));')
start = 'static ByteBuffer side('
assert test.count(start) == 1
test = test.replace(start, r'''
    private static synchronized JsonNode observe(String label,JsonNode response) {
        var when=Instant.now();
        try {
            java.nio.file.Files.writeString(java.nio.file.Path.of("transitions.tsv"),
                    label+"\t"+when+"\t"+response+"\n",java.nio.file.StandardOpenOption.CREATE,
                    java.nio.file.StandardOpenOption.APPEND);
        } catch (IOException e) { throw new UncheckedIOException(e); }
        return response;
    }
    ''' + start)
(out/name).write_text(test,encoding='utf8')
sp.run(['javac','-proc:none','-encoding','UTF-8','-d',out,'@'+str(arg),audit,out/name],cwd=out,env=env,check=True)
sp.run(['java','-Xmx960m','-Dapi.version=1.44','-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',
        '-Disolated.test.infrastructure=true','-Dmbdc.recovery.kafka-test=true','-Dphase9.bss='+str(bss),
        '-Dobserver.jar='+str(jar),'-Dobserver.url='+url,'@'+str(arg),'Audit','com.marketdata.HybridGatewayTest'],
        cwd=out,env=env,check=True)
