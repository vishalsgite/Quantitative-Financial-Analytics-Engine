"""Generate only in new external scratch, preserving previous reproducible R1 scripts."""
from pathlib import Path
import sys
import shutil
base=Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-01-R1/checks'
out=Path(sys.argv[1]).resolve()
assert __debug__ and not out.is_relative_to(Path.cwd())
out.mkdir()
def emit(name,edits):
    s=(base/name).read_text(encoding='utf8')
    for old,new in edits:
        assert s.count(old)==1,old
        s=s.replace(old,new)
    (out/name).write_text(s,encoding='utf8')
emit('Backlog.java',[
    ('if(p!=null) p.destroyForcibly().waitFor(20,java.util.concurrent.TimeUnit.SECONDS);','''if(p!=null && p.isAlive()) {
            long start=System.nanoTime();
            check(p.destroyForcibly().waitFor(20,java.util.concurrent.TimeUnit.SECONDS) && !p.isAlive(),"worker still alive");
            System.out.println("CUT_EXIT confirmed pid="+p.pid()+" nanos="+(System.nanoTime()-start));
        }'''),
    ('if (overlapping && submitted.size()==45)', '''if (overload && submitted.size()==45) {
                    var witness=read(bootstrap,cuts.lifecycle(),1,b);
                    System.out.println("CUT_RESTART acknowledgedDispatches=90 witnessedLifecycle="+witness.size());
                    stop(b);
                    b=start(bootstrap,args,"replacement");
                }
                if (overlapping && submitted.size()==45)'''),
    ('if (!overload && submitted.size()%12==0)','if (false == (overload || overlapping) && submitted.size()%12==0)'),
    ('int completed=96-refused.size();','''check(refused.isEmpty(),"capacity refused required work");
            int completed=96-refused.size();'''),
    ('var submitted=new LinkedHashMap<String,ChainCut>();','''var submitted=new LinkedHashMap<String,ChainCut>();
            var offered=new HashMap<String,Long>();
            var watch=java.util.concurrent.CompletableFuture.supplyAsync(()-> {
                var times=new HashMap<String,Long>();
                try(var c=new KafkaConsumer<>(Map.of("bootstrap.servers",bootstrap,"enable.auto.commit",false,
                        "isolation.level","read_committed"),Serdes.String().deserializer(),Serdes.ByteArray().deserializer())) {
                    var tp=new TopicPartition(cuts.observations(),0);
                    c.assign(List.of(tp));
                    c.seek(tp,0);
                    long end=System.nanoTime()+Duration.ofSeconds(180).toNanos();
                    while(times.size()<96 && System.nanoTime()<end) {
                        for(var record:c.poll(Duration.ofMillis(100))) {
                            var node=json.readTree(record.value());
                            var key=node.path("cutoffAt").asText()+"|"+node.at("/payload/expiry").asText();
                            check(times.put(key,System.nanoTime())==null,"repeated output");
                        }
                    }
                    return times;
                } catch(Exception e) {throw new IllegalStateException(e);}
            });'''),
    ('for(int retry=0;retry<2;retry++)','''check(offered.put(t+"|"+placement.shard().expiresAt(),System.nanoTime())==null,"duplicate expectation");
                for(int retry=0;retry<2;retry++)'''),
    ('int last=2*i+1;', '''int last=2*i+1;
                    int paise=switch(token) {
                        case 1282,1538->10025;
                        case 1794,2562->12800;
                        case 2050,2306->7800;
                        case 2818,3074->15000;
                        default->throw new AssertionError("leg identity");
                    };
                    var raw=new java.math.BigDecimal(leg.required("lastTradedInrPerUnit").asText());
                    check(raw.compareTo(java.math.BigDecimal.valueOf(paise,2))==0,"LTP scaled");
                    check(leg.at("/input/delivery/frame").asLong()==last*4096+token,"delivery generation");'''),
    ('System.out.println("COLD BROKER','''var stamps=watch.get(20,java.util.concurrent.TimeUnit.SECONDS);
            check(offered.keySet().equals(stamps.keySet()),"observer missing cut");
            var nanos=offered.entrySet().stream().mapToLong(x->stamps.get(x.getKey())-x.getValue()).sorted().toArray();
            check(nanos.length==96 && nanos[0]>0,"false timing");
            System.out.println("CUT_COMMITTED_NS n=96 p50="+nanos[47]+" p95="+nanos[91]+" p99="+nanos[95]
                    +" p999="+nanos[95]+" maximum="+nanos[95]);
            System.out.println("COLD BROKER'''),
    ('var stamps=watch.get','''check(positions==384,"complete leg set");
            var stamps=watch.get''')])
shutil.copyfile(Path(__file__).resolve().with_name('custodian.py'),out/'custodian.py')
shutil.copyfile(Path(__file__).resolve().with_name('pg_cycle.py'),out/'pg_cycle.py')
emit('broker.py',[
    ("java=['java',","""binary=Path(os.environ['JAVA_HOME']).resolve(strict=True)/'bin'/('java.exe' if os.name=='nt' else 'java')
assert binary.is_file() and binary.with_name('javac.exe' if os.name=='nt' else 'javac').is_file()
def closed():
    for endpoint in [address,controller]:
        with socket.socket() as peer:
            peer.settimeout(1.25)
            if not peer.connect_ex(('127.0.0.1',int(endpoint.split(':')[1]))):
                raise RuntimeError('Broker endpoint is still accepting connections')
java=[str(binary),"""),
    ("        broker=sp.Popen","        closed()\n        broker=sp.Popen"),
    ("            if mode=='start' and proof:", """            if broker.poll() is not None: raise RuntimeError('Not the serving broker')
            print('WITNESS broker',broker.pid,mode,'confirmed',flush=True)
            if mode=='start' and proof:"""),
    ("        broker.wait(timeout=30)", "        broker.wait(timeout=30)\n        assert broker.returncode!=0\n        closed()\n        print('WITNESS verified process exit and both listeners closed',broker.pid,flush=True)\n    if mode=='start':\n        from pg_cycle import interrupt\n        interrupt(url,work)"),
    ("for mode in ['start','restore']:", """from custodian import receipt
for mode in ['start','restore','check1','check2']:"""),
    ("proof.append(hashlib.sha256(proof[0].read_bytes()).hexdigest())","proof.append(receipt(proof[0]))")])
emit('BrokerWitness.java',[
    ('|25|26)__','|25|26|27)__'),
    ('            if(first) {\n                kafka.createTopics','''            if(args[3].startsWith("check")) {
                check(proof.restore(tp,null)==2,"incomplete cold restart");
                var events=scan(servers,TOPIC,4);
                check(events.size()==4,"recovered publication count");
                var seen=new HashSet<String>();
                for(var output:events) {
                    String id=json.readTree(output.value()).required("revisionId").textValue();
                    check(seen.add(id) && output.value().equals(db.queryForObject(
                        "select wire from shadow_private_delivery where sent_at is not null and revision_id=?::uuid",
                        String.class,id)),"cold restart divergence");
                }
                check(!queue.calculate(),"lost calculation");
                System.out.println("WITNESS "+args[3]+" owner restored, 2 receipts 4 deliveries");
                return;
            }
            if(first) {
                kafka.createTopics''')])
