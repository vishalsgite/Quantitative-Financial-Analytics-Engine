# Included by mixed.py only for automatic runs. Admission comes only from the topology.
s=s.replace("c.seek(tp,0);\n            long until","c.seek(tp,0);\n            long boundary=c.endOffsets(List.of(tp)).get(tp);\n            long until")
s=s.replace("values.size()<expected && System.nanoTime()<until","(values.size()<expected || c.position(tp)<boundary) && System.nanoTime()<until")
s=s.replace("var watch=java.util.concurrent.CompletableFuture","var observed=new java.util.concurrent.ConcurrentHashMap<String,Long>();\n            var watch=java.util.concurrent.CompletableFuture").replace("var times=new HashMap<String,Long>();","var times=observed;")
start=s.index('            var terminal=new HashSet')
finish=s.index('                } finally {\n                    controller.stop();',start)
s=s[:start]+r'''
            while((!watch.isDone() || System.nanoTime()<initial+(secondsInOffer+postOffer)*1_000_000_000L) && System.nanoTime()<initial+128_000_000_000L) Thread.sleep(100);
            var times=watch.isDone()?watch.get():Map.copyOf(observed);
            Thread.sleep(1000);
            var outputs=read(bootstrap,cuts.observations(),times.size(),b);
            var children=read(bootstrap,cuts.contracts(),0,b);
            var life=read(bootstrap,cuts.lifecycle(),0,b);
            for(var topic:List.of(cuts.observations(),cuts.contracts(),cuts.lifecycle())) {
                try(var w=Files.newBufferedWriter(scratch.resolve(topic+".jsonl"))) {
                    for(var value:topic.equals(cuts.lifecycle())?life:topic.equals(cuts.contracts())?children:outputs)
                        w.write(new String(value,java.nio.charset.StandardCharsets.UTF_8)+"\n");
                }
            }
            int late=0,qualified=0,additional=0,requiredPositions=0;
            var unique=new HashSet<String>();
            var lastPlanned=start.plusSeconds(secondsInOffer);
            try(var ledger=Files.newBufferedWriter(scratch.resolve("automatic.tsv"))) {
                for(var bytes:outputs) {
                    var ev=json.readTree(bytes);
                    var t=Instant.parse(ev.required("cutoffAt").textValue());
                    var expiry=Instant.parse(ev.at("/payload/expiry").textValue());
                    var age=Duration.between(t,Instant.parse(ev.required("calculatedAt").textValue()));
                    boolean valid=ev.required("eligibleForPointInTime").booleanValue()
                            && ev.at("/payload/coverage/sourcePrefixVerified").asBoolean();
                    check(unique.add(t+"|"+expiry),"duplicate scheduled chain");
                    var rosterIds=new HashSet<String>();
                    for(var ref:manifest.references().entries()) if(expiry.equals(ref.expiresAt()) &&
                            ref.binding().product()==CanonicalObservation.Product.OPTION)
                        rosterIds.add(ref.binding().canonicalId().toString());
                    requiredPositions+=rosterIds.size();
                    for(var leg:ev.at("/payload/legs")) check(rosterIds.remove(leg.path("contract").asText()),"unexpected contract");
                    check(rosterIds.isEmpty(),"missing contracts");
                    if(t.isAfter(lastPlanned)) {
                        long dt=Duration.between(lastPlanned,t).toMillis();
                        check(dt>0 && dt<=32000 && dt%cadenceMillis==0 && valid && age.compareTo(Duration.ofSeconds(25))<=0 &&
                                manifest.autoCuts().stream().anyMatch(p->p.expiry().equals(expiry)),"unexpected output");
                        System.out.println("SUBSEQUENT "+t+" "+expiry+" "+age);
                        additional++;
                        continue;
                    }
                    check(expected.get(t).remove(expiry),"duplicate or unplanned");
                    if(age.compareTo(Duration.ofSeconds(25))>0) late++;
                    if(valid) qualified++;
                    String key=t+"|"+expiry;
                    ledger.write(t+"\t"+expiry+"\t"+age.toNanos()+"\t"+(times.getOrDefault(key,0L)-offered.get(key))+"\t"+valid+"\n");
                }
            }

            System.out.println("AUTO planned="+submitted.size()+" chains="+outputs.size()+" contracts="+children.size()
                    +" outside="+additional+" onFile="+times.size()+" qualified="+qualified+" late="+late+" lifecycle="+life.size());
            projection.counts(outputs,children);
            check(outputs.size()==submitted.size()+additional && children.size()==requiredPositions && times.keySet().containsAll(offered.keySet()),"missing automatic work");
            int positions=children.size();
            check(positions==requiredPositions,"complete leg set");
            check(qualified==submitted.size() && late==0,"automatic eligibility");
''' +s[finish:]

# Only tune existing settings. Remain within the 25 second deadline.
import os
if os.environ.get('WITNESS_INSTANCES','1')=='2':
    s=s.replace('b=start(bootstrap,args,"first");','b=start(bootstrap,args,"first"); a=start(bootstrap,args,"second");')
    s=s.replace('owners(bootstrap,group,1,ticks);','owners(bootstrap,group,2,ticks);')
if 'WITNESS_FETCH_MS' in os.environ:
    wait=int(os.environ['WITNESS_FETCH_MS'])
    assert 1<=wait<=75
    s=s.replace('Admission(runtime,json,metrics)',f'Admission(runtime,json,metrics,null,{wait})')


slots=int(os.environ.get('SLOTS','48'))
cadence=int(os.environ.get('CADENCE','2'))
settle=int(os.environ.get('OBSERVE_SECONDS','3'))
assert 3<=settle<=32
s=s.replace('postOffer',str(settle))
s=s.replace('secondsInOffer',str(slots*cadence)).replace('cadenceMillis',str(cadence*1000))
s=s.replace('int count=48;',f'int count={slots};').replace('times.size()<96',f'times.size()<{slots*2}').replace('offered.size()==96',f'offered.size()=={slots*2}')
if os.environ.get('WITNESS_BATCH'):
    delay=int(os.environ['WITNESS_BATCH'])
    assert 1<=delay<=500
    s=s.replace('properties.put("consumer.session',f'properties.put("commit.interval.ms","{delay}");properties.put("producer.retry.backoff.ms","5");properties.put("producer.batch.size","65536");properties.put("consumer.session')
if os.environ.get('WITNESS_POLL'):
    wait=int(os.environ['WITNESS_POLL'])
    assert 1<=wait<=100
    s=s.replace('properties.put("consumer.session',f'properties.put("poll.ms","{wait}");properties.put("producer.linger.ms","{wait}");properties.put("consumer.session')

s=s.replace('var worker=new ChainCutCoordinator','var stageMetrics=new SimpleMeterRegistry(); var worker=new ChainCutCoordinator')
s=s.replace('new SimpleMeterRegistry(),"backlog",32,Duration.ofHours(1))','stageMetrics,"backlog",32,Duration.ofHours(1),true)')
s=s.replace('while(streams.state().isRunningOrRebalancing()', '''var cpu=(com.sun.management.ThreadMXBean)java.lang.management.ManagementFactory.getThreadMXBean();
                long report=0;
                while(streams.state().isRunningOrRebalancing()''').replace('orElse(false)) Thread.sleep(100);','''orElse(false)) {
                    Thread.sleep(100);
                    if(System.nanoTime()>report) {
                        report=System.nanoTime()+1_000_000_000L;
                        long bytes=java.util.Arrays.stream(cpu.getThreadAllocatedBytes(cpu.getAllThreadIds())).filter(n->n>0).sum();
                        System.out.println("RESOURCE "+System.currentTimeMillis()+" "+bytes+" "+(Runtime.getRuntime().totalMemory()-Runtime.getRuntime().freeMemory()));
                        for(var m:stageMetrics.getMeters()) {
                            if(m instanceof io.micrometer.core.instrument.Timer timer && timer.count()>0)
                                System.out.println("STAGE "+m.getId()+" n="+timer.count()+" ms="+timer.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS));
                            if(m instanceof io.micrometer.core.instrument.Counter counter && m.getId().getName().contains("reused"))
                                System.out.println("WIRE "+m.getId()+" n="+counter.count());
                        }
                    }
                }''')

if os.environ.get('WITNESS_PACK'):
    s=s.replace('properties.put("consumer.session','''properties.put("producer.compression.type","lz4");
            properties.put("producer.batch.size",65536);
            properties.put("consumer.fetch.min.bytes",32768);
            properties.put("consumer.fetch.max.wait.ms",15);
            properties.put("consumer.max.poll.records",1000);
            properties.put("producer.retry.backoff.ms",5);
            properties.put("consumer.session''')

# Preserve every physical output on an unsuccessful run too. Missing expiry
# on a noneligible outcome is not a second payment for the same expiry.
s=s.replace('check(times.put(key,System.nanoTime())==null,"repeated output");','''if(node.path("eligibleForPointInTime").asBoolean()) {
                                if(times.putIfAbsent(key,System.nanoTime())!=null) System.out.println("REPEATED "+key);
                            }''')
s=s.replace('var expiry=Instant.parse(ev.at("/payload/expiry").textValue());','''if(!ev.at("/payload/expiry").isTextual()) {
                        System.out.println("UNRESOLVED "+t+" "+ev.path("eventId"));
                        continue;
                    }
                    var expiry=Instant.parse(ev.at("/payload/expiry").textValue());''')

# Use the application settings record when testing the actual configuration binding.
if os.environ.get('PROFILE')=='compressed':
    assert not os.environ.get('WITNESS_PACK') and not os.environ.get('WITNESS_POLL')
    start='Path.of(args[1]),true,1,32,Duration.ofHours(1),4_294_967_296L,List.of(ticks))'
    assert s.count(start)==1
    s=s.replace(start,start[:-1]+',new ShadowConfiguration.Transport(10,50,65536,10,5,32768,15,1000,true))')
if os.environ.get('HOT'):
    # Keep the whole original roster. The additional observations in each
    # cycle go to calls/puts on the nearest strike of each expiry.
    s=s.replace('int contexts=total/11*3+Math.min(3,total%11);','int contexts=total/23*3+Math.min(3,total%23);')
    s=s.replace('int vixContexts=total/11+(total%11>=2?1:0);','int vixContexts=total/23+(total%23>=2?1:0);')
    s=s.replace('n%11','slot(n)').replace('i%11','slot(i)')
    s=s.replace('public static void main(String[] args)', '''static int slot(int i) {
        int n = i%23;
        if(n<11) return n;
        return switch ((n-11)%4) { case 0 -> 3; case 1 -> 4; case 2 -> 9; default -> 10; };
    }
    public static void main(String[] args)''')
