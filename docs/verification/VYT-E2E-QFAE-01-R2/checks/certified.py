"""Separate mixed replay using the real private admission listener and the actual wall clock.
Use fresh same-day synthetic references. No upload, external endpoints or serving activation.
"""
from pathlib import Path
import sys,subprocess as sp,shutil
assert __debug__
root=Path(__file__).resolve().parent
work=Path(sys.argv[1]).resolve(strict=True)
assert not work.is_relative_to(Path.cwd())
variant=work.with_name(work.name+'-causal')
variant.mkdir()
def text(path):return (root/path).read_text(encoding='utf8')
def save(path,s):(variant/path).write_text(s,encoding='utf8')
def replace(s,old,new):
    assert s.count(old)==1,(old,s.count(old))
    return s.replace(old,new)

# Require the real attestor. Never populate CausalPrefix from this fixture.
driver=text('mixed.py')
driver=driver[:driver.index("change('Clock.fixed")] + r"""
change('"-Xmx390m","-XX:ActiveProcessorCount=2"', '"-Xmx390m","-Xlog:gc","-XX:ActiveProcessorCount=2"')
change('            check(p.destroyForcibly()', '''            long cpu=p.info().totalCpuDuration().map(Duration::toMillis).orElse(-1L);
            System.out.println("MIXED worker process CPU ms before termination="+cpu);
            check(p.destroyForcibly()''')
change('Clock.fixed(now,ZoneOffset.UTC)','Clock.systemUTC()')
change('    static void owners(String brokers,String group,int count,String ticks) throws Exception {',
       '''    static String retiredOwner;
    static void owners(String brokers,String group,int count,String ticks) throws Exception {''')
change('if (active==count && partitions.contains(new TopicPartition(ticks,0))) {',
       '''if (active==count && partitions.contains(new TopicPartition(ticks,0)) &&
                            detail.members().stream().noneMatch(m->m.consumerId().equals(retiredOwner))) {
                        if(count==1) retiredOwner=detail.members().iterator().next().consumerId();''')
change('Instant start=Instant.parse(inputs.get(257).at("/payload/exchangeTimestamp").textValue());',
       'Instant start=Instant.now().plusSeconds(25).truncatedTo(java.time.temporal.ChronoUnit.SECONDS);')
change('.buildCuts(cuts,worker,ticks)', '.buildCuts(cuts,worker,List.of(),List.of(),true,ticks)')
change('            var submitted=new LinkedHashMap<String,ChainCut>();','''            var pins=new HashMap<String,String>();
            names.add(ticks);
            try(var inspector=org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers",bootstrap))) {
                inspector.describeTopics(names).allTopicNames().get().forEach((topic,description)->
                        pins.put(topic,description.topicId().toString()));
            }
            var settings=new ShadowConfiguration.Settings(bootstrap,ns,dir.resolve("fixture.json"),scratch.resolve("private"),
                    true,1,32,Duration.ofHours(1),4_294_967_296L,List.of(ticks));
            var metrics=new SimpleMeterRegistry();
            var runtime=new ShadowRuntime(settings,plan,topics,topology,metrics,cuts.all(),pins,manifest);
            try(var admission=new CausalCutControl.Admission(runtime,json,metrics)) {
                var controller=new CausalCutControl().causalCutListener(admission);
                controller.start();
                try {
            var submitted=new LinkedHashMap<String,ChainCut>();''')
change('            }\n        } finally {\n            stop(a);','''                } finally {
                    controller.stop();
                    for(var m:metrics.getMeters()) {
                        if(m instanceof io.micrometer.core.instrument.Timer timer)
                            System.out.println("PROOF "+m.getId()+" n="+timer.count()+" ms="+timer.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS)+" max="+timer.max(java.util.concurrent.TimeUnit.MILLISECONDS));
                        if(m instanceof io.micrometer.core.instrument.Counter counter)
                            System.out.println("PROOF "+m.getId()+" count="+counter.count());
                    }
                }
            }
            }
        } finally {
            stop(a);''')
change('check(!ev.path("eligibleForPointInTime").booleanValue(),"no live lease");',
       '''check(ev.required("eligibleForPointInTime").booleanValue() && ev.at("/payload/coverage/sourcePrefixVerified").asBoolean(),
                          "unqualified "+t+" "+ev.path("reasons"));
                check(!Instant.parse(ev.required("calculatedAt").asText()).isAfter(t.plusSeconds(58)),"late calculation");''')
change('            check(nanos.length==96 && nanos[0]>0,\"false timing\");','''            check(nanos.length==96 && nanos[0]>0,"false timing");
            try(var ledger=Files.newBufferedWriter(scratch.resolve("cut_timing.tsv"))) {
                for(var key:new TreeSet<>(offered.keySet())) {
                    String[] parts=key.split("[|]");
                    long slot=Duration.between(start,Instant.parse(parts[0])).toSeconds();
                    ledger.write(slot+"\\t"+parts[1]+"\\t"+(offered.get(key)-initial)+"\\t"+
                            (stamps.get(key)-initial)+"\\n");
                }
            }''')
change('            check(positions==384,"complete leg set");','''            check(positions==384,"complete leg set");
            try(var w=Files.newBufferedWriter(scratch.resolve("arms.jsonl"))) {
                for(var value:outputs)w.write(new String(value,java.nio.charset.StandardCharsets.UTF_8)+"\\n");
            }
            for(var topic:List.of(cuts.work(),cuts.contracts())) {
                var rows=read(bootstrap,topic,384,b);
                check(rows.size()==384,"unexpected work or contract population "+topic+" "+rows.size());
                try(var w=Files.newBufferedWriter(scratch.resolve(topic+".jsonl"))) {
                    for(var value:rows)w.write(new String(value,java.nio.charset.StandardCharsets.UTF_8)+"\\n");
                }
            }''')
""" +driver[driver.index("out=work.with_name"):]
save('mixed.py',driver)
save('projected.py',replace(text('projected.py'),'var submitted=new LinkedHashMap<String,ChainCut>();','var pins=new HashMap<String,String>();'))
s=replace(text('mixed.inc'),'long base=System.currentTimeMillis()+1500;',
          'long base=start.toEpochMilli();\n            check(base>=System.currentTimeMillis()+1000,"pre-offer startup too slow");')
s=replace(s,'cuts.requests(),0,knowledge','cuts.admissions(),0,knowledge')
if sys.argv[6:]==['restart']:
    # Kill the exact synthetic worker while the independently paced producer continues.
    s=replace(s, '                        dueCut++;', """
                        dueCut++;
                        if(dueCut==12) {
                            long ended=System.nanoTime();
                            System.out.println("MIXED INTERRUPT confirmedRoutes="+complete+" submitted="+sent.get()+
                                               " requests="+submitted.size()+" atNs="+(ended-initial));
                            stop(b);
                            b=start(bootstrap,args,"cold");
                            owners(bootstrap,group,1,ticks);
                            System.out.println("MIXED REASSIGN submitted="+sent.get()+" durationNs="+(System.nanoTime()-ended));
                        }""")
    sys.argv[6]='overload'
assert sys.argv[6:]==['overload']
save('mixed.inc',s)
p=text('BacklogProjection.java')
p=replace(p,'!node.required("eligibleForPointInTime").booleanValue()','node.required("eligibleForPointInTime").booleanValue()')
p=replace(p,'Long.class)==0,\n                "uncertified result promoted"', 'Long.class)==480,\n                "missing dependency targets"')
p=replace(p,'eligible=0','eligible=480')
save('BacklogProjection.java',p)
sp.run([sys.executable,'-B',variant/'mixed.py',*sys.argv[1:]],check=True)
