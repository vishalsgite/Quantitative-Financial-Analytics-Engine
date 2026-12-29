# Included by mixed.py only for automatic runs. Admission comes only from the topology.
s=s.replace("c.seek(tp,0);\n            long until","c.seek(tp,0);\n            long boundary=c.endOffsets(List.of(tp)).get(tp);\n            long until")
s=s.replace("values.size()<expected && System.nanoTime()<until","(values.size()<expected || c.position(tp)<boundary) && System.nanoTime()<until")
s=s.replace("var watch=java.util.concurrent.CompletableFuture","var observed=new java.util.concurrent.ConcurrentHashMap<String,Long>();\n            var watch=java.util.concurrent.CompletableFuture").replace("var times=new HashMap<String,Long>();","var times=observed;")
start=s.index('            var terminal=new HashSet')
finish=s.index('                } finally {\n                    controller.stop();',start)
s=s[:start]+r'''
            while(!watch.isDone() && System.nanoTime()<initial+128_000_000_000L) Thread.sleep(100);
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
            int late=0,qualified=0,additional=0;
            try(var ledger=Files.newBufferedWriter(scratch.resolve("automatic.tsv"))) {
                for(var bytes:outputs) {
                    var ev=json.readTree(bytes);
                    var t=Instant.parse(ev.required("cutoffAt").textValue());
                    var expiry=Instant.parse(ev.at("/payload/expiry").textValue());
                    var age=Duration.between(t,Instant.parse(ev.required("calculatedAt").textValue()));
                    boolean valid=ev.required("eligibleForPointInTime").booleanValue()
                            && ev.at("/payload/coverage/sourcePrefixVerified").asBoolean();
                    if(!expected.containsKey(t)) {additional++;continue;}
                    check(expected.get(t).remove(expiry),"duplicate or unplanned");
                    if(age.compareTo(Duration.ofSeconds(25))>0) late++;
                    if(valid) qualified++;
                    String key=t+"|"+expiry;
                    ledger.write(t+"\t"+expiry+"\t"+age.toNanos()+"\t"+(times.getOrDefault(key,0L)-offered.get(key))+"\t"+valid+"\n");
                }
            }
            projection.counts();
            System.out.println("AUTO planned="+submitted.size()+" chains="+outputs.size()+" contracts="+children.size()
                    +" outside="+additional+" onFile="+times.size()+" qualified="+qualified+" late="+late+" lifecycle="+life.size());
            check(outputs.size()==96 && additional==0 && children.size()==384 && times.size()==96,"missing automatic work");
            int positions=children.size();
            check(positions==384,"complete leg set");
            check(qualified==96 && late==0,"automatic eligibility");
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
