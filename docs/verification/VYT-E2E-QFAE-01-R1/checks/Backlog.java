package com.qfae.ingestion.shadow;

import java.nio.file.*;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import java.time.*;
import java.util.*;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;

/** Burst of later prices before requests for earlier cuts. Supplementary diagnostic topology replay. */
public class Backlog {
    static void check(boolean ok,String reason) {
        if (!ok) throw new AssertionError(reason);
    }
    final static String pkg="com.qfae.ingestion.shadow.Backlog";
    static Process start(String brokers, String[] args, String worker) throws Exception {
        var path=Path.of(args[1]);
        return new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xmx390m","-XX:ActiveProcessorCount=2","-Duser.timezone=UTC","@"+args[2],pkg,
                args[0],path.resolve(worker).toString(),args[2],brokers)
                .redirectErrorStream(true).redirectOutput(path.resolve(worker+".log").toFile()).start();
    }

    static List<byte[]> read(String brokers,String topic,int expected,Process worker) {
        var values=new ArrayList<byte[]>();
        try(var c=new KafkaConsumer<>(Map.of("bootstrap.servers",brokers,"enable.auto.commit",false,
                "isolation.level","read_committed"),Serdes.String().deserializer(),Serdes.ByteArray().deserializer())) {
            var tp=new TopicPartition(topic,0);
            c.assign(List.of(tp));
            check(c.beginningOffsets(List.of(tp)).get(tp)==0,"retained prefix missing");
            c.seek(tp,0);
            long until=System.nanoTime()+Duration.ofSeconds(115).toNanos();
            do {
                check(worker.isAlive(),"worker exited");
                for(var record:c.poll(Duration.ofMillis(400))) values.add(record.value());
            } while(values.size()<expected && System.nanoTime()<until);
        }
        check(values.size()>=expected,topic+" missing, expected "+expected+" saw "+values.size());
        return values;
    }
    static void stop(Process p) throws Exception {
        if(p!=null) p.destroyForcibly().waitFor(20,java.util.concurrent.TimeUnit.SECONDS);
    }
    static void owners(String brokers,String group,int count,String ticks) throws Exception {
        try(var admin=org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers",brokers))) {
            long until=System.nanoTime()+Duration.ofSeconds(55).toNanos();
            while(System.nanoTime()<until) {
                var detail=admin.describeConsumerGroups(List.of(group)).all().get(10,java.util.concurrent.TimeUnit.SECONDS).get(group);
                if (detail.state().toString().equalsIgnoreCase("stable") && detail.members().size()==count) {
                    var partitions=new HashSet<TopicPartition>();
                    int active=0;
                    for (var member:detail.members()) {
                        var assignment=member.assignment().topicPartitions();
                        if(!assignment.isEmpty()) active++;
                        for(var p:assignment) check(partitions.add(p),"overlapping ownership "+p);
                    }
                    if (active==count && partitions.contains(new TopicPartition(ticks,0))) {
                        System.out.println("GROUP active workers "+active+", disjoint assignments "+partitions.size());
                        return;
                    }
                }
                Thread.sleep(300);
            }
            throw new AssertionError("broker did not confirm disjoint ownership");
        }
    }
    public static void main(String[] args) throws Exception {
        var dir=Path.of(args[0]);
        var json=ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules());
        String ticks="marketdata.ticks.normalized";
        var manifest=json.readValue(dir.resolve("fixture.json").toFile(),ShadowConfiguration.Deployment.class);
        var plan=RoutingPlan.from(manifest.epoch(),manifest.partitions(),manifest.strikeBucketWidth(),manifest.placements());
        String ns="qfae-shadow-fixture";
        var topics=ShadowTopology.Topics.from(ns,plan.epoch());
        var cuts=ShadowTopology.CutTopics.from(ns,plan.epoch());
        Map<Integer,ObjectNode> inputs=new TreeMap<>();
        Map<UUID,Integer> tokens=new HashMap<>();
        for (var node:json.readTree(dir.resolve(ticks+".json").toFile())) {
            int token=node.at("/metadata/instrumentToken").intValue();
            if (token==769) continue;
            inputs.put(token,(ObjectNode)node);
            tokens.put(UUID.fromString(node.at("/metadata/canonicalInstrumentId").textValue()),token);
        }
        int count=48;
        Instant start=Instant.parse(inputs.get(257).at("/payload/exchangeTimestamp").textValue());
        Instant now=start.plusSeconds(count);
        UUID spot=UUID.fromString(inputs.get(257).at("/metadata/canonicalInstrumentId").textValue());
        check(inputs.size()==11 && tokens.size()==11,"mapped universe");
        var worker=new ChainCutCoordinator(new AlignedOptionValuation(new BrentImpliedVolatilitySolver(100,1e-6,.0001,5)));
        var topology=new ShadowTopology(json,new ReferenceSnapshot(manifest.references()),plan,topics,Clock.fixed(now,ZoneOffset.UTC),
                new SimpleMeterRegistry(),"backlog",32,Duration.ofHours(1)).buildCuts(cuts,worker,ticks);
        boolean overlapping=args.length==4 && "overlap".equals(args[3]);
        String group=ns+"-v1-"+plan.epoch();
        if (args.length==4 && !"overload".equals(args[3]) && !overlapping) {
            String bootstrap=args[3];
            check(bootstrap.matches("(localhost|127[.]0[.]0[.]1):[0-9]+"),"loopback only");
            var config=new ShadowConfiguration.Settings(bootstrap,ns,dir.resolve("fixture.json"),
                    Path.of(args[1]),true,1,32,Duration.ofHours(1),4_294_967_296L,List.of(ticks));
            var properties=ShadowRuntime.configuration(config,plan.epoch());
            properties.put("consumer.session.timeout.ms","10000");
            try(var streams=new KafkaStreams(topology,properties)) {
                streams.start();
                while(streams.state().isRunningOrRebalancing() && ProcessHandle.current().parent().map(ProcessHandle::isAlive).orElse(false)) Thread.sleep(100);
                throw new AssertionError(streams.state());
            }
        }
        Path scratch=Files.createDirectory(Path.of(args[1]));
        var broker=new EmbeddedKafkaKraftBroker(1,1,ticks)
                .brokerProperties(Map.of("log.cleaner.backoff.ms","3600000","log.retention.ms",frozenRetention()))
                .brokerProperties(Map.of("transaction.state.log.replication.factor","1",
                        "transaction.state.log.min.isr","1","offsets.topic.replication.factor","1",
                        "transaction.state.log.num.partitions","1","offsets.topic.num.partitions","1",
                        "group.initial.rebalance.delay.ms","0","auto.create.topics.enable","false"));
        Process a=null,b=null;
        try {
            startIsolatedBroker(broker);
            var names=new HashSet<>(topics.all());
            names.addAll(cuts.all());
            broker.addTopics(names.stream().map(n->new NewTopic(n,1,(short)1).configs(
                    Map.of("retention.ms",frozenRetention(),"cleanup.policy","delete"))).toArray(NewTopic[]::new));
            String bootstrap=broker.getBrokersAsString();
            a=start(bootstrap,args,"first");
            try(var out=new KafkaProducer<>(Map.of("bootstrap.servers",bootstrap,"acks","all"),
                    Serdes.String().serializer(),Serdes.ByteArray().serializer())) {
            boolean overload=args.length==4 && "overload".equals(args[3]);
            var sent=new HashSet<UUID>();
            for(int i=0;i<2*count;i++) {
                Instant stamp=start.plusSeconds(i/2);
                for(var item:inputs.entrySet()) {
                    int token=item.getKey();
                    var event=item.getValue();
                    ObjectNode p=event.withObject("/payload");
                    var wire=p.withObject("/wireObservation");
                    var id=new UUID(token,i+1);
                    check(sent.add(id),"sender duplicate");
                    event.withObject("/metadata").put("eventId",id.toString())
                            .put("timestamp",stamp.plusMillis(20+10*(i%2)).toString());
                    p.put("exchangeTimestamp",stamp.toString()).put("systemIngressTimestamp",stamp.plusMillis(2+i%2).toString());
                    wire.withObject("/delivery").put("frame",i*4096+token);
                    var fields=wire.withObject("/fields");
                    fields.put("exchangeSeconds",stamp.getEpochSecond());
                    if(token>769) {
                        fields.put("lastTradeSeconds",stamp.getEpochSecond());
                        p.put("lastTradedTimestamp",stamp.toString()).put("openInterest",token*100L+i).put("totalVolume",1000000+i%65);
                        ((ObjectNode)p.at("/marketDepth/bids/0")).put("quantity",50+i);
                    }
                    out.send(new ProducerRecord<>(ticks,0,now.toEpochMilli(),
                            event.at("/metadata/canonicalInstrumentId").textValue(),json.writeValueAsBytes(event)));
                }
                if (i==7) {
                    out.flush();
                    var prefix=read(bootstrap,topics.journal(),88,a);
                    check(prefix.size()==88,"source prefix");
                    if(overlapping) {
                        b=start(bootstrap,args,"joining");
                        owners(bootstrap,group,2,ticks);
                        check(a.isAlive() && b.isAlive(),"failed concurrent workers");
                    }
                }
                if (i==51) {
                    out.flush();
                    stop(a);
                    a=null;
                    System.out.println("Interrupted worker after 572 broker inputs and at least 88 committed journal events");
                }
                if (i==78 && !overlapping) b=start(bootstrap,args,"cold");
            }
            out.flush();
            if(overlapping) owners(bootstrap,group,1,ticks);
            var journal=read(bootstrap,topics.journal(),1056,b);
            for(var bytes:journal) {
                var rec=json.readValue(bytes,ShadowTopology.JournalEntry.class).observation();
                check(sent.remove(rec.source().eventId()),"unexpected or duplicate journal event");
            }
            check(sent.isEmpty(),"missing "+sent.size());
            int expectedProgress=1056*2+3*96+12*96;
            var stages=read(bootstrap,topics.progress(),expectedProgress,b);
            Set<String> seen=new HashSet<>();
            for(var bytes:stages) {
                var p=json.readValue(bytes,ShadowTopology.Progress.class);
                check(seen.add(p.stage()+"|"+p.source().offset()+"|"+p.route()),"duplicate progress");
            }
            check(seen.size()==expectedProgress,"progress count");
            System.out.println("Cold restoration matched journals 1056 and route progress "+seen.size());
            Set<UUID> emitted=new HashSet<>();
            var submitted=new LinkedHashMap<String,ChainCut>();
            Map<Instant,Set<Instant>> expected=new HashMap<>();
            for(int i=0;i<count;i++) for(var placement:manifest.placements()) {
                Instant t=start.plusSeconds(i);
                var req=new ChainCut(plan.epoch(),spot,"NFO","NFO-OPT",placement.shard().expiresAt(),t,now,t.plusSeconds(58),
                        "qualified-fixture",new ChainCut.Carry(0,0,"mbdc:"+CutIdentity.hash("zero-fixture"),
                        "synthetic",start.minusSeconds(60),placement.shard().expiresAt(),start.minusSeconds(60)));
                for(int retry=0;retry<2;retry++)
                    out.send(new ProducerRecord<>(cuts.requests(),0,now.toEpochMilli(),req.scope(),json.writeValueAsBytes(req))).get();
                expected.computeIfAbsent(t,key->new HashSet<>()).add(placement.shard().expiresAt());
                check(submitted.put(req.id().toString(),req)==null,"duplicate fixture input");
                if (overlapping && submitted.size()==45) {
                    a=start(bootstrap,args,"joining-during-cuts");
                    owners(bootstrap,group,2,ticks);
                    check(a.isAlive() && b.isAlive(),"failed concurrent cut workers");
                }
                if (!overload && submitted.size()%12==0)
                    read(bootstrap,cuts.observations(),submitted.size(),b);
            }
            var terminal=new HashSet<String>();
            var refused=new HashSet<String>();
            var dispatched=new HashMap<String,Integer>();
            List<byte[]> events=List.of();
            long until=System.nanoTime()+Duration.ofSeconds(100).toNanos();
            do {
                events=read(bootstrap,cuts.lifecycle(),events.size()+1,b);
                terminal.clear();
                refused.clear();
                dispatched.clear();
                for(var bytes:events) {
                    var item=json.readValue(bytes,ShadowTopology.CutLifecycle.class);
                    String id=item.requestId();
                    check(submitted.containsKey(id),"unknown decision");
                    if ("capture".equals(item.stage())) {
                        check("DISPATCHED".equals(item.disposition()),item.reason());
                        dispatched.merge(id,1,Integer::sum);
                    } else if (!"ACCEPTED".equals(item.disposition())) {
                        check(terminal.add(id),"duplicate terminal outcome");
                        if ("REJECTED".equals(item.disposition())) {
                            check(overload && "WORK_CAPACITY".equals(item.reason()),item.reason());
                            refused.add(id);
                        } else check("EVALUATED".equals(item.reason()),item.reason());
                    }
                }
            } while ((terminal.size()!=96 || dispatched.values().stream().mapToInt(n->n).sum()!=192)
                    && System.nanoTime()<until);
            check(terminal.equals(submitted.keySet()) && dispatched.size()==96
                    && dispatched.values().stream().allMatch(n->n==2),"unaccounted cut");
            for(String id:refused) {
                var cut=submitted.get(id);
                check(expected.get(cut.marketCut()).remove(cut.expiry()),"unexpected refusal");
            }
            int completed=96-refused.size();
            int positions=0;
            var outputs=read(bootstrap,cuts.observations(),completed,b);
            for(byte[] bytes:outputs) {
                var ev=json.readTree(bytes);
                var t=Instant.parse(ev.path("cutoffAt").asText());
                int i=Math.toIntExact(Duration.between(start,t).getSeconds());
                Instant expiry=Instant.parse(ev.at("/payload/expiry").asText());
                check(expected.get(t).remove(expiry),"extra expiry "+expiry);
                check(emitted.add(UUID.fromString(ev.path("eventId").textValue())),"repeated cut");
                check(!ev.path("eligibleForPointInTime").booleanValue(),"no live lease");
                var legs=ev.at("/payload/legs");
                boolean far=expiry.equals(manifest.placements().getLast().shard().expiresAt());
                check(legs.size()==(far?2:6),"inventory "+i+" "+legs.size()+" "+ev.path("reasons"));
                positions+=legs.size();
                Set<Integer> population=new TreeSet<>();
                for(var leg:legs) {
                    int token=tokens.get(UUID.fromString(leg.get("contract").textValue()));
                    check(population.add(token)&&token>=1282&&((token>=2818)==far),"contract "+token);
                    check(t.equals(Instant.parse(leg.at("/input/eventAt").textValue())),"wrong clock");
                    int last=2*i+1;
                    check(leg.get("rawOpenInterest").asLong()==token*100L+last,"wrong OI "+leg.get("rawOpenInterest"));
                    check(leg.get("rawCumulativeVolume").asLong()==1000000+last%65,"wrong volume");
                    check(leg.at("/book/bidVisibleQuantity").asLong()==260+last,"wrong depth");
                }

            }
            check(emitted.size()==completed && expected.values().stream().allMatch(Set::isEmpty),"missing cuts");
            if(overlapping) owners(bootstrap,group,2,ticks);
            Thread.sleep(1500);
            check(read(bootstrap,cuts.observations(),completed,b).size()==completed,"repeat effects");
            System.out.println("COLD BROKER 1056 inputs, 192 requests, 96 terminals, evaluated="+completed
                    +" refused="+refused.size()+" positions="+positions);
            }
        } finally {
            stop(a);
            stop(b);
            broker.destroy();
        }
    }
}
