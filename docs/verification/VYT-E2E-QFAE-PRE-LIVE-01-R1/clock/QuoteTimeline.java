package com.qfae.ingestion.shadow;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.awaitility.Awaitility.await;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

public class QuoteTimeline {
    static final RoutingPlan plan=routing(2);
    static final String namespace="qfae-shadow-clock-r1-"+UUID.randomUUID().toString().substring(0,8);
    static final ShadowTopology.Topics topics=ShadowTopology.Topics.from(namespace,plan.epoch());
    static final String app=namespace+"-v1-"+plan.epoch();
    static int polls;
    static String servers;
    static Path root;
    static KafkaStreams owner(String instance) {
        var settings = new ShadowConfiguration.Settings(servers,namespace,root.resolve("unneeded.json"),
                root.resolve(instance),true,1,32,Duration.ofHours(1),4_294_967_296L,List.of(TICKS,CANDLES,CORRECTED));
        var properties=ShadowRuntime.configuration(settings,plan.epoch());
        properties.put("consumer.session.timeout.ms",8000);
        properties.put("consumer.heartbeat.interval.ms",2000);
        properties.put("consumer.max.poll.records",polls);
        return new KafkaStreams(new ShadowTopology(JSON,references(),plan,topics,Clock.fixed(NOW,ZoneOffset.UTC),
                new SimpleMeterRegistry(),"clock-r1",32,Duration.ofHours(1)).build(TICKS,CANDLES,CORRECTED),properties);
    }
    static byte[] quote(int frame)throws Exception {
        int price=switch(frame){case 1->100;case 2->99;case 3->102;case 4->103;case 5,7->100;case 6->101;default->97;};
        var event=(ObjectNode)JSON.readTree(chainTick(SPOT,101,""+price,null));
        ((ObjectNode)event.get("metadata")).put("eventId",new UUID(9836,frame).toString());
        var payload=(ObjectNode)event.get("payload");
        payload.put("exchangeTimestamp",NOW.minusSeconds(frame==1?1:frame==2?2:frame==8?1:0).toString());
        var wire=payload.putObject("wireObservation")
                .put("protocol","KITE_V3").put("masterVersion",new UUID(9836,40).toString()).put("packetIndex",0);
        wire.putObject("fields").put("packetLength",32).put("divisorPowerOfTen",2).put("indexChangeRaw",-10)
                .put("close",98.75);
        wire.putObject("delivery").put("provider","KITE").put("generation",new UUID(9836,41).toString())
                .put("frame",frame).put("packet",0).put("component",0);
        return JSON.writeValueAsBytes(event);
    }
    static void offer(KafkaProducer<String,byte[]> p,boolean commit,int... frames)throws Exception {
        p.beginTransaction();
        for(int n:frames)p.send(new ProducerRecord<>(TICKS,0,NOW.toEpochMilli(),SPOT.toString(),quote(n))).get(8,TimeUnit.SECONDS);
        if(commit)p.commitTransaction();else p.abortTransaction();
    }
    static int price(CanonicalObservation obs){return ((CanonicalObservation.Quote)obs.body()).lastPrice().intValueExact();}
    static void check(KafkaStreams streams,String label,List<Integer> prices,int current)throws Exception{
        await().atMost(Duration.ofSeconds(45)).ignoreExceptions().untilAsserted(()->{
            assert streams.state()==KafkaStreams.State.RUNNING;
            for(var shard:plan.placements().keySet()){
                var store=streams.store(StoreQueryParameters.fromNameAndType(ShadowTopology.TIMELINES,
                        QueryableStoreTypes.<String,byte[]>keyValueStore()).withPartition(plan.placements().get(shard)));
                String instrument=plan.route(shard)+"/"+SPOT;
                var timeline=ShardQuoteStore.readHistory(store,instrument,JSON);
                var obs=timeline.observations();
                assert obs.stream().map(QuoteTimeline::price).toList().equals(prices):obs.size();
                var binding=obs.getFirst().instrument();
                var now=ShardQuoteStore.select(store,instrument,JSON,binding,NOW,NOW,Duration.ofSeconds(5),Duration.ZERO);
                assert price(now.current())==current;
                assert price(timeline.select(SPOT,NOW,NOW,Duration.ofSeconds(5)).observation())==current;
                assert timeline.select(SPOT,NOW,NOW.minusNanos(1),Duration.ofSeconds(5)).observation()==null;
                if(prices.contains(99))assert price(timeline.select(SPOT,NOW.minusSeconds(2),NOW,Duration.ofSeconds(5)).observation())==99;
                var facts=obs.stream().map(ProviderFields::kite).flatMap(Collection::stream).toList();
                var policy = new ProviderPolicy("offline",ProviderPolicy.Mode.KITE_ONLY,"test",NOW.atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate(),64,
                    List.of(new ProviderPolicy.Rule(binding.product(),SPOT,ProviderFields.Group.PRICE,
                       List.of(new ProviderPolicy.Choice(ProviderFields.Provider.KITE,"KITE_V3",Duration.ofSeconds(5),0)))));
                var d=policy.select(binding,ProviderFields.Group.PRICE,ProviderPolicy.Use.PRIVATE_ANALYSIS,NOW,NOW,facts,List.of(),null);
                assert d.qualified() && d.selected().fact().fields().get("PRICE").intValueExact()==current : d.reason();
            }
        });
        System.out.println("R1 snapshot="+label+" shards=2 economic="+prices+" latest="+current+" knownMinus1ns=absent");
    }
    public static void main(String[] args)throws Exception{
        if(!QuoteTimeline.class.desiredAssertionStatus())throw new IllegalStateException();
        polls=Integer.parseInt(args[0]);root=Files.createDirectory(Path.of(args[1])).toAbsolutePath();
        var b=new EmbeddedKafkaKraftBroker(1,2,TICKS,CANDLES,CORRECTED)
            .brokerProperties(Map.of("log.cleaner.backoff.ms","3600000","log.retention.ms",frozenRetention()))
            .brokerProperties(Map.of("transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1",
            "offsets.topic.replication.factor","1","transaction.state.log.num.partitions","2","offsets.topic.num.partitions","2",
            "group.initial.rebalance.delay.ms","0","auto.create.topics.enable","false"));
        try{
            startIsolatedBroker(b);servers=b.getBrokersAsString();
            b.addTopics(topics.all().stream().map(n->new NewTopic(n,2,(short)1)).toArray(NewTopic[]::new));
            try(var writer=new KafkaProducer<>(Map.of("bootstrap.servers",servers,"transactional.id",app+"-test"),
                        Serdes.String().serializer(),Serdes.ByteArray().serializer());
                var reader=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"isolation.level","read_committed"),
                        Serdes.String().deserializer(),Serdes.ByteArray().deserializer())){
              writer.initTransactions();
              try(var one=owner("initial")){
                one.start();
                offer(writer,false,4);
                if(polls==1){
                    offer(writer,true,1);check(one,"first",List.of(100),100);
                    offer(writer,true,2);check(one,"late",List.of(99,100),100);
                    offer(writer,true,3);
                }else offer(writer,true,1,2,3);
                check(one,"third",List.of(99,100,102),102);
                try(var peer=owner("peer")){
                    peer.start();
                    await().atMost(Duration.ofSeconds(45)).until(()->one.state()==KafkaStreams.State.RUNNING&&peer.state()==KafkaStreams.State.RUNNING
                        &&one.metadataForLocalThreads().stream().anyMatch(t->!t.activeTasks().isEmpty())
                        &&peer.metadataForLocalThreads().stream().anyMatch(t->!t.activeTasks().isEmpty()));
                    offer(writer,true,2,4);
                }
                check(one,"rebalance",List.of(99,100,102,103),103);
              }
              offer(writer,true,8);
              try(var cold=owner("empty")){
                cold.start();
                check(cold,"empty-store-late-first",List.of(99,100,97,102,103),103);
                offer(writer,true,5,6,7,7);
                check(cold,"same-time-distinct-and-duplicate",List.of(99,100,97,102,103,100,101,100),100);
              }
              var partitions=List.of(new TopicPartition(topics.journal(),0),new TopicPartition(topics.journal(),1));
              reader.assign(partitions);reader.seekToBeginning(partitions);
              var ends=reader.endOffsets(partitions);
              var values=new TreeMap<Long,Integer>();
              long limit=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);
              while(partitions.stream().anyMatch(tp->reader.position(tp)<ends.get(tp))&&System.nanoTime()<limit)
                for(var record:reader.poll(Duration.ofMillis(100))){var item=JSON.readValue(record.value(),ShadowTopology.JournalEntry.class).observation();assert values.put(item.source().offset(),price(item))==null;}
              System.out.println("R1 poll="+polls+" committed journal="+values);
              assert List.copyOf(values.values()).equals(List.of(100,99,102,99,103,97,100,101,100,100)):values;
            }
        } finally { b.destroy(); }
    }
}
