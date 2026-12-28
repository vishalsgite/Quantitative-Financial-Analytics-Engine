package com.qfae.ingestion.shadow;

import java.nio.file.*;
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
public class HotCuts {
    static void check(boolean ok,String reason) {
        if (!ok) throw new AssertionError(reason);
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
        var settings=new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG,"specialist-load");
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,"unused:9092");
        settings.put(StreamsConfig.STATE_DIR_CONFIG,args[1]);
        try(var driver=new TopologyTestDriver(topology,settings,now)) {
            var keys=Serdes.String();
            var bytes=Serdes.ByteArray();
            var feed=driver.createInputTopic(ticks,keys.serializer(),bytes.serializer());
            var requests=driver.createInputTopic(cuts.requests(),keys.serializer(),bytes.serializer());
            var output=driver.createOutputTopic(cuts.observations(),keys.deserializer(),bytes.deserializer());
            var journal=driver.createOutputTopic(topics.journal(),keys.deserializer(),bytes.deserializer());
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
                    feed.pipeInput(event.at("/metadata/canonicalInstrumentId").textValue(),json.writeValueAsBytes(event),now);
                }
            }
            while(!journal.isEmpty()) {
                var rec=json.readValue(journal.readValue(),ShadowTopology.JournalEntry.class).observation();
                check(sent.remove(rec.source().eventId()),"unexpected or duplicate journal event");
            }
            check(sent.isEmpty(),"journal missing "+sent.size());
            Set<UUID> emitted=new HashSet<>();
            for(int i=0;i<count;i++) for(var placement:manifest.placements()) {
                Instant t=start.plusSeconds(i);
                var req=new ChainCut(plan.epoch(),spot,"NFO","NFO-OPT",placement.shard().expiresAt(),t,now,t.plusSeconds(58),
                        "qualified-fixture",new ChainCut.Carry(0,0,"mbdc:"+CutIdentity.hash("zero-fixture"),
                        "synthetic",start.minusSeconds(60),placement.shard().expiresAt(),start.minusSeconds(60)));
                requests.pipeInput(req.scope(),json.writeValueAsBytes(req),now);
                var ev=json.readTree(output.readValue());
                check(emitted.add(UUID.fromString(ev.path("eventId").textValue())),"repeated cut");
                check(!ev.path("eligibleForPointInTime").booleanValue(),"no live lease");
                var legs=ev.at("/payload/legs");
                boolean far=placement.shard().expiresAt().equals(manifest.placements().getLast().shard().expiresAt());
                check(legs.size()==(far?2:6),"inventory "+i+" "+legs.size()+" "+ev.path("reasons"));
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
                requests.pipeInput(req.scope(),json.writeValueAsBytes(req),now);
                check(output.isEmpty(),"duplicate effect");
            }
            check(emitted.size()==96,"cut count");
            System.out.println("HOT journal 1056 / cut requests 192 / distinct 96 / contract positions 384 / authority withheld");
        }
    }
}
