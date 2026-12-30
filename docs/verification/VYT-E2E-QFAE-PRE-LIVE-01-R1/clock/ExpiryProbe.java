package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.SessionProbe.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;

public class ExpiryProbe {
    static final Instant OLD_CLOSE=CLOSE.plus(Duration.ofDays(1));
    static final Instant HOLIDAY=OPEN.plus(Duration.ofDays(1));
    static final Instant OLD_KNOWN=INIT.minusSeconds(60);
    static final Instant APPROVED=OPEN.plusSeconds(1800);
    static final String SEGMENT="NSE_FNO";
    static ObjectNode calendar(Instant date, Instant endDate, Instant known, long sequence) {
        var response=JSON.createObjectNode().put("status","COMPLETE").put("segment",SEGMENT)
            .put("endDate",endDate.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate().toString());
        response.putArray("sessions").addObject().put("type","REGULAR").put("evidenceId",new UUID(75,sequence).toString())
            .put("date",date.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate().toString())
            .put("sourceReference","synthetic-session-"+sequence).put("start",date.minusSeconds(375*60).toString())
            .put("end",date.plusSeconds(15*60).toString()).put("expiringIndexContractsEnd",date.toString())
            .put("publishedAt",known.minusNanos(1).toString()).put("recordedAt",known.toString());
        return response;
    }
    static void verify(ObjectNode body,Instant expiry,Instant knowledge,boolean expect) {
        try{
            var result=ShadowReferenceRefresh.requireExpirySession(body,SEGMENT,expiry,knowledge,true);
            require(expect && result.path("expiringIndexContractsEnd").asText().equals(expiry.toString()),"unexpected session");
        }catch(IllegalArgumentException denied){
            require(!expect&&denied.getMessage().equals("Recorded session does not support the pinned expiry"),"unexpected denial");
        }
    }
    static ContractDay schedule(Binding b,Instant start,Instant known,String version){
        return new ContractDay(known,known,new ContractDay.Schedule(b.canonicalId(),b.providerToken(),b.expiry(),
            b.product()==Product.SPOT?"INDEX":"OPTION",version,
            new ContractDay.Hours(start.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate(),true),
            start,start.plusSeconds(375*60),null,null,"NOT_APPLICABLE",null,null,null,List.of()));
    }
    static ChainCut cut(Instant t,Instant expiry) {
        return new ChainCut("refresh",SPOT,"NSE","NFO",expiry,t,t,t.plusSeconds(10),"approved-v2",
            new ChainCut.Carry(0,0,"synthetic-zero-rate","synthetic-zero-yield",OLD_KNOWN,NEXT,OLD_KNOWN));
    }
    public static void main(String... args)throws Exception {
        var cached=calendar(OLD_CLOSE,OLD_CLOSE,OLD_KNOWN,1);
        var revised=calendar(CLOSE,OLD_CLOSE,APPROVED,2);
        var earlier=calendar(CLOSE,CLOSE,APPROVED,2);
        verify(cached,OLD_CLOSE,APPROVED.minusNanos(1),true);
        verify(revised,OLD_CLOSE,APPROVED,false);
        verify(earlier,CLOSE,APPROVED.minusNanos(1),false);
        verify(earlier,CLOSE,APPROVED,true);
        var spot=new Binding(SPOT,SPOT,"kite",101,"NSE","INDICES","INDEX",Product.SPOT,null,null,null,new BigDecimal("0.05"),1,"spot-v1");
        var old=bind(CALL,201,DAY.plusDays(1));
        var next=MEMBERS.getLast();
        var now=new Binding(CALL,SPOT,"kite",201,"NSE","NFO","FIXTURE-201",Product.OPTION,DAY,new BigDecimal("25000"),
            Side.CE,new BigDecimal("0.05"),65,"revised-v2");
        var cachedDay=schedule(old,HOLIDAY,OLD_KNOWN,"v1");
        var manifest=new ReferenceSnapshot.Manifest("approved-v2",List.of(
            new ReferenceSnapshot.Entry(spot,OLD_KNOWN,null,OLD_KNOWN,null),
            new ReferenceSnapshot.Entry(old,OLD_KNOWN,APPROVED,OLD_KNOWN,OLD_CLOSE),
            new ReferenceSnapshot.Entry(now,APPROVED,null,APPROVED,CLOSE),
            new ReferenceSnapshot.Entry(next,OLD_KNOWN,null,OLD_KNOWN,NEXT)),List.of(),
            List.of(schedule(spot,OPEN,OLD_KNOWN,"spot"),schedule(old,OPEN,OLD_KNOWN,"v1"),cachedDay,
                schedule(now,OPEN,APPROVED,"v2"),schedule(next,OPEN,OLD_KNOWN,"back")));
        var refs=new ReferenceSnapshot(JSON.readValue(JSON.writeValueAsBytes(manifest),ReferenceSnapshot.Manifest.class));
        require(refs.day(old,HOLIDAY,APPROVED).equals(cachedDay),"old holiday record must remain in cache");
        require(refs.day(now,HOLIDAY,APPROVED)==null,"wrong day matched");
        var previous=APPROVED.minusNanos(1);
        require(refs.resolve(CALL,"kite",201,previous,previous).expiresAt().equals(OLD_CLOSE),"earlier known");
        require(refs.resolve(CALL,"kite",201,APPROVED,APPROVED).expiresAt().equals(CLOSE),"new master");
        require(refs.resolve(CALL,"kite",201,CLOSE.minusNanos(1),CLOSE).reason()==Reason.ACCEPTED,"last instant");
        require(refs.resolve(CALL,"kite",201,CLOSE,CLOSE).reason()==Reason.EXPIRED,"close boundary");
        require(refs.cohort(cut(CLOSE,OLD_CLOSE),Product.OPTION).isEmpty(),"old cohort");
        try{cut(CLOSE,CLOSE);throw new AssertionError("nonpositive maturity accepted");}
        catch(IllegalArgumentException expected){require(expected.getMessage().equals("Invalid chain cut"),"cut rejected for wrong reason");}
        var plan=RoutingPlan.from("refresh",1,new BigDecimal("100"),List.of(CLOSE,OLD_CLOSE,NEXT).stream()
            .map(t -> new RoutingPlan.Placement(new RoutingPlan.Shard(new RoutingPlan.Domain(SPOT,"NSE","NFO",t),250),0)).toList());
        plan.validateReferences(manifest);
        var topics=ShadowTopology.Topics.from("qfae-shadow-calendar",plan.epoch());
        var cuts=ShadowTopology.CutTopics.from("qfae-shadow-calendar",plan.epoch());
        var wall=new Wall();
        var worker=new ChainCutCoordinator(new AlignedOptionValuation(new BrentImpliedVolatilitySolver(100,1e-7,.0001,5)));
        var topology=new ShadowTopology(JSON,refs,plan,topics,wall,new SimpleMeterRegistry(),"expiry",32,Duration.ofHours(1))
            .buildCuts(cuts,worker,TICKS,CANDLES);
        var cfg=new Properties();
        cfg.put(StreamsConfig.APPLICATION_ID_CONFIG,"holiday");
        cfg.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,"unused:9092");
        cfg.put(StreamsConfig.STATE_DIR_CONFIG,Path.of(args[0]).toString());
        try(var driver=new TopologyTestDriver(topology,cfg,INIT)){
            var keys=Serdes.String();var bytes=Serdes.ByteArray();
            var requests=driver.createInputTopic(cuts.requests(),keys.serializer(),bytes.serializer());
            var candles=driver.createInputTopic(CANDLES,keys.serializer(),bytes.serializer());
            var ticks=driver.createInputTopic(TICKS,keys.serializer(),bytes.serializer());
            var journal=driver.createOutputTopic(topics.journal(),keys.deserializer(),bytes.deserializer());
            var output=driver.createOutputTopic(cuts.observations(),keys.deserializer(),bytes.deserializer());
            var lifecycle=driver.createOutputTopic(cuts.lifecycle(),keys.deserializer(),bytes.deserializer());
            var last=CLOSE.minusSeconds(60);
            wall.time=last;
            for(var b:List.of(spot,now)){
                var root=(ObjectNode)JSON.readTree(chainTick(b.canonicalId(),b.providerToken(),b==spot?"25000":"3",20L));
                root.withObject("/metadata").put("timestamp",last.toString());
                root.withObject("/payload").put("exchangeTimestamp",last.toString()).put("systemIngressTimestamp",last.toString())
                    .put("lastTradedTimestamp",last.toString());
                ticks.pipeInput(b.canonicalId().toString(),JSON.writeValueAsBytes(root),last);
                var obs=JSON.readValue(journal.readValue(),ShadowTopology.JournalEntry.class).observation();
                require(obs.instrument().equals(b)&&obs.quality().eligible(),"tick binding");
            }
            var c=cut(last,CLOSE);
            requests.pipeInput(c.scope(),JSON.writeValueAsBytes(c),last);
            var before=JSON.readValue(output.readValue(),ChainCutAnalytics.Envelope.class);
            require(before.payload().expiry().equals(CLOSE)&&before.payload().legs().getFirst().specVersion().equals("revised-v2")
                && !before.payload().legs().getFirst().premiums().isEmpty(),"early pricing");
            lifecycle.readValuesToList();
            int seq=0;
            for(var at:List.of(last,CLOSE,HOLIDAY)) {
                var end=at.plusSeconds(60);
                wall.time=end;
                var bar=fixture("frozen-candle.json").put("bucketStartTime",at.toString()).put("bucketEndTime",end.toString())
                    .put("generatedAt",end.toString());
                var msg=(ObjectNode)JSON.readTree(envelope("CANDLE_ONE_MINUTE",bar,bar,0,null));
                msg.withObject("/metadata").put("eventId",new UUID(55,++seq).toString()).put("timestamp",end.toString());
                candles.pipeInput(CALL.toString(),JSON.writeValueAsBytes(msg),end);
                var o=JSON.readValue(journal.readValue(),ShadowTopology.JournalEntry.class).observation();
                require(o.instrument().equals(now)&&o.quality().reason()==(at.equals(last)?Reason.ACCEPTED:Reason.EXPIRED),"bar disposition "+o);
                var stale=cut(end,OLD_CLOSE);
                requests.pipeInput(stale.scope(),JSON.writeValueAsBytes(stale),end);
                require(output.isEmpty()&&JSON.readTree(lifecycle.readValue()).path("reason").asText().equals("COHORT_UNAVAILABLE"),"stale valuation");
            }
            var store=driver.<String,byte[]>getWindowStore(ShadowTopology.CANDLES);
            try(var rows=store.all()){
                var only=JSON.readValue(rows.next().value,ShadowTopology.StoredBar.class);
                require(!rows.hasNext()&&only.current().bucketStartTime().equals(last),"holiday candle retained");
            }
            System.out.printf("Q2-ID-07 oldCached=true E1 token=201 master=same-v1 -> revised-v2 priorExpiry=%s effectiveExpiry=%s approved=%s futureRecordRejected=true closedSessionForOldPinRejected=true earlyPremium=present finalCandle=1 afterClose=EXPIRED holiday=EXPIRED staleValuations=0/3 staleCuts=COHORT_UNAVAILABLE nonpositiveMaturity=REJECTED%n",
                OLD_CLOSE,CLOSE,APPROVED);
        }
    }
}
