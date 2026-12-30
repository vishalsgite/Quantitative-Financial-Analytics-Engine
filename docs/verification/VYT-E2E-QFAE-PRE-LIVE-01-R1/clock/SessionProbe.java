package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;

public class SessionProbe {
    static final Instant OPEN = Instant.parse("2026-12-08T03:45:00Z");
    static final Instant HALT = OPEN.plusSeconds(45*60);
    static final Instant RESUME = HALT.plusSeconds(13*60);
    static final Instant CLOSE = OPEN.plusSeconds(375*60);
    static final Instant LATER = OPEN.plusSeconds(390*60);
    static final Instant NEXT = CLOSE.plus(Duration.ofDays(7));
    static final Instant INIT = OPEN.minusSeconds(60);
    static final LocalDate DAY = LocalDate.of(2026,12,8);
    static final List<Binding> MEMBERS = List.of(bind(SPOT,101,null),bind(CALL,201,DAY),bind(OTHER,301,DAY.plusDays(7)));
    static Binding bind(UUID id,long token,LocalDate expiry) {
        boolean spot=expiry==null;
        return new Binding(id,SPOT,"kite",token,"NSE",spot?"INDEX":"NFO","FIXTURE-"+token,
            spot?Product.SPOT:Product.OPTION,expiry,spot?null:new BigDecimal("25000"),spot?null:Side.CE,
            new BigDecimal("0.05"),spot?1:65,"same-v1");
    }
    static void require(boolean valid,String what) {if (!valid) throw new AssertionError(what);}
    static class Wall extends Clock {
        Instant time=INIT;
        public ZoneId getZone(){return ZoneOffset.UTC;}
        public Clock withZone(ZoneId z){if(!getZone().equals(z)) throw new IllegalArgumentException();return this;}
        public Instant instant(){return time;}
    }
    static ContractDay day(Binding b,Instant known,List<ContractDay.ExceptionWindow> events){
        return new ContractDay(known,known,new ContractDay.Schedule(b.canonicalId(),b.providerToken(),b.expiry(),
            b.product()==Product.SPOT?"INDEX":"OPTION","calendar-1",new ContractDay.Hours(DAY,true),OPEN,
            b.providerToken()==301?LATER:CLOSE,null,null,"NOT_APPLICABLE",null,null,null,events));
    }
    static ReferenceSnapshot references(boolean halt){
        var days=new ArrayList<ContractDay>();
        var entries=new ArrayList<ReferenceSnapshot.Entry>();
        for(var b:MEMBERS) {
            entries.add(new ReferenceSnapshot.Entry(b,INIT,null,INIT,b.expiry()==null?null:b.expiry().equals(DAY)?CLOSE:NEXT));
            days.add(day(b,INIT,List.of()));
            if(halt) {
                days.add(day(b,HALT,List.of(new ContractDay.ExceptionWindow(new UUID(30,1),"HALT",HALT,null,HALT))));
                days.add(day(b,RESUME,List.of(new ContractDay.ExceptionWindow(new UUID(30,2),"RESUME",HALT,RESUME,RESUME))));
            }
        }
        return new ReferenceSnapshot(new ReferenceSnapshot.Manifest("same",entries,List.of(),days));
    }
    final Wall wall=new Wall();
    final TestInputTopic<String,byte[]> ticks,requests,bars;
    final TestOutputTopic<String,byte[]> journal,output;
    final TopologyTestDriver driver;
    long message;
    SessionProbe(Path path,boolean halt,boolean broad){
        var plan=RoutingPlan.from("same",1,new BigDecimal("100"),List.of(
            new RoutingPlan.Placement(new RoutingPlan.Shard(SPOT,DAY,250),0),
            new RoutingPlan.Placement(new RoutingPlan.Shard(SPOT,DAY.plusDays(7),250),0)));
        var topics=ShadowTopology.Topics.from("qfae-shadow-session",plan.epoch());
        var cuts=ShadowTopology.CutTopics.from("qfae-shadow-session",plan.epoch());
        var ps=ChainCutAnalytics.Policy.defaults();
        var span=Duration.ofMinutes(15);
        // A separate sensitivity control makes both pre-halt observations young
        // enough to prove that the session fence operates independently of age.
        if(broad) ps=new ChainCutAnalytics.Policy(new AlignedOptionValuation.Policy(span,span,Duration.ofSeconds(1),
            span,new BigDecimal("50"),true,false),span,ps.fitSweeps(),null,null);
        var coordinator=new ChainCutCoordinator(new AlignedOptionValuation(new BrentImpliedVolatilitySolver(100,1e-7,.0001,5)),LiveIvHistory.DEFAULT,ps);
        var topology=new ShadowTopology(JSON,references(halt),plan,topics,wall,new SimpleMeterRegistry(),"session",32,
            Duration.ofHours(1)).buildCuts(cuts,coordinator,TICKS,CANDLES);
        var cfg=new Properties();
        cfg.put(StreamsConfig.APPLICATION_ID_CONFIG,"session-witness");
        cfg.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,"unused:9092");
        cfg.put(StreamsConfig.STATE_DIR_CONFIG,path.toString());
        driver=new TopologyTestDriver(topology,cfg,INIT);
        var keys=Serdes.String();var bytes=Serdes.ByteArray();
        ticks=driver.createInputTopic(TICKS,keys.serializer(),bytes.serializer());
        requests=driver.createInputTopic(cuts.requests(),keys.serializer(),bytes.serializer());
        bars=driver.createInputTopic(CANDLES,keys.serializer(),bytes.serializer());
        journal=driver.createOutputTopic(topics.journal(),keys.deserializer(),bytes.deserializer());
        output=driver.createOutputTopic(cuts.observations(),keys.deserializer(),bytes.deserializer());
    }
    CanonicalObservation offer(Binding b,Instant event,Instant seen,int price,long volume,long oi,boolean candle)throws Exception {
        var root=(ObjectNode)JSON.readTree(chainTick(b.canonicalId(),b.providerToken(),Integer.toString(price),oi));
        var meta=root.withObject("/metadata");
        meta.put("eventId",new UUID(45,++message).toString()).put("timestamp",seen.toString());
        if (candle) {
            var bar=fixture("frozen-candle.json").put("instrumentToken",b.providerToken()).put("bucketStartTime",event.toString())
                .put("bucketEndTime",event.plusSeconds(60).toString()).put("generatedAt",seen.toString())
                .put("close",price).put("openInterest",oi).put("volume",volume);
            meta.put("eventType","CANDLE_ONE_MINUTE");
            root.set("payload",bar);
        } else {
            root.withObject("/payload").put("exchangeTimestamp",event.toString()).put("lastTradedTimestamp",event.toString())
                .put("systemIngressTimestamp",seen.toString()).put("totalVolume",volume);
        }
        require(!seen.isBefore(wall.time),"clock regression");
        wall.time=seen;
        (candle?bars:ticks).pipeInput(b.canonicalId().toString(),JSON.writeValueAsBytes(root),seen);
        var o=JSON.readValue(journal.readValue(),ShadowTopology.JournalEntry.class).observation();
        require(b.equals(o.instrument())&&o.source().eventId().equals(new UUID(45,message)),"identity");
        return o;
    }
    ChainCutAnalytics.Summary cut(Instant when,Instant expiry)throws Exception {
        wall.time=when;
        var c=new ChainCut("same",SPOT,"NSE","NFO",expiry,when,when,when.plusSeconds(10),"same",
            new ChainCut.Carry(0,0,"synthetic-zero-rate","synthetic-zero-yield",INIT,NEXT,INIT));
        requests.pipeInput(c.scope(),JSON.writeValueAsBytes(c),when);
        var e=JSON.readValue(output.readValue(),ChainCutAnalytics.Envelope.class);
        require(e.cutoffAt().equals(when)&&e.payload().expiry().equals(expiry),"cut identity");
        return e.payload();
    }
    void resume(boolean broad)throws Exception {
        var b=MEMBERS.get(1);
        var t=HALT.minusSeconds(2);
        require(offer(b,t,t,100,1000,450,false).quality().eligible(),"before");
        var blocked=offer(b,HALT.plusSeconds(30),HALT.plusSeconds(31),109,1010,452,false);
        require(blocked.quality().reason()==Reason.OUTSIDE_SESSION && ((Quote)blocked.body()).lastPrice().intValueExact()==109,"halted");
        var delayed=offer(b,HALT.minusSeconds(1),RESUME,101,1005,451,false);
        require(delayed.quality().eligible()&&delayed.clocks().marketAt().equals(HALT.minusSeconds(1))&&delayed.clocks().knownAt().equals(RESUME),"late");
        offer(MEMBERS.getFirst(),RESUME,RESUME,25000,0,0,false);
        var empty=cut(RESUME,CLOSE);
        require(empty.legs().isEmpty()&&empty.spotContext()!=null,"must await a fresh option");
        if(broad) require(empty.outsideSession().equals(List.of(CALL)),"same-session fence");
        var x=RESUME.plusSeconds(1);
        require(offer(b,x,x,104,1050,460,false).quality().eligible(),"first after");
        var first=cut(x,CLOSE).legs().getFirst();
        require(first.input().eventAt().equals(x)&&new BigDecimal(first.lastTradedInrPerUnit()).intValueExact()==104 &&
                first.changes()==null && first.rawCumulativeVolume().equals("1050") && first.rawOpenInterest().equals("460"),"first "+first);
        x=x.plusSeconds(1);
        offer(MEMBERS.getFirst(),x,x,25000,0,0,false);
        offer(b,x,x,105,1057,462,false);
        var next=cut(x,CLOSE).legs().getFirst();
        require(next.changes().baseline().eventAt().equals(RESUME.plusSeconds(1))&&next.changes().rawOiChange().equals("2")&&
            next.changes().rawVolumeDelta().equals("7"),"baseline "+next.changes());
        System.out.printf("Q2-ID-10 policy=%s token=%d contract=%s spec=%s strike=%s tick=%s lot=%s expiry=%s 109=%s preHalt=%s knownAt=%s resumeLegs=%d outsideSession=%s first=%s changes=%s next=%s volumeDelta=%s oiDelta=%s%n",
            broad?"sensitivity-900s":"default",b.providerToken(),b.canonicalId(),b.specVersion(),b.strike(),b.tickSize(),b.lotSize(),CLOSE,blocked.quality().reason(),
            delayed.clocks().marketAt(),delayed.clocks().knownAt(),empty.legs().size(),empty.outsideSession(),first.lastTradedInrPerUnit(),first.changes(),
            next.lastTradedInrPerUnit(),next.changes().rawVolumeDelta(),next.changes().rawOiChange());
    }
    void grid()throws Exception{
        var sources=new HashMap<UUID,Binding>();var seen=new HashSet<String>();var expected=new HashSet<String>();
        for(int i=0;i<390;i++) {
            var t=OPEN.plusSeconds(60L*i);
            if(i==374){
                var before=CLOSE.minusSeconds(1);
                offer(MEMBERS.getFirst(),before,before,25000,0,0,false);
                offer(MEMBERS.getLast(),before,before,111,1056,461,false);
                var normal=cut(before,NEXT);
                require(normal.spotContext()!=null && !normal.legs().getFirst().premiums().isEmpty(),"preclose");
            }
            if(i>=375){
                var b=MEMBERS.getLast();
                offer(b,t,t,112,1057+i,462,false);
                var summary=cut(t,NEXT);
                require(summary.spotContext()==null&&summary.legs().size()==1&&summary.legs().getFirst().premiums().isEmpty(),"unsupported pricing "+i);
            }
            for(var b:MEMBERS.subList(1,3)){
                boolean allowed=b.providerToken()==301||i<375;
                var o=offer(b,t,t.plusSeconds(60),100+i%4,500+i,700+i,true);
                if(allowed){expected.add(b.canonicalId()+"/"+t);sources.put(o.id(),b);}
                require(o.quality().eligible()==allowed,"grid "+i+" "+o.quality());
                if(!allowed)require(o.quality().reason()==Reason.EXPIRED,"late E1");
            }
        }
        var store=driver.<String,byte[]>getWindowStore(ShadowTopology.CANDLES);
        try(var rows=store.all()){
            while(rows.hasNext()){
                var stored=rows.next();var row=JSON.readValue(stored.value,ShadowTopology.StoredBar.class);
                var b=sources.get(row.observationId());require(b!=null && stored.key.key().endsWith("/"+b.canonicalId()+"/kite/"+b.providerToken()+"/ONE_MINUTE"),"bar binding");
                var t=row.current().bucketStartTime();
                int i=Math.toIntExact(Duration.between(OPEN,t).toMinutes());
                require(seen.add(b.canonicalId()+"/"+t)&&row.current().close().intValueExact()==100+i%4 &&
                    row.current().volume()==500+i&&row.current().openInterest()==700+i,"bar values");
            }
        }
        require(seen.equals(expected),"grid population "+seen.size());
        System.out.println("Q2-ID-08 E1=201 375/375 E2=301 390/390 rejectedE1=15 missingOrDuplicateBarKeys=0 checked=identity,close,volume,OI preclosePremium=present postCloseCutsWithoutSpotOrPremium=15");
    }
    public static void main(String[] args)throws Exception{
        for(int i=0;i<3;i++){
            var check=new SessionProbe(Path.of(args[0],"run"+i),i!=2,i==1);
            try(var d=check.driver){
                if(i<2)check.resume(i==1);else check.grid();
            }
        }
    }
}
