package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.QuotedChainTest.WORKER;
import static com.qfae.ingestion.shadow.QuotedChainTest.T;
import static com.qfae.ingestion.shadow.QuotedChainTest.TOPIC;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.math.BigDecimal;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;

public final class BoundaryWitness {
    static void check(boolean ok,String context) {
        if (!ok) throw new AssertionError(context);
    }
    static void reference() {
        var binding=references().resolve(CALL,"kite",201,NOW,NOW).binding();
        var index=references().resolve(SPOT,"kite",101,NOW,NOW).binding();
        var revised=new Binding(CALL,SPOT,"kite",201,binding.exchange(),binding.segment(),binding.symbol(),Product.OPTION,
                EXPIRY,new BigDecimal("100.00"),Side.CE,new BigDecimal(".10"),25,"revision");
        var sameName=new Binding(OTHER,SPOT,"kite",201,"OTHER","ALT",binding.symbol(),Product.OPTION,EXPIRY,
                revised.strike(),Side.CE,binding.tickSize(),binding.lotSize(),"other-venue");
        Instant expiry=EXPIRY.atTime(15,30).atZone(ExchangeSessionCalendar.MARKET_ZONE).toInstant();
        Instant boundary=NOW.minusSeconds(10);
        var old=new ReferenceSnapshot.Entry(binding,START,boundary,START,expiry);
        var change=new ReferenceSnapshot.Entry(revised,boundary,null,NOW,expiry);
        var overlap=new ReferenceSnapshot.Entry(sameName,NOW,null,NOW.plusSeconds(5),expiry);
        var ref=new ReferenceSnapshot(new ReferenceSnapshot.Manifest("time",
                List.of(new ReferenceSnapshot.Entry(index,START,null,START,null),old,change,overlap),
                List.of(new ReferenceSnapshot.Session(binding.exchange(),binding.segment(),START,NOW.plusSeconds(10),START))));
        check(ref.resolve(CALL,"kite",201,boundary.minusNanos(1),NOW.plusSeconds(10)).binding().equals(binding),"old lot");
        check(ref.resolve(CALL,"kite",201,boundary,NOW.minusNanos(1)).reason()==Reason.MISSING_REFERENCE,"future spec");
        check(ref.resolve(CALL,"kite",201,boundary,NOW).binding().equals(revised),"activation");
        for (var id:Arrays.asList(CALL,OTHER,null))
            check(ref.resolve(id,"kite",201,NOW,NOW.plusSeconds(5)).reason()==Reason.AMBIGUOUS_IDENTITY,"ambiguity");
        var zone=ExchangeSessionCalendar.MARKET_ZONE;
        var holiday=NOW.atZone(zone).toLocalDate();
        var special=holiday.plusDays(1);
        Instant next=special.atTime(18,17).atZone(zone).toInstant();
        var newDate=EXPIRY.minusDays(1);
        var derivative=new Binding(CALL,SPOT,"kite",201,binding.exchange(),binding.segment(),binding.symbol(),
                Product.OPTION,newDate,new BigDecimal("100.00"),Side.CE,new BigDecimal("0.10"),25,"new");
        var closed=new ContractDay(START,START,new ContractDay.Schedule(CALL,201,EXPIRY,"OPTION","holiday",
                new ContractDay.Hours(holiday,false),NOW,NOW,null,null,"NONE",null,null,null,List.of()));
        var evening=new ContractDay(NOW,NOW,new ContractDay.Schedule(CALL,201,newDate,"OPTION","special",
                new ContractDay.Hours(special,true),next,next.plusSeconds(3900),null,null,"NONE",null,null,null,List.of()));
        var book=new ReferenceSnapshot(new ReferenceSnapshot.Manifest("calendar",
                List.of(new ReferenceSnapshot.Entry(index,START,null,START,null),
                        new ReferenceSnapshot.Entry(binding,START,next,START,expiry),
                        new ReferenceSnapshot.Entry(derivative,next,null,NOW,expiry.minusSeconds(86400))),
                List.of(),List.of(closed,evening)));
        check(book.resolve(CALL,"kite",201,NOW,next).reason()==Reason.OUTSIDE_SESSION,"holiday");
        check(!book.sameSession(derivative,next.minusSeconds(1),next,next),"across session");
        check(book.resolve(CALL,"kite",201,next,next).binding().equals(derivative)
                && book.sameSession(derivative,next,next.plusSeconds(3899),next)
                && !book.sameSession(derivative,next,next.plusSeconds(3900),next),"special session");
        check(book.resolve(CALL,"kite",201,NOW,next).binding().equals(binding)
                && binding.expiry().equals(EXPIRY) && !binding.tickSize().equals(derivative.tickSize())
                && !binding.lotSize().equals(derivative.lotSize()),"older terms");
        System.out.println("BOUNDARY T01 T02 temporal identity holiday expiry lot tick and duplicate venue token OK");
    }
    static void reversions(Path scratch) throws Exception {
        var plan=routing(1);
        var topics=ShadowTopology.Topics.from("qfae-shadow-aba",plan.epoch());
        var props=new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG,"aba");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,"unused:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG,scratch.toString());
        var m=new SimpleMeterRegistry();
        try(var driver=new TopologyTestDriver(new ShadowTopology(JSON,references(),plan,topics,
                    Clock.fixed(NOW,ZoneOffset.UTC),m,"aba-fixture",8,Duration.ofMinutes(1))
                    .build(TICKS,CANDLES,CORRECTED),props,NOW)) {
            var in=driver.createInputTopic(TICKS,Serdes.String().serializer(),Serdes.ByteArray().serializer());
            var progress=driver.createOutputTopic(topics.progress(),Serdes.String().deserializer(),Serdes.ByteArray().deserializer());
            var sizes=List.of(107,211,107);
            byte[] last=null;
            for(int i=0;i<3;i++) {
                var node=JSON.readTree(chainTick(CALL,201,"13.50",0L));
                ((ObjectNode)node.get("metadata")).put("eventId",new UUID(501,i).toString());
                ((ObjectNode)node.at("/payload/marketDepth/bids/0")).put("quantity",sizes.get(i));
                last=JSON.writeValueAsBytes(node);
                in.pipeInput(CALL.toString(),last,NOW);
            }
            in.pipeInput(CALL.toString(),last,NOW);
            String route=plan.route(new RoutingPlan.Shard(SPOT,EXPIRY,10));
            var history=ShardQuoteStore.readHistory(driver.getKeyValueStore(ShadowTopology.TIMELINES),
                    route+"/"+CALL,JSON).observations();
            check(history.stream().map(o->((Quote)o.body()).marketDepth().bids().getFirst().quantity()).toList()
                    .equals(sizes),"A B A");
            int duplicates=0;
            for(var p:progress.readValuesToList())
                if (JSON.readValue(p,ShadowTopology.Progress.class).disposition()==Reason.DUPLICATE) duplicates++;
            check(duplicates==1,"retry");
            System.out.println("BOUNDARY T08 same clock same price A B A three effects + one retry OK");
        } finally { m.close(); }
    }
    static ChainCutCoordinator.Pending sample(int index) throws Exception {
        return QuotedChainTest.fixture(QuotedChainTest.grids().get(index).split(","),
                QuotedChainTest.Case.EXACT,true);
    }
    static ChainCutCoordinator.Pending edit(ChainCutCoordinator.Pending p,List<CanonicalObservation> rows,
                                             List<CanonicalObservation> baselines) {
        var c=p.captures().get("r");
        var update=new ChainCut.Capture(c.cut(),"r",c.requiredRoutes(),c.expectedContracts(),rows,
                c.spot(),List.of(),baselines,7,3);
        return new ChainCutCoordinator.Pending(p.cut(),List.of("r"),p.contracts(),new TreeMap<>(Map.of("r",update)),false,3);
    }
    static void rollover() throws Exception {
        // Shift the earlier cut one second back. Matches use only unchanged strike and right.
        var prev=JSON.writeValueAsString(sample(0)).replace(T.toString(),T.minusSeconds(1).toString());
        var first=WORKER.calculate(JSON.readValue(prev,ChainCutCoordinator.Pending.class),T,null,TOPIC);
        var shifted=JSON.writeValueAsString(sample(4));
        for(int n=6;n>=0;n--) {
            if(n>0) shifted=shifted.replace(new UUID(10,n).toString(),new UUID(10,n+2).toString())
                    .replace("\"providerToken\":"+(n+1)+",","\"providerToken\":"+(n+3)+",");
            for(int f:List.of(15,16)) shifted=shifted.replace(new UUID(f,n).toString(),new UUID(f+100,n).toString());
        }
        var current=JSON.readValue(shifted,ChainCutCoordinator.Pending.class);
        var end=WORKER.calculate(current,T,first.next(),TOPIC).event().payload();
        var start=first.event().payload();
        check(Double.parseDouble(start.atmSpotStrikeInr())==26000 &&
                Double.parseDouble(end.atmSpotStrikeInr())==26050,"ATM shift");
        Set<UUID> matched=new HashSet<>();
        for(var point:end.attributions()) {
            UUID contract=point.contract();
            check(matched.add(contract) && point.baselineChainEventId().equals(first.event().eventId()),"lineage");
            var a=start.legs().stream().filter(x->x.contract().equals(contract)).findFirst().orElseThrow();
            var b=end.legs().stream().filter(x->x.contract().equals(contract)).findFirst().orElseThrow();
            check(a.strikeInr().equals(b.strikeInr()) && a.side()==b.side(),"strike roll");
            var v=point.change();
            check(Math.abs(v.components().selectedSecondOrder()+v.approximationResidual()-v.exactModelChange())<1e-10
                    && Math.abs(point.marketResidual()+v.exactModelChange()-point.observedPremiumChange())<1e-10,"attribution");
        }
        check(matched.equals(Set.of(new UUID(10,3),new UUID(10,4),new UUID(10,5),new UUID(10,6))),"shared subset");
        var rows=current.captures().get("r").options();
        var incomplete=WORKER.calculate(edit(current,rows.subList(0,5),List.of()),T,first.next(),TOPIC).event();
        check(incomplete.payload().coverage().expected()==6 && incomplete.payload().coverage().observed()==5
                && !incomplete.eligibleForPointInTime() && incomplete.payload().estimatedSurface().atmIv()==null,
                "no roster padding");
        System.out.println("BOUNDARY T09 T15 ATM 26000 to 26050 matched 4 of 6 and partial 5/6 withheld OK");
    }
    static void quantities() throws Exception {
        var p=sample(0);
        var rows=p.captures().get("r").options();
        for (String mode : List.of("continuous","counter","provider","skew","zero","unknown")) {
            var prior=new ArrayList<CanonicalObservation>();
            for(int i=0;i<rows.size();i++) {
                var data=(ObjectNode)JSON.readTree(JSON.writeValueAsString(rows.get(i))
                        .replace(T.toString(),T.minusSeconds(i==0 && mode.equals("skew") ? 2 : 1).toString()));
                data.put("id",new UUID(71,i).toString());
                ((ObjectNode)data.path("source")).put("eventId",new UUID(72,i).toString());
                var fields=(ObjectNode)data.path("body");
                fields.put("totalVolume",i%2==0?113:103);
                if(i==0) switch(mode) {
                    case "counter" -> fields.put("totalVolume",200);
                    case "provider" -> ((ObjectNode)data.path("instrument")).put("provider","dhan");
                    case "unknown" -> fields.putNull("totalVolume");
                }
                if(mode.equals("zero") && i%2==0) fields.put("totalVolume",123);
                prior.add(JSON.treeToValue(data,CanonicalObservation.class));
            }
            var result=WORKER.calculate(QuotedChainTest.withHistory(p,prior),T,null,TOPIC).event().payload();
            var changes=result.legs().stream().filter(l->l.contract().equals(new UUID(10,1)))
                    .findFirst().orElseThrow().changes();
            if (mode.equals("continuous") && result.comparableVolumePcr()==null) {
                System.out.println("BOUNDARY volume "+changes);
                System.out.println("BOUNDARY current "+rows.getFirst().instrument());
                System.out.println("BOUNDARY prior "+prior.getFirst().instrument());
            }
            if(mode.equals("continuous"))
                check(Double.parseDouble(result.comparableVolumePcr())==2 && changes.rawVolumeDelta().equals("10"),"PCR");
            else check(result.comparableVolumePcr()==null,"no comparable ratio "+mode);
            if(mode.equals("counter")) check(changes.rawVolumeDelta()==null && changes.volumeStatus().equals("RESET_OR_REVISED"),mode);
            if(mode.equals("provider")) check(changes.rawVolumeDelta()==null && changes.volumeStatus().equals("SOURCE_RESET"),mode);
        }
        System.out.println("BOUNDARY T16 T17 comparable ratio 2 plus 5 reset and refusal controls OK");
    }

    static void oi() throws Exception {
        // Three equally spaced strikes, same signed-int maximum on both sides.
        var pending=sample(0);
        var options=new ArrayList<CanonicalObservation>();
        for(var observation:pending.captures().get("r").options()) {
            var copy=(ObjectNode)JSON.valueToTree(observation);
            copy.withObject("/body").put("openInterest",Integer.MAX_VALUE).put("oiDayHigh",Integer.MAX_VALUE);
            options.add(JSON.treeToValue(copy,CanonicalObservation.class));
        }
        var certified=edit(pending,options,List.of());
        var summary=WORKER.calculate(certified,T,null,TOPIC).event().payload();
        check(new BigDecimal(summary.observedOiPcr()).compareTo(BigDecimal.ONE)==0,"OI ratio");
        check(summary.maxPain().strike().intValueExact()==26000
                && summary.maxPain().payoff().longValueExact()==100L*25*2147483647,"settlement");
        for(var leg:summary.diagnostics().byContract())
            check(leg.units().longValueExact()==25L*2147483647,"multiply once");
        check(summary.diagnostics().byContract().size()==6,"OI membership");
        ObjectNode tree=JSON.valueToTree(certified);
        tree.withObject("/cut").remove("quantityEvidence");
        ((ObjectNode)tree.at("/captures/r/cut")).remove("quantityEvidence");
        var noGrant=WORKER.calculate(JSON.treeToValue(tree,ChainCutCoordinator.Pending.class),T,null,TOPIC).event().payload();
        check(noGrant.maxPain()==null && noGrant.grossExposures().isEmpty()
                && noGrant.diagnostics().byContract().isEmpty(),"unattested units");
        var partial=WORKER.calculate(edit(pending,options.subList(1,6),List.of()),T,null,TOPIC).event();
        check(!partial.eligibleForPointInTime() && partial.payload().maxPain()==null,"absent CE");
        System.out.println("BOUNDARY T16 explicit max OI, 25 units, minimum 26000, withheld unqualified or incomplete OK");
    }

    public static void main(String[] args) throws Exception {
        var state=Files.createDirectory(Path.of(args[0]));
        reference();
        reversions(state);
        rollover();
        quantities();
        oi();
    }
}
