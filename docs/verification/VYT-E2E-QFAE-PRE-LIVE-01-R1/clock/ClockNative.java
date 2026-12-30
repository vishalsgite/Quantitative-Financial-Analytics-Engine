package com.qfae.ingestion.shadow;
import java.util.*;
import java.nio.file.*;
import java.time.*;
import java.math.*;
import com.fasterxml.jackson.databind.node.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.ClockAuthority.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;

public class ClockNative {
    static final Instant CUT=Instant.parse("2026-12-01T03:50:00Z");
    static final UUID GEN=new UUID(42,303),MASTER=new UUID(42,500);
    static final String KEY=new UUID(42,11).toString();
    static CanonicalObservation.Binding b;
    static ObjectNode base(String kind,int frame,int age){
        String t=CUT.minusSeconds(age).toString();
        var d=JSON.createObjectNode().put("provider","DHAN").put("schema",1).put("analyticsEligible",false)
            .put("tradingDate","2026-12-01").put("product",kind).put("sourceId",GEN.toString())
            .put("delivery",GEN+"/"+frame+"/0").put("master",MASTER.toString()).put("receipt",t);
        var binding=d.putObject("binding").put("canonical",KEY).put("version",2);
        binding.putObject("key").put("segment","NFO").put("securityId",912);
        binding.putObject("instrument").put("exchange","NSE").put("segment","NFO").put("underlying","ROOT")
            .put("instrumentClass","OPTION").put("optionType",b.side().name()).put("expiryDate",b.expiry().toString())
            .put("strikePrice",b.strike()).put("lotSize",b.lotSize()).put("tickSize",b.tickSize());
        var data=d.putObject("data");
        var obs=d.putArray("observations");
        if(kind.equals("CHAIN")){
            data.putObject("request").put("Expiry",b.expiry().toString());
            data.putObject("result").put("strike",b.strike()).put("side",b.side().name())
                .putObject("providerLeg").put("implied_volatility",15).putObject("greeks").put("delta",.25);
        }else if(kind.startsWith("DEPTH")){
            boolean bid=kind.endsWith("BID");
            data.put("capacity",200).put("side",bid?"BID":"ASK").put("staleAt",CUT.plusSeconds(bid?1:0).toString())
                .putArray("levels").addObject().put("rank",1).put("quantity",100).put("orders",2).put("price",bid?99:101);
        }else{
            d.put("delivery","v1:DHAN:"+GEN+":"+frame+":0:0");
            var rec=obs.addObject().put("kind",kind);
            rec.putObject("scope").put("role","LIVE").put("provider","DHAN").put("canonical",KEY)
                .put("generation",GEN.toString()).put("master",MASTER.toString())
                .put("segment","NFO").put("securityId",912).put("session","2026-12-01");
            rec.putObject("delivery").put("generation",GEN.toString()).put("provider","DHAN")
                .put("frame",frame).put("packet",0).put("component",0);
            rec.putObject("clocks").put("receipt",t).put("knownAt",t).put("exchange",t);
            var f=rec.putObject("fields");
            f.putObject("OI").put("type","number").put("number",kind.equals("FULL")?7:8);
            if(kind.equals("FULL"))f.putObject("PRICE").put("type","number").put("number",100);
        }
        return d;
    }
    static ObjectNode hybrid(ObjectNode ordinary,ObjectNode interest){
        var e=JSON.createObjectNode().put("decisionId",31).put("replay",false).put("currentPriceEligible",true);
        var d=e.putObject("decision").put("schema",1).put("purpose","CURRENT_REFERENCE").put("policy","policy")
            .put("gateway",2).put("token",b.providerToken()).put("calendar","dated").put("continuity","UNPROVEN")
            .put("analyticsEligible",false).put("candleEligible",false).put("session","2026-12-01");
        var instrument=(ObjectNode)ordinary.at("/binding/instrument").deepCopy();
        instrument.put("canonicalInstrumentId",b.canonicalId().toString());
        d.putObject("contract").set("instrument",instrument);
        d.putObject("dhanSession").put("source",GEN.toString()).put("roster",MASTER.toString());
        d.set("dhanBinding",ordinary.get("binding").deepCopy());
        var selected=d.putObject("selection").putObject("selected");
        for(String g:List.of("PRICE","OI")){
            var item=(ObjectNode)(g.equals("PRICE")?ordinary:interest).at("/observations/0").deepCopy();
            item.put("source","DHAN").put("unit",g.equals("PRICE")?"INR":"PROVIDER_SNAPSHOT_UNITS")
                .put("clock","EXCHANGE").put("expiresAt",CUT.plusSeconds(2).toString());
            if(g.equals("PRICE"))((ObjectNode)item.get("fields")).remove("OI");
            selected.set(g,item);
        }
        return e;
    }
    public static void main(String[] args)throws Exception{
        if(!ClockNative.class.desiredAssertionStatus())throw new IllegalStateException();
        root=Path.of(args[0]);pins=ClockRead.pins();
        var approved=read(root.resolve("oi-expired"),"ABO");
        var fields=approved.evidence().fields();
        assert fields.get(2).qualified()&&fields.get(3).reason().equals("EXPIRED")&&!fields.get(5).qualified();
        b=fields.get(2).target();
        var rules=new ArrayList<Rule>();
        for(var g:List.of(Group.PRICE,Group.OI,Group.VENDOR))rules.add(new Rule(b.product(),null,g,
                List.of("FULL","OI_ONLY","CURRENT_REFERENCE","CHAIN").stream()
                   .map(k->new Choice(Provider.DHAN,k,Duration.ofSeconds(3),0)).toList()));
        var policy=new ProviderPolicy("offline",Mode.DHAN_ONLY,"references",LocalDate.parse("2026-12-01"),64,rules);
        var link=new Link(b.canonicalId(),MASTER,2,GEN,"NSE","NFO",912,"ROOT",b,CUT.minusSeconds(120),CUT.plusSeconds(120),CUT.minusSeconds(120));
        var plan=new SourceLedger.Plan(policy,new ChainCutAnalytics.Display(BigDecimal.TEN,1),List.of(link));
        var full=base("FULL",12,2);var oi=base("OI_ONLY",13,1);
        var facts=new ArrayList<Fact>();
        for(var raw:List.of(full,oi)){
            var doc=JSON.readTree(bytes(raw));
            var data=DhanReference.decode(doc,1,KEY);
            assert !data.analyticsEligible();
            var decision=referenceDecisions(data,doc,CUT,plan);
            assert decision.status().equals("REFERENCE_ONLY")&&decision.groups().stream().noneMatch(Decision::qualified);
            var next=dhan(data,doc,link,CUT,"references");
            assert data.product().equals("FULL")?data.price().intValueExact()==100:data.price()==null&&data.oi()==8L;
            facts.addAll(next);
            System.out.println("R1 AUTH-21 "+data.product()+" delivery="+data.delivery()+" groups="+next.stream().map(Fact::group).toList()+" eligible=false");
        }
        var h=HybridReference.decode(JSON.readTree(bytes(hybrid(full,oi))),b.canonicalId(),b.providerToken(),"policy",CUT);
        assert h.current("PRICE",CUT)&&!h.analyticsEligible();
        var combined=ProviderFields.hybrid(h,b,"references");facts.addAll(combined);
        assert combined.size()==2;
        for(var g:List.of(Group.PRICE,Group.OI)){
            var d=policy.select(b,g,Use.PRIVATE_ANALYSIS,CUT,CUT,facts,List.of(),null);
            assert !d.qualified()&&d.reason().equals("REFERENCE_ONLY");
            System.out.println("R1 AUTH-21 CURRENT_REFERENCE "+g+" continuity=UNPROVEN private="+d.reason());
        }
        var sides=new ArrayList<DhanReference.Captured>();
        for(boolean bid:List.of(true,false)){
            var message=JSON.readTree(bytes(base(bid?"DEPTH_200_BID":"DEPTH_200_ASK",bid?20:19,bid?1:2)));
            var side=DhanReference.decode(message,1,KEY);
            sides.add(new DhanReference.Captured(side,side.receipt()));
        }
        var pair=DhanReference.specialist(sides,GEN,200,CUT,Duration.ofSeconds(2));
        assert pair.bid()!=null&&pair.ask()==null&&!pair.withinSkew();
        assert specialist(sides,link,200,CUT,CUT,Duration.ofSeconds(2),policy).isEmpty();
        var chain=JSON.readTree(bytes(base("CHAIN",1,30)));
        var ref=DhanReference.decode(chain,1,KEY);
        assert ref.vendor().delta().doubleValue()==.25;
        var vendor=dhan(ref,chain,link,CUT,"references");
        var sensitivity=policy.select(b,Group.VENDOR,Use.PRIVATE_ANALYSIS,CUT,CUT,vendor,List.of(),null);
        assert sensitivity.reason().equals("STALE")&&!sensitivity.qualified();
        System.out.println("R1 AUTH-33 premium="+approved.evidence().prices().getFirst().premium()+" OI=EXPIRED book=MISSING independentBid=present ask=expired vendor=STALE");
    }
}
