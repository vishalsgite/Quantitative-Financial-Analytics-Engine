package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.Sensitivities.Risk;
import java.math.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.ingestion.shadow.PortfolioCosts.*;
import static com.qfae.ingestion.shadow.PortfolioScenarios.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;
import static java.math.BigDecimal.*;

class PortfolioTest {
    static final Instant A=AdvancedTest.START, B=A.plusSeconds(60), C=B.plusSeconds(60);
    static final Instant END=ExchangeTest.END,FAR=END.plusSeconds(21*86400);
    static final PortfolioStudy.Limits LIMITS=new PortfolioStudy.Limits(24,32,4,128,1000000,120000,1650000);
    static Order order(int n,int number,long quantity,double price) {
        return new Order("l"+n,id(number),"terms",65,quantity,Unit.LOTS,valueOf(price),T,"DECLARED_HYPOTHETICAL",T);
    }
    static Definition definition(String name,Template template,Order... legs) {
        return new Definition(name,"v1",T,template,List.of(legs),ZERO,ZERO);
    }
    static Rule fee(Component c,Event event,Base base,String rate,boolean taxable) {
        return new Rule(c,event,Product.BOTH,Side.BOTH,base,new BigDecimal(rate),
                base==Base.ORDER?valueOf(15):null,taxable,base==Base.EXERCISE_VALUE?-1:2,RoundingMode.HALF_UP);
    }
    static Plan plan(int revision) {
        return new Plan("offline-"+revision,"Synthetic INR, one order per original leg per event",T,FAR.plusSeconds(1),T,true,
                List.of(fee(Component.BROKERAGE,Event.ENTRY,Base.ORDER,revision==0?"10":"12",true),
                        fee(Component.GST,Event.ENTRY,Base.TAXABLE_FEES,".10",false),
                        fee(Component.EXCHANGE,Event.EXIT,Base.TURNOVER,".0001",false),
                        new Rule(Component.EXERCISE,Event.SETTLE,Product.OPTION,Side.SELL,Base.EXERCISE_VALUE,
                                new BigDecimal(".002"),null,false,-1,RoundingMode.HALF_EVEN)));
    }
    static PortfolioScenarios.Path path(String name,long seconds,double points,double vol,GammaProfile.Motion mode,
                                        Map<Instant,BigDecimal> prices) {
        return new PortfolioScenarios.Path(name,seconds,points,0,vol,0,0,0,.001,0,0,mode,Map.of(),prices,
                new PortfolioBooks.Stress(valueOf(2),valueOf(.9),5,valueOf(.05)));
    }
    static PortfolioStudy.Request request(int rev) {
        var all=List.of(
                definition("straddle",Template.STRADDLE,order(1,8,1,rev>=2?112:110),order(2,9,1,110)),
                definition("calendar",Template.CALL_CALENDAR,order(1,8,-1,110),order(2,23,1,230)),
                definition("box",Template.BOX,order(1,6,1,150),order(2,7,-1,70),order(3,10,-1,70),order(4,11,1,150)),
                definition("shared",Template.CUSTOM,order(1,8,1,110),order(2,8,1,110),order(3,1,-1,25015)),
                definition("wing",Template.IRON_CONDOR,order(1,5,1,60),order(2,7,-1,70),order(3,10,-1,70),order(4,12,1,60)));
        var near=Map.of(END,valueOf(25070));
        var paths=List.of(path("down",60,-100,.05,GammaProfile.Motion.FIXED_IV,Map.of()),
                path("surface",0,5,0,GammaProfile.Motion.SSVI_LOG_MONEYNESS,Map.of()),
                path("first",Duration.between(A,END).toSeconds(),70,0,GammaProfile.Motion.STICKY_STRIKE,near),
                path("terminal",Duration.between(A,FAR).toSeconds(),0,0,GammaProfile.Motion.FIXED_IV,
                        Map.of(END,valueOf(25070),FAR,valueOf(25150))));
        var hedge=new PortfolioRisk.Target(List.of(Risk.DELTA,Risk.GAMMA),List.of("l1","l2"),1e-10);
        return new PortfolioStudy.Request("controlled",List.of(A,B,C),all,paths,List.of(),
                List.of(new PortfolioBooks.Evidence(id(58),"synthetic-depth",Unit.UNDERLYING_UNITS,T,FAR,T)),
                plan(rev>=3?1:0),Map.of("straddle",List.of(hedge)),16,new BigDecimal(".07"),2000,1000,.01,LIMITS);
    }
    static HistoryBatch attach(HistoryBatch job,PortfolioStudy.Request request) {
        return change(job,x->x.set("portfolio",JSON.valueToTree(request)));
    }
    static HistoryBatch job(int rev,String previous) {
        var base=StudyTest.job(Math.min(1,rev),previous);
        if(rev>=2) {
            var next=base.knowledge().plusSeconds(rev-1);
            base=change(base,x->x.put("knowledge",next.toString()).put("cause",id(600+rev).toString()));
        }
        var j=attach(base,request(rev));
        if(rev<4) return j;
        return change(j,x->{
            nodeAt(x,"/portfolio/portfolios/0").put("version","v2");
            for(int i=0;i<2;i++) nodeAt(x,"/portfolio/portfolios/0/orders/"+i).put("quantity",-1);
        });
    }
    static PortfolioStudy.Cut cut(PortfolioStudy.Report report,String name,Instant at) {
        return report.results().stream().filter(c->c.strategy().equals(name) && c.at().equals(at)).findFirst().orElseThrow();
    }
    static HistoryBatch one(HistoryBatch j) {
        return change(j,x->{
            var req=nodeAt(x,"/portfolio");
            var first=req.at("/portfolios/0");
            req.putArray("portfolios").add(first);
            req.putArray("cuts").add(A.toString());
        });
    }
    @Test void simultaneousGreeksCostsAndDepth() {
        var j=job(0,null);
        var r=replay(j).portfolio();
        assertEquals(15,r.results().size());
        assertTrue(r.results().stream().allMatch(c->"MARKED".equals(c.status())),()->r.results().stream().map(PortfolioStudy.Cut::status).toList().toString());
        var a=cut(r,"straddle",A);
        assertEquals(-14300,a.payoff().entryCash().intValueExact());
        assertEquals(22,a.ledger().incurred().intValueExact());
        assertEquals(24780,a.payoff().beforeFees().breakevens().getFirst().from().intValueExact());
        assertEquals(25220,a.payoff().beforeFees().breakevens().getLast().from().intValueExact());
        assertEquals("UNBOUNDED",a.payoff().beforeFees().maximumProfit().state());
        assertTrue(a.payoff().afterFees().breakevens().getLast().from().doubleValue()>25220);
        assertEquals("DISPLAYED_ONLY",a.liquidation().status());
        var shared=cut(r,"shared",A);
        assertEquals("PARTIAL_FILL",shared.liquidation().status());
        assertEquals(10,shared.liquidation().estimates().getFirst().unfilled());
        assertNull(shared.ledger().liquidationNet());
        assertEquals(2,shared.exposure().coordinates().size());
        var mapped=shared.exposure().parallelSpot();
        double option=shared.positions().getFirst().greeks().raw().get(Risk.DELTA);
        assertEquals(130*option-65*Math.exp(.047*HistoryPricing.years(A,END)),mapped.delta(),1e-10);
        assertEquals(13,a.exposure().coordinates().getFirst().net().size());
        var h=a.hedges().getFirst();
        assertEquals("HYPOTHETICAL_INCREMENT",h.status());
        assertEquals(-1,h.fractionalLots().getFirst(),1e-10);
        assertEquals(-1,h.fractionalLots().getLast(),1e-10);
        assertEquals("REPRICED",a.stress().scenarios().get(1).status());
        assertEquals(2,cut(r,"straddle",C).history().marked().observations());
        assertNotNull(cut(r,"straddle",B).diagnostics().premiumChange());
        var box=cut(r,"box",A);
        for(var p:box.payoff().terminal().pieces()) {
            assertEquals(0,p.slope().signum());
            assertEquals(9750,p.intercept().intValueExact());
        }
        assertEquals(JSON.valueToTree(r),JSON.valueToTree(replay(j).portfolio()));
        var revised=replay(job(1,"0".repeat(64))).portfolio();
        var original=cut(r,"straddle",B);
        var corrected=cut(revised,"straddle",B);
        assertEquals(a.positions().getFirst().surface(),cut(revised,"straddle",A).positions().getFirst().surface());
        assertNotEquals(a.positions().getFirst().surface(),original.positions().getFirst().surface());
        assertNotEquals(original.positions().getFirst().surface(),corrected.positions().getFirst().surface());
        assertNotEquals(original.stress().scenarios().get(1).beforeFees(),corrected.stress().scenarios().get(1).beforeFees());
    }
    @Test void survivingLegAndSubsequentExpiry() {
        var report=replay(job(0,null)).portfolio();
        var cal=cut(report,"calendar",A);
        assertEquals("PATH_REQUIRED",cal.payoff().status());
        assertNull(cal.payoff().beforeFees());
        var expiry=cal.stress().scenarios().get(2);
        assertEquals(2600,expiry.realized().intValueExact());
        assertTrue(expiry.moves().getLast().price()>0);
        assertEquals(21d/365,expiry.moves().getLast().remaining(),1e-14);
        var last=cal.stress().scenarios().getLast();
        assertEquals(-2600,last.realized().intValueExact());
        assertEquals(0,last.unrealized().signum());
        assertNull(last.exactChange());
        var j=change(job(0,null),x->nodeAt(x,"/portfolio/scenarios/3").putObject("settlement"));
        assertEquals("SETTLEMENT_PATH_REQUIRED",cut(replay(j).portfolio(),"calendar",A).stress().scenarios().getLast().status());
    }
    @Test void noFallbackForMissingLegOrUnsupportedAuthority() {
        var j=one(job(0,null));
        for(String path:List.of("instrument","known","lot")) {
            var changed=change(j,x->{
                var o=nodeAt(x,"/portfolio/portfolios/0/orders/1");
                if(path.equals("lot")) o.put(path,99);
                else o.put(path,path.equals("known")?j.knowledge().plusSeconds(1).toString():id(9999).toString());
            });
            var cut=replay(changed).portfolio().results().getFirst();
            assertNull(cut.ledger()); assertNull(cut.payoff());
        }
        var denied=change(j,x->{nodeAt(x,"/portfolio").remove("costs"); nodeAt(x,"/portfolio").putArray("books");});
        var x=replay(denied).portfolio().results().getFirst();
        assertNull(x.ledger().afterIncurred());
        assertNull(x.ledger().liquidationNet());
        assertNull(x.stress().worstNet());
        assertEquals("MISSING_DEPTH_OR_PROOF",x.liquidation().status());
        assertNull(x.payoff().afterFees());
        assertEquals("MARGIN_UNAVAILABLE",x.exposure().margin());
        assertThrows(IllegalArgumentException.class,()->change(j,z->nodeAt(z,"/portfolio/limits").put("legs",1)));
    }
    @Test void singularAndConditionedHedges() {
        assertNull(PortfolioRisk.solve(new double[][]{{1,1},{1,1+1e-14}},new double[]{1,2},1e-10));
        assertArrayEquals(new double[]{2,-1},PortfolioRisk.solve(new double[][]{{1,1},{.5,-1}},new double[]{1,2},1e-10),1e-11);
    }
    @Test void payoffMetamorphisms() {
        var entry=example(4,1,1,0,null,0).references().entries();
        var put=entry.get(3);
        var call=entry.get(2);
        var p=new Leg(order(1,3,-1,110),put.binding(),END,-65);
        var c=new Leg(order(2,2,-1,110),call.binding(),END,-65);
        var unit=new Leg(order(3,3,1,110).resize(65),put.binding(),END,65);
        assertEquals(65,unit.units());
        var spot=valueOf(25000);
        var both=Payoff.compute(List.of(p,unit),spot,ZERO,null,T).beforeFees();
        assertEquals(1,both.breakevens().size()); assertNull(both.breakevens().getFirst().to());
        assertEquals(0,both.maximumLoss().amount().signum());
        assertEquals("FINITE",Payoff.compute(List.of(p),spot,ZERO,null,T).beforeFees().maximumLoss().state());
        assertEquals("UNBOUNDED",Payoff.compute(List.of(c),spot,ZERO,null,T).beforeFees().maximumLoss().state());
        assertEquals(Payoff.compute(List.of(c,p),spot,ZERO,null,T),Payoff.compute(List.of(p,c),spot,ZERO,null,T));
        assertEquals(p.terminal(ZERO).multiply(TWO),new Leg(order(4,3,-2,110),put.binding(),END,-130).terminal(ZERO));
    }

    @Test void settlementRequiresApprovedPublication() {
        var atExpiry=change(one(job(0,null)),x->{
            var r=nodeAt(x,"/portfolio");
            r.putArray("cuts").add(END.toString());
            r.putArray("portfolios").add(JSON.<com.fasterxml.jackson.databind.JsonNode>valueToTree(
                    definition("expired",Template.CALL,order(1,2,1,150)))).add(JSON.<com.fasterxml.jackson.databind.JsonNode>valueToTree(
                    definition("combo",Template.CALL_CALENDAR,order(1,2,-1,150),order(2,17,1,300))));
            r.putObject("hedges");
        });
        var study=replay(atExpiry).portfolio();
        var a=cut(study,"expired",END);
        assertEquals("SETTLED",a.status());
        assertEquals(-9750,a.ledger().realized().intValueExact());
        assertEquals(0,a.ledger().unrealized().signum());
        assertTrue(a.stress().scenarios().isEmpty());
        var combo=cut(study,"combo",END);
        assertEquals("PARTIALLY_SETTLED",combo.status());
        assertEquals(9750,combo.ledger().realized().intValueExact());
        assertEquals(1,combo.stress().scenarios().getFirst().moves().size());
        var lost=change(atExpiry,x->nodeAt(x,"/exchange/frames/2").putArray("published"));
        assertTrue(replay(lost).portfolio().results().stream().allMatch(c->c.status().startsWith("FINAL_PUBLICATION_REQUIRED")));
    }
    @Test void revisionsAndFuturePerturbation() {
        var original=one(job(0,null));
        var result=replay(original).portfolio().results().getFirst();
        var later=change(original,x->nodeAt(x,"/tape/lanes/8/synthetic/2/bids/0").put("units",500));
        assertEquals(result,replay(later).portfolio().results().getFirst());
        var unavailable=change(original,x->nodeAt(x,"/slices/33/pages/0/proofs/0/decision").remove("eligibleCandle"));
        assertNull(replay(unavailable).portfolio().results().getFirst().ledger());
        var changed=change(original,x->nodeAt(x,"/portfolio/portfolios/0/orders/0").put("entry",120));
        var corrected=replay(changed).portfolio().results().getFirst();
        assertEquals(result.logical(),corrected.logical());
        assertNotEquals(result.revision(),corrected.revision());
        assertEquals(-650,corrected.ledger().beforeFees().subtract(result.ledger().beforeFees()).intValueExact());
        var fixed=change(original,x->nodeAt(x,"/portfolio").set("costs",JSON.valueToTree(plan(1))));
        var newPlan=replay(fixed).portfolio().results().getFirst();
        assertEquals(result.ledger().beforeFees(),newPlan.ledger().beforeFees());
        assertNotEquals(result.ledger().incurred(),newPlan.ledger().incurred());
        assertEquals(result,replay(original).portfolio().results().getFirst());
    }
    @Test void fixedForwardAndIndependentZeroVolatility() {
        var j=one(job(0,null));
        var forward=change(j,x->nodeAt(x,"/policy").put("model","BLACK_76"));
        assertTrue(replay(forward).portfolio().results().getFirst().exposure().coordinates().getFirst().coordinate().startsWith("FORWARD"));
        var zero=change(j,x->nodeAt(x,"/portfolio").putArray("independent").add(JSON.<com.fasterxml.jackson.databind.JsonNode>valueToTree(
                new PortfolioStudy.Volatility(id(8),0,"zero-limit",A,A))));
        var result=replay(zero).portfolio().results().getFirst();
        assertEquals(0,result.positions().getFirst().sigma());
        assertEquals("INCOMPLETE_GREEKS",result.exposure().status());
    }

    @Test void limitsAndStressDomain() {
        var j=one(job(0,null));
        var extreme=change(j,x->{
            var a=nodeAt(x,"/portfolio/scenarios/0");
            a.put("points",0).put("fraction",-1);
            nodeAt(x,"/portfolio/scenarios/1").put("points",10000);
            nodeAt(x,"/portfolio/scenarios/2").put("seconds",0).put("volatility",-2);
        });
        var results=replay(extreme).portfolio().results().getFirst().stress().scenarios();
        assertEquals(0d,results.getFirst().moves().getFirst().price());
        assertTrue(results.getFirst().moves().getLast().price()>24000);
        assertNull(results.get(1).net()); assertNull(results.get(2).net());
        assertThrows(IllegalArgumentException.class,()->replay(change(j,x->nodeAt(x,"/portfolio/limits").put("bytes",1024))));
        var stale=change(j,x->nodeAt(x,"/portfolio/books/0").put("until",A.toString()));
        assertNull(replay(stale).portfolio().results().getFirst().liquidation().displayedPnl());
    }

    @Test void hundredSynchronousHistoricalPnlChanges() {
        var j=change(attach(example(102,0,1,0,null,0),request(0)),x->{
            var r=nodeAt(x,"/portfolio");
            r.putArray("portfolios").add(JSON.<com.fasterxml.jackson.databind.JsonNode>valueToTree(
                    definition("future",Template.FUTURE,order(1,1,1,25000))));
            r.putObject("hedges"); r.put("lookback",100);
            r.putArray("scenarios");
            r.putArray("cuts").add(T.plusSeconds(100*86400+300).toString());
            for(int day=0;day<=100;day++) {
                int value=25000-20*Math.min(7,day)-(day>7?1:0);
                String prefix="/slices/"+(102+day)+"/pages/1/";
                for(String path:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
                    nodeAt(x,prefix+path).put("high",value).put("low",value).put("close",value).put("open",value);
            }
        });
        var history=replay(j).portfolio().results().getFirst().history();
        assertEquals(100,history.marked().observations());
        assertEquals(7,history.marked().loss().rank());
        assertEquals(1300,history.marked().loss().historicalVar());
        assertEquals(1300,history.marked().loss().expectedShortfall());
        assertEquals(9165,history.maximumDrawdown());
        assertEquals(history.marked().loss(),history.replayedShocks().loss());
        var next=change(j,x->nodeAt(x,"/portfolio").put("tail",new BigDecimal(".071")));
        assertEquals(65,replay(next).portfolio().results().getFirst().history().marked().loss().historicalVar());
    }
}
