package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.ExchangeStudy.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.Venue.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.Kind.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.Method.*;
import static com.qfae.ingestion.shadow.Settlement.Purpose.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.MarketEvidence.*;
import static com.qfae.ingestion.shadow.IndexReplay.*;
import static org.junit.jupiter.api.Assertions.*;

class ExchangeTest {
    static final Instant AT=T.plusSeconds(60);
    static final Instant END=T.plusSeconds(3*86400+300);
    static BigDecimal n(double x) { return BigDecimal.valueOf(x); }
    static Proof proof(String name,Instant pub) {
        return new Proof(name,Authority.SYNTHETIC,T.minusSeconds(86400),END.plusSeconds(86400),pub,pub,pub,true,false);
    }
    static final Proof REF=proof("synthetic-terms",T);
    static Rule rule(Venue venue,Kind kind,Settlement.Purpose purpose,Method m) {
        return new Rule(venue,kind==INDEX?"CM":"NFO",kind,venue+"-fixture",venue+"-"+m,
                "synthetic-"+kind,null,purpose,m,REF,2,RoundingMode.HALF_UP,.01);
    }
    static List<Rule> rules() {
        var list=new ArrayList<Rule>();
        list.add(rule(NSE,VIX,null,INDIA_VIX));
        for(var v:Venue.values()) {
            list.add(rule(v,INDEX,null,v==NSE?NIFTY_FLOAT:BSE_FLOAT));
            list.add(rule(v,INDEX_FUTURE,DAILY,FUTURE_VWAP));
            list.add(rule(v,INDEX_OPTION,BASE,OPTION_CLOSE));
            list.add(rule(v,INDEX_OPTION,FINAL,v==NSE?INDEX_CTS:INDEX_CLOSE));
            list.add(rule(v,INDEX_FUTURE,FINAL,v==NSE?INDEX_CTS:INDEX_CLOSE));
            list.add(rule(v,STOCK_FUTURE,DAILY,FUTURE_VWAP));
            list.add(rule(v,STOCK_FUTURE,FINAL,STOCK_CTS));
            list.add(rule(v,STOCK_OPTION,FINAL,STOCK_CTS));
        }
        return list;
    }
    static Session day(Instant at) {
        return new Session("SYN",at.atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate(),
                at.minusSeconds(3600),at,at,"SPECIAL_FIXTURE",false,REF);
    }
    static Window window(Venue v,String symbol,Instant at,int seconds,double value,boolean pool) {
        var qty=value==0 ? 0 : seconds==3600 ? 200 : 100;
        var pair=List.of(new Volume(v.name(),n(value*qty),qty),new Volume(v==NSE?"BSE":"NSE",n((value+1)*qty),qty));
        var list=pool?pair:pair.subList(0,1);
        return new Window(symbol,at.minusSeconds(seconds),at,proof("trades",at),list,
                list.stream().map(Volume::venue).toList(),true);
    }
    static Basket basket(Venue v,Instant at,Phase phase,int count,int shock) {
        var all=new ArrayList<Member>();
        for(int i=1;i<=count;i++) {
            double p=100+i+(i==1?shock:0);
            var px=new Price(phase==Phase.SETTLEMENT ? Route.CTS_SETTLEMENT
                    : phase==Phase.CLOSE ? Route.PROVIDER_CLOSE : Route.LAST_TRADE,at,proof("tick-"+i,at),n(p),null,
                    phase==Phase.SETTLEMENT ? window(v,"stock"+i,at,1800,p,false) : null,null,false);
            all.add(new Member(id(500+i),"stock"+i,"sector"+i%4,"edition1",10000+i*100,n(.4+(i%5)*.1),REF,px,null));
        }
        return new Basket(v==NSE?id(0):id(888),v==NSE?"NIFTY fixture":"SENSEX fixture","CM","edition1",
                phase,REF,all.stream().map(Member::instrument).toList(),all,n(2000),REF,null,Map.of(),4);
    }
    static IndiaVix.Quote quote(Instant at,double mid) {
        return new IndiaVix.Quote(n(mid-.1),n(mid+.1),at,proof("book",at));
    }
    static IndiaVix.Monthly month(Instant at,int days,int left,int rev) {
        var rows=new ArrayList<IndiaVix.Pair>();
        var expiry=at.plusSeconds(86400L*days);
        for(int k:new int[]{23800,24100,24400,24600,24800,24900,25000,25100,25300,25500,25800,26100}) {
            double time=(days==9?330:650)*Math.exp(-Math.abs(k-25000)/620.);
            var call=quote(at,time+Math.max(25010-k,0));
            var put=quote(at,time+Math.max(k-25010,0)+(k==24900?rev*5:0));
            if(k==24400) put=null;
            if(k==25500) call=new IndiaVix.Quote(n(0),n(5),at,proof("zero",at));
            if(k==26100) call=new IndiaVix.Quote(n(1),n(7),at,proof("wide",at));
            rows.add(new IndiaVix.Pair(n(k),call,put));
        }
        return new IndiaVix.Monthly("month-"+days,expiry,left,"future-"+days,expiry,n(25010),at,
                proof("last",at),days<=30?30:90,days<=30?.039:.0465,REF,rows,rows.size());
    }
    static IndiaVix.Strip strip(Instant at,int rev) {
        return new IndiaVix.Strip(id(0),"NFO",REF,List.of(month(at,9,6,rev),month(at,37,25,rev)),null);
    }
    static Settlement.Contract contract(Venue v,Kind kind,Settlement.Purpose purpose,Instant at) {
        boolean option=kind==INDEX_OPTION || kind==STOCK_OPTION;
        boolean stock=kind==STOCK_OPTION || kind==STOCK_FUTURE;
        int number=stock?350+kind.ordinal():v==NSE?(option?2:1):300+kind.ordinal();
        UUID underlying=stock?id(560):v==NSE?id(0):id(888);
        var terms=new Settlement.Terms(id(number),underlying,"SYN-"+number,"NFO","terms",purpose==FINAL?at:END,
                n(.05),65,option?true:null,option?n(stock?100:24850):null,REF);
        var mark=new Settlement.Mark(n(option?175:25015),n(option?174.9:25014.9),n(option?175.1:25015.1),at,proof("trade",at));
        var m=new Settlement.Model(n(25000),at,proof("published-index",at),.2,.06,REF,n(25015),END,at,proof("future",at),
                List.of(new Settlement.Distribution(at.plusSeconds(300),n(3),REF)));
        var w=window(v,(stock && purpose==FINAL ? underlying:id(number)).toString(),at,1800,
                stock?111:option?175:25015,purpose!=BASE);
        return new Settlement.Contract(kind+"-"+purpose,kind,purpose,terms,purpose==FINAL?null:mark,w,
                purpose==FINAL?null:window(v,id(number).toString(),at,3600,option?173:25012,false),
                option?null:n(stock?110:25001),REF,purpose==FINAL?null:m,null,null,null,null);
    }
    static Published target(String key,Instant at,double points) {
        return new Published(key,at,n(points),proof("publication-"+key,at),null);
    }
    static Frame frame(Venue v,Instant at,Phase phase,int count,int shock) {
        return new Frame(v+"-"+at,v,at,day(at),basket(v,at,phase,count,shock),null,List.of(),
                List.of(target("INDEX",at,25000)));
    }
    static Frame live(Instant at,int correction) {
        return new Frame("aligned-"+at,NSE,at,day(at),basket(NSE,at,Phase.INTRADAY,50,correction),strip(at,correction),
                List.of(contract(NSE,INDEX_OPTION,BASE,at),contract(NSE,INDEX_FUTURE,DAILY,at)),
                List.of(target("INDEX",at,24000),target("VIX",at,18),target("INDEX_FUTURE-DAILY",at,25015.5),
                        target("INDEX_OPTION-BASE",at,175)));
    }
    static Frame settlement(Venue venue) {
        var rows=List.of(contract(venue,INDEX_OPTION,FINAL,END),contract(venue,INDEX_FUTURE,FINAL,END),
                contract(venue,STOCK_FUTURE,FINAL,END),contract(venue,STOCK_OPTION,FINAL,END));
        return new Frame("expiry-"+venue,venue,END,day(END),
                basket(venue,END,venue==NSE?Phase.SETTLEMENT:Phase.CLOSE,venue==NSE?50:30,1),
                null,rows,rows.stream().map(c->target(c.id(),END,111.5)).toList());
    }
    static HistoryBatch add(HistoryBatch job,List<Frame> frames,List<Rule> rules) {
        var request=new Request("fixture",id(0),2000,1000,3000,1500000,rules,frames);
        return change(job,x->x.set("exchange",JSON.valueToTree(request)));
    }
    static HistoryBatch job(int rev,String prior) {
        return add(ExposureTest.job(rev,prior),List.of(live(AT,0),live(AT.plusSeconds(60),rev+1),
                settlement(NSE),settlement(BSE)),rules());
    }
    static HistoryBatch single(Frame f) { return add(batch(),List.of(f),rules()); }
    static Cut evaluate(HistoryBatch job) { return replay(job).exchange().cuts().getFirst(); }
    static final String SOURCE="/exchange/frames/0";
    @Test void fullPrivatePathAndCorrection() {
        var base=job(0,null);
        var result=replay(base);
        var initial=result.exchange();
        assertEquals(initial,replay(base).exchange());
        assertEquals(4,initial.cuts().size());
        var a=initial.cuts().getFirst();
        assertNotNull(a.vix().result(),a.vix().status());
        assertEquals("INDEPENDENT",a.vix().status());
        assertEquals(.25,a.vix().result().frontWeight(),1e-12);
        assertEquals(14,a.vix().result().observedContext());
        assertEquals(11,a.vix().result().front().used());
        assertEquals("SPLINE_ZERO_BID",a.vix().result().front().strikes().get(9).call().source());
        assertEquals("EXCLUDED",a.vix().result().front().strikes().getLast().selected());
        var b=initial.cuts().get(1).index().result();
        assertEquals(0,b.reconciliationResidual().doubleValue(),1e-20);
        assertEquals(1,b.breadth().advances());
        assertEquals(49,b.breadth().unchanged());
        assertEquals(.5*10100/2000,b.breadth().net().doubleValue(),1e-12);
        for(var c:initial.cuts()) for(var item:c.contracts().values()) assertNotNull(item.result(),item.status());
        var option=a.contracts().get("INDEX_OPTION-BASE").result().diagnostics();
        assertNotNull(option.marketIv());
        assertNotEquals(option.calibratedReprice(),option.bsm());
        assertNotNull(option.black76());
        var f=a.contracts().get("INDEX_FUTURE-DAILY").result();
        assertEquals(25015.5,f.reference().doubleValue());
        assertNotEquals(f.diagnostics().carryFuture(),f.diagnostics().discreteFuture());
        assertNotNull(result.exposure());
        var updated=replay(job(1,"supersedes")).exchange().cuts();
        assertEquals(a,updated.getFirst());
        assertNotEquals(b.value(),updated.get(1).index().result().value());
        assertNotEquals(initial.cuts().get(1).vix().result().rawPoints(),updated.get(1).vix().result().rawPoints());
    }

    @Test void ruleTimesWithdrawalAmbiguityAndEvidence() {
        var j=single(frame(NSE,AT,Phase.INTRADAY,3,0));
        var target=SOURCE+"/basket/members/0";
        assertEquals("STALE_INPUT",evaluate(change(j,x->nodeAt(x,target+"/price").put("time",T.toString()))).index().status());
        assertEquals("AUTHORITY_OR_WITHDRAWAL",evaluate(change(j,x->nodeAt(x,target+"/terms")
                .put("source","BROKER"))).index().status());
        assertEquals("SESSION_UNAVAILABLE",evaluate(change(j,x->nodeAt(x,SOURCE+"/session")
                .put("halted",true))).index().status());
        assertEquals("MISSING_MEMBER",evaluate(change(j,x->((com.fasterxml.jackson.databind.node.ArrayNode)
                x.at(SOURCE+"/basket/members")).remove(1))).index().status());
        assertEquals("CIRCULAR_DIVISOR",evaluate(change(j,x->nodeAt(x,SOURCE+"/basket/divisorProof")
                .put("id","publication-INDEX"))).index().status());
        var current=rule(NSE,INDEX,null,NIFTY_FLOAT);
        var p=proof("revision",AT);
        var update=new Rule(NSE,"CM",INDEX,"issuer","next","synthetic",null,null,NIFTY_FLOAT,p,2,RoundingMode.HALF_UP,.01);
        var amended=add(batch(),j.exchange().frames(),List.of(current,update));
        assertEquals("AMBIGUOUS_RULE",evaluate(amended).index().status());
        var replaced=change(amended,x->nodeAt(x,"/exchange/rules/1").put("replaces",current.version()));
        assertEquals("next",evaluate(replaced).index().method());
        var later=change(replaced,x->nodeAt(x,"/exchange/rules/1/proof").put("approved",j.knowledge().plusSeconds(1).toString()));
        assertEquals(current.version(),evaluate(later).index().method());
        assertEquals("AUTHORITY_OR_WITHDRAWAL",evaluate(change(replaced,x->nodeAt(x,"/exchange/rules/1/proof")
                .put("withdrawn",true))).index().status());
        assertEquals("NO_EFFECTIVE_RULE",evaluate(change(j,x->nodeAt(x,"/exchange/rules/1/proof")
                .put("until",AT.toString()))).index().status());
    }

    @Test void divisorValidationMustBeOutOfSample() {
        var first=frame(NSE,AT,Phase.INTRADAY,3,0);
        var second=frame(NSE,AT.plusSeconds(60),Phase.INTRADAY,3,0);
        var j=change(add(batch(),List.of(second,first),rules()),x->{
            for(int i=0;i<=1;i++) nodeAt(x,"/exchange/frames/"+i+"/basket").remove("divisor");
            nodeAt(x,SOURCE+"/basket").put("inferFrom",first.id());
        });
        var result=replay(j).exchange();
        assertEquals("CAPITAL_ONLY",result.cuts().getFirst().index().status());
        assertEquals("PRIOR_IMPLIED",result.cuts().getLast().index().status());
        assertEquals(25000,result.cuts().getLast().index().result().value().doubleValue(),1e-10);
        assertEquals(1,result.statistics().get("NSE/INDEX/INTRADAY").excluded());
        assertEquals("CIRCULAR_OR_STALE_DIVISOR",evaluate(change(j,x->nodeAt(x,"/exchange/frames/1/basket")
                .put("inferFrom",first.id()))).index().status());
    }

    @Test void whitePaperWorkedExampleAndSpline() {
        // Printed sums are rounded. Check the publication's monthly variances and 30-day combination.
        double integrated=IndiaVix.integrated(.072979,12960,.070942,53280);
        assertEquals(26.66,Math.sqrt(integrated*365/30)*100,.005);
        var prices=new TreeMap<Double,Double>();
        double[] knots={.45,.775,1.1,1.95,3.375,4.475,7.85,13.3,22.575,40.45,74.45,
                129.475,203.275,296.5,368,494.175,592};
        for(int i=0;i<knots.length;i++) prices.put(i<=3?3800.+200*i:4100.+100*i,knots[i]);
        var spline=new IndiaVix.Spline(prices);
        var missing=new IndiaVix.Mid(null,"WIDE");
        assertEquals(.60,spline.fill(3900,missing).price(),.005);
        assertEquals(.96,spline.fill(4100,missing).price(),.005);
        assertEquals(1.23,spline.fill(4300,missing).price(),.005);
        assertNull(spline.fill(5800,missing).price());
    }
    @Test void vixClockEligibilityAndRoll() {
        var base=single(live(AT,0));
        var path=SOURCE+"/options/months/0";
        var result=evaluate(base).vix().result();
        assertNull(result.observedContext());
        assertEquals(result,evaluate(change(base,x->nodeAt(x,SOURCE+"/published/1").put("value",2000))).vix().result());
        var changed=change(base,x->nodeAt(x,path).put("rate",.088));
        assertNotEquals(result.rawPoints(),evaluate(changed).vix().result().rawPoints());
        assertEquals(24900,evaluate(change(base,x->nodeAt(x,path).put("last",25000))).vix().result()
                .front().k0().doubleValue());
        assertEquals("FUTURE_MATURITY",evaluate(change(base,x->nodeAt(x,path)
                .put("futureExpiry",AT.toString()))).vix().status());
        assertEquals("FAR_MONTH_REQUIRED",evaluate(change(base,x->nodeAt(x,path).put("sessionsLeft",3))).vix().status());
        var rolled=change(base,x->((com.fasterxml.jackson.databind.node.ArrayNode)x.at(SOURCE+"/options/months"))
                .insert(0,JSON.valueToTree(month(AT,2,2,0))));
        assertTrue(evaluate(rolled).vix().result().rolled());
        assertEquals(result.rawPoints(),evaluate(rolled).vix().result().rawPoints());
        assertEquals("TRUNCATED_OPTION_LIST",evaluate(change(base,x->nodeAt(x,path).put("listed",13))).vix().status());
        assertEquals("MIBOR_TENOR_OR_TIME",evaluate(change(base,x->nodeAt(x,path).put("rateDays",7))).vix().status());
        assertEquals("DUPLICATE_STRIKE",evaluate(change(base,x->nodeAt(x,path+"/strikes/0").put("strike",24100))).vix().status());
        var empty=evaluate(change(base,x->{
            for(int i=0;i<12;i++) nodeAt(x,path+"/strikes/"+i).remove("put");
        })).vix();
        assertEquals("INSUFFICIENT_KNOTS",empty.result().front().status());
        assertNull(empty.result().rawPoints());
    }

    static HistoryBatch action(Action type) {
        var before=frame(NSE,AT,Phase.INTRADAY,3,0);
        var after=frame(NSE,AT.plusSeconds(60),Phase.INTRADAY,3,0);
        return change(add(batch(),List.of(before,after),rules()),x->{
            var b=nodeAt(x,"/exchange/frames/1/basket");
            var m=nodeAt(b,"/members/0");
            int shares=switch(type) {
                case SPLIT,BONUS,RIGHTS -> 20200;
                case REVERSE -> 5050;
                case ISSUE -> 10200;
                case BUYBACK -> 10000;
                default -> 10100;
            };
            var px=switch(type) {
                case SPLIT,BONUS -> 50.5;
                case REVERSE -> 202;
                case RIGHTS -> 75.5;
                case ORDINARY,SPECIAL -> 98;
                default -> 101;
            };
            var ratio=switch(type) {case REVERSE -> .5; case RIGHTS -> 1; default -> 2;};
            m.put("shares",shares);
            nodeAt(m,"/price").put("value",px);
            var event=new Event(type,T,after.at(),null,n(ratio),n(type==Action.RIGHTS?50:3),n(101),"test announcement",REF);
            m.set("action",JSON.valueToTree(event));
            if(type==Action.IWF) m.put("iwf",.48);
            if(type==Action.REPLACEMENT || type==Action.DELIST) {
                b.putObject("removals").set(id(501).toString(),JSON.valueToTree(event));
                m.put("instrument",id(800).toString()).put("security","new");
                nodeAt(m,"/action").put("action","REPLACEMENT");
                ((com.fasterxml.jackson.databind.node.ArrayNode)b.get("roster")).set(0,JSON.valueToTree(id(800)));
            }
        });
    }
    @Test void datedActionContinuityAndDecomposition() {
        for(var kind:Action.values()) {
            var job=action(kind);
            var r=replay(job).exchange().cuts().getLast().index().result();
            assertNotNull(r,kind.name());
            assertEquals(0,r.reconciliationResidual().doubleValue(),1e-21);
            if(kind==Action.ORDINARY) assertTrue(r.breadth().net().signum()<0);
            else assertEquals(0,r.breadth().net().doubleValue(),1e-20);
            var corrected=change(job,x->nodeAt(x,"/exchange/frames/1/basket").put("divisor",r.continuityDivisor()));
            var rows=replay(corrected).exchange().cuts();
            assertEquals("SUPPLIED",rows.getLast().index().status());
            if(kind!=Action.ORDINARY) assertEquals(rows.getFirst().index().result().value().doubleValue(),
                    rows.getLast().index().result().value().doubleValue(),1e-10);
        }
        assertEquals("PROVIDER_DECISION",replay(change(action(Action.DEMERGER),x->
                nodeAt(x,"/exchange/frames/1/basket/members/0/action").put("decision","")))
                .exchange().cuts().getLast().index().status());
    }
    @Test void openingAuctionClosingFallbackAndNoLastTickSubstitution() {
        var input=single(frame(NSE,AT,Phase.INTRADAY,1,0));
        String path=SOURCE+"/basket/members/0/price";
        var curve=new Auction(List.of(new Level(n(99),100,90),new Level(n(101),90,100)),true,proof("open",AT));
        var open=change(input,x->{
            nodeAt(x,SOURCE+"/basket").put("phase","OPEN");
            nodeAt(x,path).put("route","OPEN_AUCTION").put("adjustedPrevious",100).set("auction",JSON.valueToTree(curve));
        });
        assertEquals(100,evaluate(open).index().result().rows().getFirst().price().intValue());
        var close=change(open,x->{
            nodeAt(x,SOURCE+"/basket").put("phase","CLOSE");
            var px=nodeAt(x,path).put("route","CLOSE_AUCTION");
            px.set("window",JSON.valueToTree(window(NSE,"stock1",AT,900,103,false)));
            px.set("auction",JSON.valueToTree(new Auction(List.of(),true,proof("auction",AT))));
        });
        assertEquals(103,evaluate(close).index().result().rows().getFirst().price().doubleValue());
        assertEquals("PRICE_CONVENTION",evaluate(change(close,x->nodeAt(x,path).put("route","LAST_TRADE"))).index().status());
    }

    static Outcome<Settlement.Result> first(HistoryBatch job) {
        return evaluate(job).contracts().values().iterator().next();
    }
    static HistoryBatch one(Venue venue,Kind kind,Settlement.Purpose purpose,Method method) {
        var f=new Frame("one",venue,AT,day(AT),null,null,List.of(contract(venue,kind,purpose,AT)),List.of());
        return add(example(4,7,1,0,null,0,true),List.of(f),List.of(rule(venue,kind,purpose,method)));
    }
    @Test void clearingAndExceptionalBranches() {
        for(var venue:Venue.values()) {
            if(venue==NSE) assertEquals("CONTRACT_MISMATCH",evaluate(single(settlement(venue)))
                    .contracts().get("INDEX_OPTION-FINAL").status());
            var end=evaluate(add(example(4,7,1,0,null,0,true),List.of(settlement(venue)),rules()));
            for(var row:end.contracts().values()) {
                var value=row.result();
                assertNotNull(value,row.status());
                if(value.contract().startsWith("STOCK")) {
                    assertEquals(111.50,value.reference().doubleValue());
                    assertEquals("PHYSICAL_IF_ASSIGNED",value.delivery());
                    if(value.contract().startsWith("STOCK_OPTION")) assertEquals(747.50,value.payoffLot().doubleValue());
                } else assertEquals("CASH",value.delivery());
            }
            var path=SOURCE+"/contracts/0";
            for(var k:List.of(INDEX_FUTURE,STOCK_FUTURE)) {
                var daily=one(venue,k,DAILY,FUTURE_VWAP);
                assertNotNull(first(daily).result());
                assertEquals("WINDOW_OR_CONTRACT",first(change(daily,x->nodeAt(x,path+"/window")
                        .put("complete",false))).status());
                var illiquid=change(one(venue,k,DAILY,ILLIQUID_CARRY),x->
                        nodeAt(x,path).put("reason","controlled illiquid branch").set("exception",JSON.valueToTree(REF)));
                assertEquals(25000*Math.exp(.06*HistoryPricing.years(AT,END)),first(illiquid).result().unrounded().doubleValue(),1e-10);
                assertEquals("ILLIQUID_STATUS",first(one(venue,k,DAILY,ILLIQUID_CARRY)).status());
            }
            var directive=change(one(venue,INDEX_FUTURE,DAILY,EXCEPTION),x->nodeAt(x,path)
                    .put("decision",25345).put("reason","synthetic directive").set("exception",JSON.valueToTree(REF)));
            assertEquals("DIRECTIVE_ONLY",first(directive).comparison().status());
            assertEquals(25345,first(directive).result().reference().intValue());
        }
    }
    @Test void derivativeBaseAndContractAdjustment() {
        String path=SOURCE+"/contracts/0";
        var untraded=change(one(NSE,INDEX_OPTION,BASE,OPTION_CLOSE),x->{
            var c=nodeAt(x,path);
            c.remove("mark");
            c.set("window",JSON.valueToTree(window(NSE,id(2).toString(),AT,1800,0,false)));
            c.set("session",JSON.valueToTree(window(NSE,id(2).toString(),AT,3600,0,false)));
        });
        assertEquals("UNTRADED_BASE",first(untraded).status());
        var introduced=first(one(NSE,INDEX_OPTION,BASE,THEORY_BASE));
        assertEquals(first(untraded).result().reference(),introduced.result().reference());
        var ltp=change(untraded,x->{
            nodeAt(x,"/exchange").put("maxAgeMs",3600000);
            nodeAt(x,path).set("session",JSON.valueToTree(window(NSE,id(2).toString(),AT,3600,160,false)));
            nodeAt(x,path).set("mark",JSON.valueToTree(new Settlement.Mark(n(162),null,null,AT.minusSeconds(2000),REF)));
        });
        assertEquals("SESSION_LAST",first(ltp).status());
        var stock=one(NSE,STOCK_FUTURE,DAILY,FUTURE_VWAP);
        for(var a:List.of(Action.RIGHTS,Action.BONUS,Action.SPLIT,Action.REVERSE,Action.SPECIAL,Action.ORDINARY)) {
            var amended=change(stock,x->nodeAt(x,path).set("rebase",JSON.valueToTree(new Settlement.Rebase(
                    a,n(100),n(50),n(a==Action.REVERSE?.5:2),n(4),n(105),REF))));
            var v=first(amended).result().adjustment();
            assertEquals(a==Action.SPECIAL?4800:5000,v.strikeOrFutureBase().multiply(v.lot()).doubleValue(),1e-12);
        }
        var mismatch=change(untraded,x->nodeAt(x,path+"/model").put("forwardExpiry",T.toString()));
        assertEquals("FORWARD_EXPIRY",first(mismatch).status());
        assertEquals("NO_PRESCRIBED_RATE",first(change(untraded,x->nodeAt(x,path+"/model").remove("prescribedRate"))).status());
    }

    @Test void onlyExplicitImmediateTickCanCarryVariance() {
        var before=live(AT,0);
        var after=live(AT.plusSeconds(60),0);
        var initial=add(batch(),List.of(before,after),rules());
        var j=change(initial,x->{
            for(int i=0;i<12;i++) nodeAt(x,SOURCE+"/options/months/0/strikes/"+i).remove("put");
            nodeAt(x,SOURCE+"/options").put("precedingTick",after.id());
        });
        assertNull(evaluate(j).vix().result().rawPoints());
        var carry=change(initial,x->{
            var root="/exchange/frames/1/options";
            for(int i=0;i<12;i++) nodeAt(x,root+"/months/0/strikes/"+i).remove("put");
            for(int i=0;i<2;i++) {
                var expiry=before.options().months().get(i).expiry().toString();
                nodeAt(x,root+"/months/"+i).put("expiry",expiry).put("futureExpiry",expiry);
            }
            nodeAt(x,root).put("precedingTick",before.id());
        });
        var v=replay(carry).exchange().cuts().getLast().vix();
        assertEquals("PRIOR_TICK_VARIANCE",v.status());
        assertEquals("CARRIED_VARIANCE",v.comparison().status());
        assertNull(v.comparison().within());
    }

    @Test void impliedDivisorRequiresUnchangedTermsAndANewPrint() {
        var a=frame(NSE,AT,Phase.INTRADAY,3,0);
        var b=frame(NSE,AT.plusSeconds(1),Phase.INTRADAY,3,1);
        var jobs=change(add(batch(),List.of(a,b),rules()),x->{
            nodeAt(x,SOURCE+"/basket").remove("divisor");
            var second=nodeAt(x,"/exchange/frames/1/basket");
            second.remove("divisor");
            second.put("inferFrom",a.id());
        });
        var priorPrint=change(jobs,x->nodeAt(x,"/exchange/frames/1/published/0")
                .put("at",a.at().toString()));
        var result=replay(priorPrint).exchange().cuts().getLast().index();
        assertAll(
            ()->assertEquals("REUSED_DIVISOR_TARGET",result.comparison().status()),
            ()->assertNull(result.comparison().signed()),
            ()->assertEquals("CIRCULAR_OR_STALE_DIVISOR",replay(change(jobs,x->
                    nodeAt(x,"/exchange/frames/1/basket/members/0").put("shares",20300)))
                    .exchange().cuts().getLast().index().status()),
            ()->assertEquals("COMPARED",replay(jobs).exchange().cuts().getLast().index().comparison().status()));
    }

    @Test void publicationCorrectionIsIndependentAndCausal() {
        var original=single(frame(NSE,AT,Phase.INTRADAY,3,0));
        var updated=new Published("INDEX",AT,n(25100),proof("updated",AT.plusSeconds(10)),"publication-INDEX");
        var amended=change(original,x->((com.fasterxml.jackson.databind.node.ArrayNode)
                x.at(SOURCE+"/published")).add(JSON.valueToTree(updated)));
        var correction=evaluate(amended).index();
        assertEquals(25100,correction.comparison().published().doubleValue());
        assertEquals("OFFICIAL_CORRECTION",correction.comparison().cause());
        assertEquals(evaluate(original).index().result().value(),correction.result().value());
        var path=SOURCE+"/published/1";
        var early=change(amended,x->nodeAt(x,path+"/proof").put("approved",amended.knowledge().plusSeconds(1).toString()));
        assertEquals(evaluate(original).index(),evaluate(early).index());
        var withdrawn=change(amended,x->nodeAt(x,path+"/proof").put("withdrawn",true));
        assertEquals("AUTHORITY_OR_WITHDRAWAL",evaluate(withdrawn).index().comparison().status());
        assertNull(evaluate(withdrawn).index().result().implied());
        var different=change(amended,x->nodeAt(x,path).put("at",AT.minusSeconds(1).toString()));
        assertEquals("AMBIGUOUS_TARGET",evaluate(different).index().comparison().status());
    }
}
