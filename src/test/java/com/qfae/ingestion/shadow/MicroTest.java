package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.DisplayedBook.*;
import static com.qfae.ingestion.shadow.MarketTape.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;

class MicroTest {
    static final Instant OPEN=T.plusSeconds(86400);
    static final Rules RULES=new Rules("synthetic",2000,1200,3000,5,5000,BigDecimal.TEN,100,
            .45,2,.9,1500,100,1000,1000,3,8000);
    static List<Level> levels(int mid,int gap,int capacity,long size,boolean bid) {
        List<Level> levels=new ArrayList<>();
        for(int i=0;i<capacity;i++) levels.add(new Level(i+1,BigDecimal.valueOf(mid+(bid?-1:1)*(gap+i)),
                size-i%3,10+i));
        return levels;
    }
    static Update row(int i,List<Level> b,List<Level> a,long delay,boolean reset) {
        var at=OPEN.plusSeconds(60+i);
        return new Update("q"+i,new Position(i,0,0),at,at.plusMillis(delay),null,b,a,reset,
                i<4 ? 100L+3*i : 2L*i,OPEN.plusSeconds(60+i/2),null);
    }
    static Lane lane(HistoryBatch job,int instrument,int depth,boolean corrected) {
        var b=job.references().entries().get(instrument).binding();
        var source=new Source(Provider.KITE,Origin.SYNTHETIC_QUALIFICATION,"synthetic",b,b.canonicalId(),
                b.segment(),b.providerToken(),id(51),b.specVersion(),id(58),LocalDate.of(2026,12,2),
                "synthetic/test","references");
        var events=new ArrayList<Update>();
        var trades=new ArrayList<TradeFlow.Print>();
        int start=b.strike()==null ? 25000 : 300;
        int[] moves={0,1,0,2,-1,0,1,0,0};
        for(int i=0;i<moves.length;i++) {
            int mid=start+moves[i];
            long size=switch(i) { case 1 -> corrected ? 14 : 10; case 2 -> 56; case 3 -> 80; default -> 100; };
            events.add(row(i,levels(mid,i==1 ? 2 : 1,depth,size,true),
                    levels(mid,i==1 ? 2 : 1,depth,100+i,false),10,false));
            if(i==moves.length-1) continue;
            int sign=i%2==0 ? 1 : -1;
            Instant at=OPEN.plusSeconds(60+i).plusMillis(250);
            trades.add(new TradeFlow.Print("t"+i,1+i,at,at.plusMillis(1),BigDecimal.valueOf(mid+sign),10+i,sign));
        }
        return new Lane(source,OPEN,OPEN.plusSeconds(300),depth,true,null,List.of(),events,trades,true);
    }
    static HistoryBatch attach(HistoryBatch job,boolean corrected) {
        var input=new Input(RULES,List.of(lane(job,1,200,corrected),lane(job,8,20,false),
                lane(job,2,5,false),lane(job,3,5,false),lane(job,4,5,false),lane(job,9,5,false)));
        return change(job,x->x.set("tape",JSON.valueToTree(input)));
    }
    static List<Point> replayBook(Lane lane,List<Update> rows) {
        return books(lane,rows,RULES,lane.close(),lane.close());
    }
    @Test void calibratedLiquidityAndCorrectionAreImmutable() {
        var job=PositioningTest.matched();
        var a=replay(attach(job,false)).liquidity();
        var updated=replay(attach(job,true)).liquidity();
        assertEquals(6,a.series().size());
        assertEquals(135,a.comparisons().size());
        assertEquals(a.series().getLast(),updated.series().getLast());
        var x=a.series().getFirst();
        var points=x.points();
        assertNotEquals(points.get(1).flow(),updated.series().getFirst().points().get(1).flow());
        assertEquals(List.of(5,20,200),points.getFirst().views().stream().map(Band::viewDepth).toList());
        assertEquals("SHOCK",points.get(1).recovery().state());
        assertTrue(points.get(1).recovery().rightCensored());
        assertEquals(1,points.get(2).recovery().halfSeconds());
        assertEquals(3,points.get(4).recovery().refillSeconds());
        assertFalse(points.get(4).recovery().rightCensored());
        assertEquals("COUNTER_RESET",points.get(4).intensity().volumeStatus());
        assertEquals(0,points.get(1).intensity().tradeUpdates());
        assertEquals(-4,x.trades().exactCvd());
        assertEquals(8,x.trades().fit().observations());
        assertNotNull(x.trades().fit().lambda());
        assertTrue(x.trades().classified().stream().allMatch(v->v.evaluationOnly()!=null));
        assertEquals(a,replay(attach(job,false)).liquidity());
    }

    @Test void sidesReplacementPrefixesAndQuality() {
        var job=PositioningTest.matched();
        for(int d:List.of(5,20,200)) {
            var lane=lane(job,1,d,false);
            var b=levels(25000,1,d,100,true);
            var a=levels(25000,1,d,100,false);
            var update=row(0,b,null,20,false);
            var duplicate=row(0,b,null,900,false);
            var ask=row(1,null,a,10,false);
            var list=List.of(ask,duplicate,update);
            var one=replayBook(lane,list);
            assertEquals(one,replayBook(lane,list.reversed()));
            assertEquals(update.known(),one.getFirst().known());
            assertEquals(ask.known(),one.getLast().known());
            assertEquals(1,books(lane,list,RULES,ask.at(),duplicate.known()).size());
            assertThrows(IllegalArgumentException.class,()->replayBook(lane,List.of(update,row(0,null,a,10,false))));
            assertEquals("SIDE_MISSING",replayBook(lane,List.of(update,row(1,null,a,10,true))).getLast().status());
            var q=replayBook(lane,List.of(update,ask,row(2,b.subList(0,1),null,0,false),
                    row(3,null,List.of(),10,false),row(4,b,a,10,false),row(6,null,a,10,false)));
            assertTrue(q.get(2).band().snapshot().partial());
            assertEquals("EMPTY_SIDE",q.get(3).status());
            assertNull(q.get(4).flow());
            assertEquals("STALE_OR_SKEW",q.getLast().status());
            for(var bad:List.of(List.of(a.getLast()),List.of(a.getFirst(),a.getFirst()),levels(25000,0,1,10,false),
                    List.of(new Level(1,new BigDecimal("25001.01"),1,1)), levels(0,1,1,10,false))) {
                var invalid=row(0,levels(25000,0,1,10,true),bad,0,false);
                assertFalse(replayBook(lane,List.of(invalid)).getFirst().valid());
            }
            var max=new ArrayList<Level>();
            for(int i=1;i<=d;i++) max.add(new Level(i,BigDecimal.valueOf(25000-i),4294967295L,1));
            var full=replayBook(lane,List.of(row(0,max,a,0,false))).getFirst();
            assertEquals(4294967295L*d,full.band().snapshot().bids().displayed());
            var thin=replayBook(lane,List.of(row(0,levels(25000,1,1,3,true),a,0,false))).getFirst();
            assertNull(thin.extra().bid().fullSweepCost());
            assertEquals(97,thin.band().snapshot().bids().unfilled());
        }
    }

    @Test void unclassifiedTickAndCensoredOutcomes() {
        var l=lane(PositioningTest.matched(),1,5,false);
        var prints=new ArrayList<TradeFlow.Print>();
        for(int i=0;i<4;i++) {
            var at=OPEN.plusSeconds(60).plusMillis(20+i*10);
            prints.add(new TradeFlow.Print("t"+i,i+1,at,at,BigDecimal.valueOf(i==0 ? 25000 : 25001),2,0));
        }
        var lane=new Lane(l.source(),l.open(),l.close(),5,false,null,List.of(),l.synthetic(),prints,true);
        var cut=OPEN.plusSeconds(61);
        var x=TradeFlow.evaluate(lane,replayBook(l,l.synthetic()),RULES,cut,cut,null);
        assertEquals(List.of("UNKNOWN","TICK","ZERO_TICK","ZERO_TICK"),
                x.classified().stream().map(TradeFlow.Classified::method).toList());
        assertEquals(2,x.unknown());
        assertNull(x.exactCvd());
        assertNull(x.classified().getLast().evaluationOnly());
        assertEquals("SINGULAR",TradeFlow.fit(Collections.nCopies(5,new TradeFlow.Bin(OPEN,cut,10,0)),3).status());
    }

    @Test void noFixtureAuthorityLeakage() {
        var job=attach(PositioningTest.matched(),false);
        for(var origin:List.of("DHAN_REFERENCE","HYBRID_REFERENCE","ADMITTED_KITE")) {
            var invalid=change(job,x->nodeAt(x,"/tape/lanes/0/source").put("origin",origin));
            assertThrows(IllegalArgumentException.class,()->replay(invalid));
        }
        assertThrows(IllegalArgumentException.class,()->replay(change(job,x->x.put("view","AS_KNOWN"))));
        assertThrows(IllegalArgumentException.class,()->replay(change(job,
                x->x.set("tape",JSON.valueToTree(new Input(RULES,List.of(lane(job,0,5,false))))))));
        assertNull(replay(PositioningTest.matched()).liquidity());
    }

    @Test void admittedKiteWithIndependentFieldGatesAndNoTransactionPromotion() {
        var job=PositioningTest.matched();
        var b=job.references().entries().get(1).binding();
        var admitted=new ArrayList<CanonicalObservation>();
        for(int i=0;i<3;i++) {
            var at=OPEN.plusSeconds(i);
            var wire=new CanonicalObservation.Wire("KITE_V3",id(900),0,
                    new CanonicalObservation.Delivery("KITE",id(990),i,0,0),
                    184,2,null,null,null,null,null,at.getEpochSecond(),OPEN.getEpochSecond(),null);
            var src=new CanonicalObservation.Source("synthetic",0,i,"test",id(i),"tick",1,b.providerToken(),
                    "offline",null,null,wire);
            var clocks=new CanonicalObservation.Clocks(at,at,OPEN,at,at,at,at,at,at,at,
                    CanonicalObservation.TimestampSource.EXCHANGE_WIRE);
            var q=new CanonicalObservation.Quality(true,CanonicalObservation.Reason.ACCEPTED,true,"references",false,job.market());
            var levels=new CanonicalObservation.Depth(List.of(new CanonicalObservation.Level(BigDecimal.valueOf(99),10+i,1)),
                    List.of(new CanonicalObservation.Level(BigDecimal.valueOf(101),11,1)));
            var tick=new CanonicalObservation.Quote(BigDecimal.valueOf(100),1,11L+i,null,2L,null,null,levels,null,null);
            admitted.add(new CanonicalObservation(1,id(80+i),src,b,clocks,q,tick));
        }
        var source=kite(admitted.getFirst()).getFirst().source();
        var rules=new ArrayList<ProviderPolicy.Rule>();
        for(var group:List.of(Group.BOOK,Group.TRADE)) rules.add(new ProviderPolicy.Rule(b.product(),null,group,
                List.of(new ProviderPolicy.Choice(Provider.KITE,"KITE_V3",Duration.ofSeconds(5),group==Group.BOOK ? 5 : 0))));
        var policy=new ProviderPolicy("synthetic",ProviderPolicy.Mode.KITE_ONLY,"references",source.session(),32,rules);
        var lane=new Lane(source,OPEN,OPEN.plusSeconds(300),5,true,policy,admitted,List.of(),List.of(),false);
        var input=change(job,x->x.set("tape",JSON.valueToTree(new Input(RULES,List.of(lane)))));
        var series=replay(input).liquidity().series().getFirst();
        assertEquals(1,series.points().getLast().flow().best());
        assertNull(series.points().getLast().intensity().volumeChange());
        assertEquals(0,series.points().getLast().intensity().tradeUpdates());
        assertEquals("NO_TRANSACTIONS",series.trades().status());
        assertNull(series.trades().exactCvd());
        var replaced=change(input,x->nodeAt(x,"/tape/lanes/0/admitted/1/source/wire/delivery")
                .put("generation",id(100).toString()));
        assertThrows(IllegalArgumentException.class,()->replay(replaced));
    }

    @Test void randomizedRankShiftOracleAndEarlierPrefixes() {
        var rng=new Random(610);
        for(int i=0;i<200;i++) {
            int n=1+rng.nextInt(20);
            var a=levels(25000,2,n,3+rng.nextInt(80),false);
            var b=levels(25000,2,n,3+rng.nextInt(80),true);
            var c=levels(25000,rng.nextInt(8)+1,n,3+rng.nextInt(80),true);
            var d=levels(25000,rng.nextInt(8)+1,n,3+rng.nextInt(80),false);
            var actual=DisplayedBook.change(b,a,c,d,20);
            for(int j=0;j<n;j++) {
                int buy=c.get(j).price().compareTo(b.get(j).price());
                int sell=d.get(j).price().compareTo(a.get(j).price());
                long expected=(buy>=0 ? c.get(j).units() : 0)-(buy<=0 ? b.get(j).units() : 0)
                        -(sell<=0 ? d.get(j).units() : 0)+(sell>=0 ? a.get(j).units() : 0);
                assertEquals(expected,actual.byRank().get(j).longValueExact());
            }
        }
        var lane=lane(PositioningTest.matched(),1,20,false);
        var rows=lane.synthetic();
        assertEquals(replayBook(lane,rows.subList(0,3)),books(lane,rows,RULES,lane.close(),rows.get(2).known()));
    }
}
