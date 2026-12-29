package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.service.DatedCarry.*;
import com.qfae.pricing.model.PricingModelType;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static com.qfae.ingestion.shadow.HistoryBatch.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static org.junit.jupiter.api.Assertions.*;

/** Synthetic capture generator. No provider endpoints or operational instrument IDs. */
class HistoryTest {
    static final Instant T=Instant.parse("2026-12-01T03:45:00Z");
    static UUID id(long i) { return new UUID(42,i); }
    static ObjectNode node() { return JSON.createObjectNode(); }
    static ObjectNode page(int index,int size,List<? extends JsonNode> items) {
        var p=node().put("page",index).put("size",size).put("totalPages",(items.size()+size-1)/size)
                .put("totalElements",items.size());
        p.putArray("items").addAll(items.subList(index*size,Math.min(items.size(),(index+1)*size)));
        return p;
    }
    static Curve curve(Kind kind,double rate) {
        return new Curve(kind,kind+"-fixture","INR",com.qfae.pricing.service.DatedCarry.Quote.CONTINUOUS,T,T.plusSeconds(86400*180L),T,T,
                List.of(new Knot(T.plusSeconds(86400*180L),rate)),Tenor.ABSOLUTE);
    }
    static HistoryBatch example(int days,int strikes,int expiries,int rev,String predecessor,int seed) {
        return example(days,strikes,expiries,rev,predecessor,seed,false);
    }
    static HistoryBatch example(int days,int strikes,int expiries,int rev,String predecessor,int seed,boolean wide) {
        var entries=new ArrayList<ReferenceSnapshot.Entry>();
        var sessions=new ArrayList<ReferenceSnapshot.Session>();
        var constituents=new ArrayList<JsonNode>();
        var slices=new ArrayList<Slice>();
        long n=0;
        var market=T.plusSeconds((days-1)*86400L+300);
        var known=market.plusSeconds(3600+rev);
        var random=new Random(seed);
        for(int i=0;i<=expiries*(1+2*strikes);i++) {
            int block=1+2*strikes;
            int leg=(i-1)%block, month=(i-1)/block;
            Product product=i==0 ? Product.SPOT : leg==0 ? Product.FUTURE : Product.OPTION;
            Instant expiry=i==0 ? null : market.plusSeconds(month*86400L*21);
            var strike=product==Product.OPTION ? BigDecimal.valueOf(25000+((leg-1)/2-strikes/2)*(leg>4?75:50)) : null;
            var side=strike==null ? null : leg%2==1 ? Side.CE : Side.PE;
            var b=new Binding(id(i),id(0),"kite",i+1L,"NSE",i==0?"INDICES":"NFO","SYN-"+i,product,
                    i==0 ? null : expiry.atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate(),strike,side,
                    new BigDecimal("0.05"),i==0?null:65,"terms");
            entries.add(new ReferenceSnapshot.Entry(b,T,null,T,expiry));
            for(int day=0;day<days;day++) {
                var opening=T.plusSeconds(day*86400L);
                var closing=opening.plusSeconds(300);
                if(i<=1) sessions.add(new ReferenceSnapshot.Session("NSE",b.segment(),opening,closing,T));
                var pin=new FixedHistoryEvidence.Pin(b,id(500),"references","calendar","minute",opening,closing,T);
                var constituent=node().put("id",++n).put("instrumentToken",b.providerToken())
                        .put("canonicalInstrumentId",b.canonicalId().toString()).put("timeframe","1m")
                        .put("tradingDate",opening.atZone(ZoneOffset.UTC).toLocalDate().toString())
                        .put("availabilityStatus","AVAILABLE").put("sourceJobId",id(401).toString()).put("recordCount",5);
                constituents.add(constituent);
                var rows=new ArrayList<ObjectNode>();
                var proofs=new ArrayList<Proof>();
                for(int z=0;z<5;z++) {
                    var start=opening.plusSeconds(60L*z);
                    var end=start.plusSeconds(60);
                    int index=day*5+z;
                    int correction=rev>0 && day==1 && z==4 ? 3 : 0;
                    int spot=seed<0 ? 25000 : 25000+day*5+z*2+random.nextInt(9)-4;
                    if(seed==0) spot=25000+day*5+z*2;
                    int close=i==0 ? spot+correction : product==Product.FUTURE ? spot+15+month*45+z :
                            110+month*120+z+(int)((spot-strike.intValue())*(side==Side.CE?.5:-.5));
                    if(wide && product==Product.OPTION) close=Math.max(30,close);
                    int open=seed<0 ? close : close+random.nextInt(13)-6;
                    int spread=seed<0 ? 0 : 3+random.nextInt(10);
                    var row=node().put("bucketStartTime",start.toString()).put("bucketEndTime",end.toString())
                            .put("open",open).put("high",Math.max(open,close)+spread).put("low",Math.min(open,close)-spread)
                            .put("close",close).put("volume",100+z*3).put("provider","KITE").put("timeframe","1m");
                    if(i!=0) row.put("openInterest",1000+10*i+index*(i%4-2)+correction);
                    rows.add(row);
                    var record=id(10000L+1000L*i+index+100000L*correction);
                    var archive=row.deepCopy().put("schemaVersion",2).put("recordId",record.toString())
                            .put("sourceJobId",id(401).toString()).put("sourceChunkId",id(402).toString())
                            .put("archiveSequence",1+correction).put("sourceSystem","S1-HISTORICAL-BACKFILL")
                            .put("canonicalInstrumentId",b.canonicalId().toString()).put("providerInstrumentToken",b.providerToken())
                            .put("exchange",b.exchange()).put("segment",b.segment()).put("tradingSymbol",b.symbol())
                            .put("interval","minute").put("ingestedAt",end.plusSeconds(2).toString())
                            .put("knownAt",end.plusSeconds(1).toString());
                    archive.remove("timeframe");
                    var d=node().put("coverage","COMPLETE_LOCAL").put("alignment","FULL").put("availability","AVAILABLE")
                            .put("evidenceAt",end.plusSeconds(2).toString());
                    d.putArray("evidence").add(record.toString());
                    var candle=row.deepCopy().put("instrumentToken",b.providerToken()).put("timeFrame","ONE_MINUTE")
                            .put("isClosed",true).put("isSynthetic",false).put("tickCount",5)
                            .put("generatedAt",end.plusSeconds(2).toString());
                    candle.remove(List.of("timeframe","provider"));
                    d.set("eligibleCandle",candle);
                    proofs.add(new Proof(archive,"LOCAL_INVENTORY_V1",known.minusSeconds(5),known.minusSeconds(4),d));
                }
                var pages=new ArrayList<Capture>();
                for(int part=0;part<2;part++) {
                    var response=node().put("resolvedSnapshotId",91+rev).put("truncated",false);
                    response.set("page",page(part,3,rows));
                    pages.add(new Capture(id(300+rev),b.canonicalId(),"UNVERIFIED_V1",known.minusSeconds(3),response,
                            proofs.subList(part*3,Math.min(part*3+3,5))));
                }
                slices.add(new Slice(n,91+rev,pin,"feed",Volume.INTERVAL,pages));
            }
        }
        var revision=node().put("id",id(300+rev).toString()).put("researchDatasetId",id(3010).toString())
                .put("revisionNumber",1+rev).put("datasetSchemaVersion",1).put("status","PUBLISHED")
                .put("completenessStatus","COMPLETE").put("coveredFrom",T.toString()).put("coveredTo",market.toString())
                .put("publishedAt",known.minusSeconds(10).toString()).put("createdAt",known.minusSeconds(12).toString())
                .put("producedByJobId",id(401).toString());
        revision.put("outputContentHash",contentHash(revision,constituents));
        var quality=node().put("revisionId",id(300+rev).toString()).put("totalConstituents",n)
                .put("completenessStatus","COMPLETE");
        quality.putObject("countsByAvailabilityStatus").put("AVAILABLE",n);
        var policy=new Policy(List.of("ONE_MINUTE","THREE_MINUTE","ONE_DAY"),100,Map.of("ONE_DAY",246d),
                "synthetic-sessions",curve(Kind.RATE,.061),curve(Kind.DIVIDEND,.014),"INR",
                List.of(new ChainCut.QuantityEvidence("kite","terms","synthetic-size",ChainCut.QuantityUnit.CONTRACTS,
                        T,known,T)),"ONE_DAY",PricingModelType.BLACK_SCHOLES_MERTON,120,1e-8,.0001,8,.1,null);
        return new HistoryBatch(id(100),View.SYNTHETIC_REPLAY,id(600+rev),predecessor,known.minusSeconds(1),known,
                market,known,revision,quality,List.of(page(0,constituents.size(),constituents)),
                new ReferenceSnapshot.Manifest("references",entries,sessions),slices,List.of(),policy,false,null,null,null,null,null,null,null,null);
    }
    static HistoryAnalytics.Reconstruction replay(HistoryBatch job) {
        var index=job.validate(id(0),10000);
        var reference=new ReferenceSnapshot(job.references());
        return HistoryAnalytics.rebuild(job,job.slices().stream()
                .map(x->job.readSlice(x,index.get(x.constituent()),reference)).toList());
    }
    static HistoryBatch batch() { return example(4,1,1,0,null,0); }
    static HistoryBatch change(HistoryBatch j,java.util.function.Consumer<ObjectNode> f) {
        var tree=parse(bytes(j),ObjectNode.class);
        f.accept(tree);
        return parse(bytes(tree),HistoryBatch.class);
    }

    static ObjectNode nodeAt(ObjectNode x,String pointer) { return (ObjectNode)x.at(pointer); }
    static final String PAGE="/slices/0/pages/0/";
    @Test void closedWindowsPricingReorderingAndExpiry() {
        var job=batch();
        var x=replay(job);
        assertEquals(16*8,x.bars().size());
        assertEquals(4,x.chains().size());
        assertEquals(1,x.chains().getFirst().parity().size());
        assertNotNull(x.chains().getFirst().options().getFirst().inversionCheck().greeks());
        assertEquals(2,x.chains().getFirst().evaluationOnly().size());
        assertEquals("EXPIRED",x.chains().getLast().status());
        var daily=x.windows().stream().filter(w->w.frame().equals("ONE_DAY")).findFirst().orElseThrow();
        assertEquals(3,daily.decomposition().size());
        assertNotNull(daily.yangZhang());
        for(var split:daily.decomposition())
            assertEquals(split.closeSquare(),split.cross()+split.overnightSquare()+split.intradaySquare(),1e-16);
        var bar=x.bars().stream().filter(b->b.frame().equals("ONE_DAY") && b.contract().product()==Product.FUTURE)
                .skip(1).findFirst().orElseThrow();
        assertEquals(530L,bar.volume());
        assertEquals(1001L,bar.oi());
        assertEquals(-5L,bar.oiChange());
        assertArrayEquals(bytes(x),bytes(replay(change(job,v->{
            var slices=(com.fasterxml.jackson.databind.node.ArrayNode)v.get("slices");
            slices.add(slices.remove(0));
        }))));
        var fixed=replay(change(job,v->nodeAt(v,"/policy").put("model","BLACK_76")));
        assertEquals(PricingModelType.BLACK_76,fixed.chains().getFirst().options().getFirst().input().model());
        assertEquals(0,new BigDecimal("19").compareTo(fixed.chains().getFirst().basis()));
    }

    @Test void rejectMovingPagesIncompleteQualityBadTermsOrImpossibleBars() {
        for(var ptr:List.of("snapshot","duplicate","row","time","pin","truncated","coverage","hash","conflict","revision")) {
            assertThrows(IllegalArgumentException.class,()->replay(change(batch(),v->{
                switch(ptr) {
                    case "snapshot" -> nodeAt(v,PAGE+"response").put("resolvedSnapshotId",0);
                    case "duplicate" -> nodeAt(v,"/slices/0/pages/1/response/page").put("page",0);
                    case "row" -> nodeAt(v,PAGE+"proofs/0/archive").put("low",30000);
                    case "time" -> v.put("knowledge",T.toString());
                    case "pin" -> nodeAt(v,"/slices/0/pin/contract").put("providerToken",33);
                    case "truncated" -> nodeAt(v,PAGE+"response").put("truncated",true);
                    case "coverage" -> nodeAt(v,"/quality").put("completenessStatus","PARTIAL");
                    case "hash" -> nodeAt(v,"/revision").put("outputContentHash","other");
                    case "conflict" -> nodeAt(v,PAGE+"proofs/1/archive").put("recordId",id(10000).toString());
                    case "revision" -> nodeAt(v,PAGE.substring(0,PAGE.length()-1)).put("revisionId",id(7).toString());
                }
            })),ptr);
        }
    }

    @Test void missingAuthorityCounterResetAndConstantMarket() {
        for(String which:List.of("known","synthetic","authority")) {
            var r=replay(change(batch(),v->{
                var proof=nodeAt(v,PAGE+"proofs/1");
                if(which.equals("known")) nodeAt(proof,"/archive").remove("knownAt");
                else if(which.equals("synthetic")) {
                    nodeAt(proof,"/decision").remove("eligibleCandle");
                } else proof.put("scope","UNVERIFIED_V1");
            }));
            assertNull(r.bars().get(1).close());
            assertNull(r.bars().get(2).previousClose());
            assertNull(r.windows().getFirst().realizedVariance());
            assertNull(r.chains().getFirst().spot()==null ? null : r.chains().getFirst().carryForward());
        }
        var data=example(5,0,0,0,null,-1);
        var result=replay(data);
        var w=result.windows().getLast();
        assertEquals(0,w.realizedVariance());
        assertEquals(0,w.yangZhang().variance());
        assertNull(result.windows().get(1).periods());
        var reset=replay(change(data,v->{
            nodeAt(v,"/slices/0").put("volume","SESSION_COUNTER");
            for(var p:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
                nodeAt(v,PAGE+p).put("volume",0);
        }));
        assertEquals("RESET_OR_GAP",reset.bars().get(1).volumeStatus());
        assertNull(reset.bars().get(1).volume());
        assertEquals(106,reset.bars().get(2).volume());
    }

    @Test void matchesCanonicalStreamingAtSameCut() {
        var job=example(4,0,0,0,null,81);
        var result=replay(job);
        var bars=result.bars().stream().filter(b->b.frame().equals("ONE_DAY")).toList();
        var stream=new ArrayList<CanonicalObservation>();
        var expected=new ArrayList<com.qfae.volatility.realized.PointInTimeVolatility.Slot>();
        for(var b:bars) {
            expected.add(new com.qfae.volatility.realized.PointInTimeVolatility.Slot(b.start(),b.end(),b.session().toString()));
            stream.add(new CanonicalObservation(1,b.id(),null,b.contract(),new Clocks(b.end(),null,null,null,null,null,
                    null,null,null,job.knowledge(),null),new Quality(true,Reason.ACCEPTED,true,"references",false),
                    new Candle(b.start(),b.end(),b.frame(),b.open(),b.high(),b.low(),b.close(),b.volume(),b.oi(),
                            1,true,false,job.knowledge())));
        }
        var req=new com.qfae.volatility.realized.PointInTimeVolatility.Request(id(0),"kite","references",
                job.revisionId().toString(),bars.getFirst().id().toString(),"ONE_DAY",
                com.qfae.volatility.realized.PointInTimeVolatility.Basis.SUCCESSIVE_TRADING_SESSIONS,
                job.market(),job.knowledge(),1,expected);
        var live=new com.qfae.volatility.realized.PointInTimeVolatility().calculate(req,stream.reversed());
        var history=result.windows().getLast();
        assertEquals(live.revisions(),history.members());
        assertEquals(live.status().name(),history.status());
        assertEquals(live.coverage().matchedBars(),history.members().size());
        assertEquals(live.closeToClose().annualVariance(),history.closeToClose().variance());
        assertEquals(live.yangZhang().annualVariance(),history.yangZhang().variance());
    }

    @Test void relativeSeriesRemainSeparateAndRemappingRequiresIndependentEvidence() {
        for(var label:List.of("ATM-1","ATM","ATM+1")) for(var frequency:List.of("WEEK","MONTH")) {
            var job=batch();
            var q=new RollingEvidence.Request("series","13","NFO","OPTIDX",frequency,1,label,Side.CE,1,T,T.plusSeconds(120),2,2);
            var rows=new ArrayList<JsonNode>();
            var ref=new ArrayList<>(job.references().entries());
            for(int i=0;i<2;i++) {
                int strike=25000+50*i;
                rows.add(node().put("schemaVersion",1).put("sourceProvider","DHAN").put("recordId","event"+i)
                        .put("datasetCategory","ATM_RELATIVE_ROLLING_OPTION").put("underlyingSecurityId","13")
                        .put("exchangeSegment","NFO").put("rollingSeriesId","series").put("instrumentType","OPTIDX")
                        .put("expiryFlag",frequency).put("expiryCode",1).put("strikeLabel",label).put("optionType","CE")
                        .put("intervalMinutes",1).put("observationTime",T.plusSeconds(60L*i).toString())
                        .put("ingestedAt",T.plusSeconds(130).toString()).put("actualStrike",strike)
                        .put("sourceJobId","fixture").put("sourceChunkId","chunk").put("impliedVolatility",15));
                Instant expiry=T.plusSeconds(86400L*(7+i));
                var b=new Binding(id(80+i),id(0),"dhan",80+i,"NSE","NFO","SYNTH"+i,Product.OPTION,
                        expiry.atZone(ZoneOffset.UTC).toLocalDate(),BigDecimal.valueOf(strike),Side.CE,
                        BigDecimal.ONE,65,"version");
                ref.add(new ReferenceSnapshot.Entry(b,T,null,T,expiry));
            }
            var raw=node().put("resolvedSnapshotId",42).put("truncated",false);
            raw.set("page",page(0,2,rows));
            var links=new TreeMap<String,RollingEvidence.Mapping>();
            for(var row:RollingEvidence.page(q,0,raw,job.approved()).observations()) {
                var entry=ref.get(ref.size()-2+links.size());
                links.put(row.recordId(),new RollingEvidence.Mapping(id(8),"references","mapping",row.digest(),
                        "13","OPTIDX",entry.binding(),T,job.market(),T));
            }
            var group=new Rolling(q,job.approved(),List.of(raw),links);
            var enriched=change(job,v->{
                nodeAt(v,"/references").set("entries",JSON.valueToTree(ref));
                v.set("rolling",JSON.valueToTree(List.of(group)));
            });
            var result=replay(enriched);
            assertEquals("ROLL_OR_REMAP",result.relative().getLast().state());
            assertFalse(result.relative().getLast().row().analyticsEligible());
            assertEquals(replay(job).bars(),result.bars());
            assertEquals("UNMAPPED",replay(change(enriched,v->nodeAt(v,"/rolling/0/mappings")
                    .remove("event1"))).relative().getLast().state());
        }
    }

    @Test void specialSessionLengthsAndVersionBreaks() {
        var job=change(batch(),v->{
            var array=nodeAt(v,"/policy").putArray("frames");
            List.of("ONE_MINUTE","THREE_MINUTE","FIVE_MINUTE","TEN_MINUTE","FIFTEEN_MINUTE","THIRTY_MINUTE",
                    "ONE_HOUR","ONE_DAY").forEach(array::add);
            nodeAt(v,"/slices/2").put("feedGeneration","reset");
        });
        var replay=replay(job);
        assertEquals(8,replay.bars().stream().map(HistoryAnalytics.Bucket::frame).distinct().count());
        assertTrue(replay.bars().stream().filter(b->b.frame().equals("ONE_HOUR"))
                .allMatch(b->b.expected()==5 && b.present()==5));
        assertNull(replay.windows().stream().filter(w->w.frame().equals("ONE_DAY")).findFirst().orElseThrow().yangZhang());
        var gap=change(job,v->{
            var s=(com.fasterxml.jackson.databind.node.ArrayNode)v.at("/references/sessions");
            s.add(node().put("exchange","NSE").put("segment","INDICES").put("from",T.plusSeconds(900).toString())
                    .put("to",T.plusSeconds(1200).toString()).put("knownAt",T.toString()));
        });
        assertThrows(IllegalArgumentException.class,()->replay(gap));
    }
}
