package com.qfae.ingestion.shadow;

import java.time.*;
import java.util.*;
import java.math.BigDecimal;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.ProviderPolicyTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.QuotedChainTest.T;

class AnalyticalReadTest {
    private static Source nativeSource() {
        return new Source(D.provider(),Origin.MBDC_ANALYTICAL,D.capability(),D.target(),D.nativeId(),D.segment(),
                D.token(),D.master(),D.mapping(),D.generation(),D.session(),D.instance(),D.reference());
    }

    @Test void latestNativeExclusionHasNoFictitiousLevelsAndDoesNotRenewPrices() {
        var s=nativeSource();
        var before=new Fact(s,Group.BOOK,new Position(1,0,0),"first",ProviderFields.Clock.EXCHANGE,T,T,T,null,
                Map.of(),5,List.of(new DisplayedBook.Level(1,BigDecimal.TEN,1,1)),
                List.of(new DisplayedBook.Level(1,BigDecimal.valueOf(11),1,1)),true,null);
        var lost=new Fact(s,Group.BOOK,new Position(2,0,0),"second",ProviderFields.Clock.EXCHANGE,T,T,T.plusSeconds(1),
                null,Map.of(),0,List.of(),List.of(),false,"BOOK_WITHDRAWN");
        var policy=policy(Mode.DHAN_ONLY);
        var grants=Map.of(before,new Candidate(before,"SELECTABLE","receipt"));
        var initial=policy.select(B,Group.BOOK,Use.PRIVATE_ANALYSIS,T,T,List.of(lost,before),List.of(),null,grants);
        assertTrue(initial.qualified());
        var missing=policy.select(B,Group.BOOK,Use.PRIVATE_ANALYSIS,T,T.plusSeconds(1),
                List.of(lost,before,lost),List.of(),initial,grants);
        assertNull(missing.selected());
        assertEquals("BOOK_WITHDRAWN",missing.reason());
        assertEquals("WITHDRAW",missing.transition());
        assertThrows(IllegalArgumentException.class,()->new Fact(s,Group.BOOK,lost.position(),"fake",
                ProviderFields.Clock.EXCHANGE,T,T,T,null,Map.of(),0,List.of(),List.of(),true,null));
        assertFalse(ProviderPricing.paired(before,lost));
    }

    @Test void missingBookRequiresAnExplicitMatchingCause() throws Exception {
        var one=JSON.createObjectNode();
        one.putObject("BIDS").put("type","missing").put("presence","WITHDRAWN");
        assertEquals("BOOK_WITHDRAWN",MbdcFields.absence(one,"WITHDRAWAL"));
        assertEquals("UNRESOLVED_BOOK",MbdcFields.absence(one,"FULL"));
        one.putObject("ASKS").put("type","missing").put("presence","ABSENT_BY_MODE");
        assertEquals("UNRESOLVED_BOOK",MbdcFields.absence(one,"WITHDRAWAL"));
    }

    @Test void transportProfileCannotRelaxStreamAuthority(@TempDir Path dir) {
        var t=new ShadowConfiguration.Transport(10,50,65536,10,5,32768,15,1000,true);
        var settings=new ShadowConfiguration.Settings("localhost:1","qfae-shadow",dir,dir,false,1,32,
                Duration.ofHours(1),4294967296L,List.of("marketdata.ticks.normalized"),t);
        var config=ShadowRuntime.configuration(settings,"a");
        assertEquals("exactly_once_v2",config.get("processing.guarantee"));
        assertEquals("none",config.get("consumer.auto.offset.reset"));
        assertEquals("lz4",config.get("producer.compression.type"));
        assertEquals(50,config.get("commit.interval.ms"));
        assertThrows(IllegalArgumentException.class,
                ()->new ShadowConfiguration.Transport(10,50,65536,51,5,32768,15,1000,true));
    }

    @Test void memoCollisionsAndMutationCannotChangeIdentity() {
        var cache=new WireMemo<String>(1,2);
        byte[] original={0,31};
        byte[] collision={1,0};
        assertEquals(Arrays.hashCode(original),Arrays.hashCode(collision));
        cache.remember(original,"origin");
        original[0]=1;
        assertNull(cache.find(original));
        assertNull(cache.find(collision));
        assertEquals("origin",cache.find(new byte[]{0,31}));
        cache.remember(collision,"new");
        assertNull(cache.find(new byte[]{0,31}));
        cache.remember(new byte[4],"too large");
        assertNull(cache.find(new byte[4]));
        assertEquals("new",cache.find(collision));
    }

    @Test void noLabelOrValueLeakageAndNoWithdrawalFallback(@TempDir Path dir) throws Exception {
        var root=B.underlyingId();
        var series=B.canonicalId();
        var limits=new Limits(root,HistoryBatch.View.SYNTHETIC_REPLAY,100000,100,1,3);
        var settings=new HistoryApplication.Settings("localhost:1","qfae.private.history.test",dir,limits,30000,1);
        var query=new AnalyticalRead.Query(settings,series,T,dir.resolve("new.json"));
        var location=new AnalyticalRead.Delivery(settings.output(),0,3,T,T,T);
        var source=JSON.createObjectNode().put("series",series.toString()).put("view",limits.view().name())
                .put("market",T.toString()).put("knowledge",T.toString()).put("disposition","RECONSTRUCTED")
                .put("revision",MASTER.toString()).put("cause",GEN.toString()).put("formula","private-history-v1");
        var data=source.putObject("reconstruction");
        data.putObject("analytics").putArray("evaluationOnly").add("future-return-canary");
        var bar=data.putArray("bars").addObject().put("end",T.toString()).put("expected",1).put("present",1)
                .put("id",GEN.toString()).put("close",345).put("volume",0).put("oi",0);
        bar.set("contract",JSON.valueToTree(B));
        var job=JSON.createObjectNode().put("withdraw",false);
        var hash=digest(bytes(job));
        source.put("digest",hash);
        var head=new AnalyticalRead.Head(hash,bytes(job),bytes(source),location);
        var replay=JSON.readTree(AnalyticalContract.describe(head,query,source));
        assertFalse(replay.toString().contains("future-return-canary"));
        assertFalse(replay.at("/observations/0/evidence/close").isNumber());
        assertFalse(replay.required("predictionInputs").asBoolean());
        source.putObject("authority").put("journal","example");
        var complete=JSON.readTree(AnalyticalContract.describe(head,query,source));
        assertTrue(complete.at("/observations/0/evidence/oi").isIntegralNumber());
        assertEquals(0,complete.at("/observations/0/evidence/oi").intValue());
        source.put("knowledge",T.plusNanos(1).toString());
        assertThrows(IllegalArgumentException.class,()->AnalyticalContract.describe(head,query,source));
        source.put("knowledge",T.toString()).put("disposition","WITHDRAWN").remove("reconstruction");
        job.put("withdraw",true);
        var next=digest(bytes(job));
        source.put("digest",next);
        var empty=JSON.readTree(AnalyticalContract.describe(new AnalyticalRead.Head(next,bytes(job),bytes(source),location),
                query,source));
        assertEquals(0,empty.required("observations").size());
        for(var block:empty.required("sections")) assertEquals("WITHDRAWN",block.required("usage").asText());
    }
}
