package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.AutomaticPricingTest.*;
import static com.qfae.ingestion.shadow.PricingInputs.Selection.*;
import static com.qfae.ingestion.shadow.QuotedChainTest.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.JSON;
import static org.junit.jupiter.api.Assertions.*;

import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Enter at the private work topic to exercise the actual revision stores and both projections. */
class PricingRevisionTest {
    private static CanonicalObservation corrected(CanonicalObservation before, int offset, int price,
                                                  java.time.Instant known) {
        var src = before.source();
        var id = new UUID(17,offset);
        var source = new CanonicalObservation.Source(src.topic(),0,offset,src.key(),id,src.eventType(),
                1,src.instrumentToken(),src.instanceId(),src.traceId(),null);
        var clocks = new CanonicalObservation.Clocks(T,T,T,T,known,known,known,known,known,known,
                CanonicalObservation.TimestampSource.EXCHANGE_WIRE);
        var body = new CanonicalObservation.Quote(java.math.BigDecimal.valueOf(price),1,100L,null,10L,
                null,null,null,null,null);
        return new CanonicalObservation(1,id,source,before.instrument(),clocks,before.quality(),body);
    }

    @Test void correctionsRequireCauseAndPredecessorAndWithdrawEveryContract(@TempDir Path state) throws Exception {
        var plan = ShadowFoundationTest.routing(1);
        var names = ShadowTopology.Topics.from("qfae-shadow-cut",plan.epoch());
        var cuts = ShadowTopology.CutTopics.from("qfae-shadow-cut",plan.epoch());
        var coordinator = new ChainCutCoordinator(new AlignedOptionValuation(
                new BrentImpliedVolatilitySolver(100,1e-7,.0001,5)));
        var ref = ShadowFoundationTest.cutReferences(ShadowFoundationTest.EXPIRY.atTime(15,30)
                .atZone(java.time.ZoneId.of("Asia/Kolkata")).toInstant());
        var topology = new ShadowTopology(JSON,ref,plan,names,Clock.fixed(T.plusSeconds(12),ZoneOffset.UTC),
                new SimpleMeterRegistry(),"revision",32,Duration.ofMinutes(1))
                .buildCuts(cuts,coordinator,ShadowFoundationTest.TICKS);
        var config = new Properties();
        config.put("application.id","pricing-revision");
        config.put("bootstrap.servers","unused:9092");
        config.put("state.dir",state.toString());
        try (var driver = new TopologyTestDriver(topology,config,T)) {
            var key = Serdes.String();
            var bytes = Serdes.ByteArray();
            var input = driver.createInputTopic(cuts.work(),key.serializer(),bytes.serializer());
            var chains = driver.createOutputTopic(cuts.observations(),key.deserializer(),bytes.deserializer());
            var contracts = driver.createOutputTopic(cuts.contracts(),key.deserializer(),bytes.deserializer());
            UUID predecessor = null;
            var legs = new HashMap<UUID,UUID>();
            var future = future(7,EXP,T,"kite");
            var sample = synthetic(carry(BSM,.065,.012),List.of(future),Case.TICK_SPREAD);
            var base = sample.captures().get("r");
            var evidence = List.of(sample.cut().carry(),carry(BSM,.055,.012),carry(BSM,.055,.009),
                    carry(EXACT_FUTURE_PROXY,.055,.009),carry(EXACT_FUTURE_PROXY,.055,.009),
                    carry(CARRY_FORWARD,.055,.009),carry(CARRY_FORWARD,.055,.009));
            for (int i=0;i<evidence.size();i++) {
                var knowledge = T.plusSeconds(i);
                boolean withdrawal = i == 6;
                var cause = i == 0 ? null : new ChainCut.RevisionAuthority(predecessor,
                        CutIdentity.hash("synthetic-revision",i),knowledge,withdrawal
                        ? ChainCut.RevisionAction.WITHDRAW : ChainCut.RevisionAction.REPLACE);
                var cut = new ChainCut("grid",SPOT,"NSE","NFO",EXP,T,knowledge,knowledge.plusSeconds(25),"gen",
                        evidence.get(i),List.of(),sample.cut().quantityEvidence(),
                        new CausalPrefix(knowledge,sample.cut().prefix().fences()),cause);
                var updated = i < 4 ? future : corrected(future,8,26005,T.plusSeconds(4));
                var spot = i < 5 ? base.spot() : corrected(base.spot(),9,26001,T.plusSeconds(5));
                var part = withdrawal ? new ChainCut.Capture(cut,null,List.of(),List.of(),List.of(),null,
                        List.of(),List.of(),0,0) : new ChainCut.Capture(cut,"r",List.of("r"),sample.contracts(),
                        base.options(),spot,List.of(updated),List.of(),10,3);
                for (int retry=0;retry<2;retry++) input.pipeInput(cut.scope(),JSON.writeValueAsBytes(part),knowledge);
                var event = JSON.readValue(chains.readValue(),ChainCutAnalytics.Envelope.class);
                assertTrue(chains.isEmpty());
                assertEquals(predecessor,event.supersedesEventId());
                assertEquals(cause,event.revisionAuthority());
                assertEquals(!withdrawal,event.eligibleForPointInTime());
                assertEquals(T,event.cutoffAt());
                assertEquals(knowledge,event.knowledgeCut());
                if (i == 4) {
                    var pricing = event.payload().legs().getFirst().pricing();
                    assertEquals(updated.id(),pricing.context().observationId());
                    assertEquals(future.instrument().canonicalId(),pricing.context().instrumentId());
                    assertEquals(26005,pricing.forward());
                }
                if (i == 5) assertEquals(26001,event.payload().legs().getFirst().pricing().spot());
                if (i > 0 && !withdrawal) assertTrue(event.payload().attributions().isEmpty());
                for (int j=0;j<6;j++) {
                    var leg = JSON.readValue(contracts.readValue(),ContractCutObservation.class);
                    assertEquals(event.eventId(),leg.chainEventId());
                    assertEquals(legs.put(leg.contractId(),leg.eventId()),leg.supersedesContractEventId());
                    assertEquals(!withdrawal,leg.eligibleForPointInTime());
                }
                assertTrue(contracts.isEmpty());
                predecessor = event.eventId();
            }
        }
    }
}
