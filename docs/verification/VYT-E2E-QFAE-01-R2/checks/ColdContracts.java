package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

/** A separate JVM. Replay duplicate physical captures in reverse order.
 * The original cuts each begin a fresh option IV cohort. */
public final class ColdContracts {
    static void require(boolean ok,String reason) {
        if (!ok) throw new AssertionError(reason);
    }

    public static void main(String[] args) throws Exception {
        var dir=Path.of(args[0]);
        var json=ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules());
        var topics=ShadowTopology.CutTopics.from("qfae-shadow-fixture","replay");
        var manifest=json.readValue(dir.resolve("fixture.json").toFile(),ShadowConfiguration.Deployment.class);
        var worker=new ChainCutAnalytics(new AlignedOptionValuation(new BrentImpliedVolatilitySolver(100,1e-6,.0001,5)),
                LiveIvHistory.DEFAULT,manifest.analytics()==null?ChainCutAnalytics.Policy.defaults():manifest.analytics());
        var inputs=new ArrayList<ChainCut.Capture>();
        for(var node:json.readTree(dir.resolve(topics.work()+".json").toFile())) {
            var c=json.treeToValue(node,ChainCut.Capture.class);
            if(c.route()!=null) inputs.add(c);
        }
        Collections.reverse(inputs);
        var events=new HashMap<UUID,ChainCutAnalytics.Envelope>();
        var contracts=new HashMap<UUID,ContractCutObservation>();
        for(var node:json.readTree(dir.resolve(topics.observations()+".json").toFile())) {
            var parsed=json.treeToValue(node,ChainCutAnalytics.Envelope.class);
            require(events.put(parsed.eventId(),parsed)==null,"duplicate chain");
        }
        for(var node:json.readTree(dir.resolve(topics.contracts()+".json").toFile())) {
            var parsed=json.treeToValue(node,ContractCutObservation.class);
            require(contracts.put(parsed.eventId(),parsed)==null,"duplicate contract");
        }
        require(events.size()==2 && contracts.size()==8,"original population");
        var covered=new HashSet<UUID>();
        var reproduced=new HashSet<UUID>();
        for(var c:inputs) {
            require(c.requiredRoutes().equals(List.of(c.route())),"one authorized shard per expiry");
            var pending=new ChainCutCoordinator.Pending(c.cut(),c.requiredRoutes(),c.expectedContracts(),
                    new TreeMap<>(Map.of(c.route(),c)),false,c.expectedCalls());
            var replay=worker.calculate(pending,c.cut().knowledgeCut().plusSeconds(86400),null,topics.observations());
            var actual=replay.event();
            var observed=Objects.requireNonNull(events.get(actual.eventId()),"chain identity");
            compare(json,actual,observed);
            covered.add(actual.eventId());
            var cohorts=new HashMap<UUID,LiveIvHistory.Comparison>();
            for(var sample:replay.midSamples()) {
                var update=LiveIvHistory.evaluate(LiveIvHistory.DEFAULT,actual.calculationConfigHash(),null,sample,
                        c.cut().carry().rateRef(),actual.eventId(),false);
                cohorts.put(sample.cohort().contract(),update.comparison());
            }
            for(var leg:actual.payload().legs()) {
                var projected=ContractCutObservation.from(actual,c.cut(),leg.contract(),leg,topics.contracts(),null,
                        cohorts.get(leg.contract()));
                compare(json,projected,Objects.requireNonNull(contracts.get(projected.eventId()),"contract identity"));
                reproduced.add(projected.eventId());
            }
        }
        require(covered.equals(events.keySet()) && reproduced.equals(contracts.keySet()),"incomplete reconstruction");
        System.out.println("COLD matched "+inputs.size()+" route captures, 2 chains and 8 contracts including first cohort");
    }

    static void compare(ObjectMapper json,Object actual,Object observed) {
        ObjectNode a=json.valueToTree(actual), b=json.valueToTree(observed);
        // Preserve and compare all input, availability and knowledge coordinates.
        // Recalculation one day later has a different execution instant.
        require(!a.remove("calculatedAt").equals(b.remove("calculatedAt")),"no clock advance");
        if(!a.equals(b)) {
            var keys=new TreeSet<String>();
            a.fields().forEachRemaining(f->{if(!f.getValue().equals(b.get(f.getKey())))keys.add(f.getKey());});
            throw new AssertionError("replay differs "+keys);
        }
    }
}
