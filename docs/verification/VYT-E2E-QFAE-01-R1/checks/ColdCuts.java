package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;

/** Separate process, no Streams state. Compare full causal capture against the committed v2 payload. */
public class ColdCuts {
    static void check(boolean value,String label) {
        if (!value) throw new AssertionError(label);
    }
    public static void main(String[] args) throws Exception {
        var dir=Path.of(args[0]);
        var json=ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules());
        var topics=ShadowTopology.CutTopics.from("qfae-shadow-fixture","replay");
        var manifest=json.readValue(dir.resolve("fixture.json").toFile(),ShadowConfiguration.Deployment.class);
        var worker=new ChainCutAnalytics(new AlignedOptionValuation(new BrentImpliedVolatilitySolver(100,1e-6,.0001,5)),
                LiveIvHistory.DEFAULT,manifest.analytics()==null?ChainCutAnalytics.Policy.defaults():manifest.analytics());
        var captures=new TreeMap<String,TreeMap<String,ChainCut.Capture>>();
        for(var node:json.readTree(dir.resolve(topics.work()+".json").toFile())) {
            var c=json.treeToValue(node,ChainCut.Capture.class);
            if(c.route()==null) continue;
            check(captures.computeIfAbsent(c.cut().scope(),x->new TreeMap<>()).putIfAbsent(c.route(),c)==null,"duplicate route");
        }
        var events=new HashMap<UUID,ChainCutAnalytics.Envelope>();
        for(var node:json.readTree(dir.resolve(topics.observations()+".json").toFile())) {
            var c=json.treeToValue(node,ChainCutAnalytics.Envelope.class);
            check(events.putIfAbsent(c.eventId(),c)==null,"duplicate chain");
        }
        int contracts=0;
        for(var group:captures.values()) {
            var x=group.firstEntry().getValue();
            var batch=new ChainCutCoordinator.Pending(x.cut(),x.requiredRoutes(),x.expectedContracts(),group,false,x.expectedCalls());
            var actual=worker.calculate(batch,Instant.now().plusSeconds(86400),null,topics.observations()).event();
            var observed=events.remove(actual.eventId());
            check(observed!=null,"event identity");
            check(actual.revisionId().equals(observed.revisionId()) && actual.formulaVersion().equals(observed.formulaVersion())
                    && actual.calculationConfigHash().equals(observed.calculationConfigHash())
                    && actual.knowledgeCut().equals(observed.knowledgeCut()) && actual.cutoffAt().equals(observed.cutoffAt())
                    && actual.reasons().equals(observed.reasons())
                    && actual.eligibleForPointInTime()==observed.eligibleForPointInTime(),"versioned cut");
            check(json.valueToTree(actual.payload()).equals(json.valueToTree(observed.payload())),"full analytical payload");
            contracts+=actual.expectedContracts().size();
        }
        check(captures.size()==2 && events.isEmpty() && contracts==8,"cut population");
        System.out.println("COLD exact payload, clocks, eligibility, revision and event matches across 2 expiries / 8 contracts");
    }
}
