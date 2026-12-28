package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import java.nio.file.*;
import java.util.*;

/** Outside the live worker. The captures come from a single committed Kafka partition.
 * Keep first-use order as witnessed there, never assume that exchange time defines delivery order. */
public final class ColdSeries {
    private static void require(boolean ok, String why) {
        if (!ok) throw new AssertionError(why);
    }

    private static void compare(ObjectMapper json,Object rebuilt,JsonNode recorded) throws Exception {
        // Parse both sides as wire JSON so small Java longs use the same JSON number representation.
        ObjectNode a=(ObjectNode)json.readTree(json.writeValueAsBytes(rebuilt)), b=recorded.deepCopy();
        require(!a.remove("calculatedAt").equals(b.remove("calculatedAt")),"execution time unchanged");
        if (!a.equals(b)) {
            var fields=new TreeSet<String>();
            a.fields().forEachRemaining(f->{if(!f.getValue().equals(b.get(f.getKey())))fields.add(f.getKey());});
            throw new AssertionError("replay mismatch "+fields+" "+b.get("eventId"));
        }
    }

    private static Map<UUID,JsonNode> ledger(ObjectMapper json,Path file,int expected) throws Exception {
        var values=new HashMap<UUID,JsonNode>();
        for(String line:Files.readAllLines(file)) {
            var node=json.readTree(line);
            require(values.put(UUID.fromString(node.required("eventId").textValue()),node)==null,"duplicate event");
        }
        require(values.size()==expected,"population "+file);
        return values;
    }

    public static void main(String[] args) throws Exception {
        var state=Path.of(args[0],"state");
        var json=ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules());
        var topics=ShadowTopology.CutTopics.from("qfae-shadow-fixture","replay");
        var worker=new ChainCutAnalytics(new AlignedOptionValuation(new BrentImpliedVolatilitySolver(100,1e-6,.0001,5)),
                LiveIvHistory.DEFAULT,ChainCutAnalytics.Policy.defaults());
        var events=ledger(json,state.resolve("arms.jsonl"),96);
        var contracts=ledger(json,state.resolve(topics.contracts()+".jsonl"),384);
        var lines=Files.readAllLines(state.resolve(topics.work()+".jsonl"));
        require(lines.size()==384,"physical work");
        var restored=new TreeMap<Integer,String>();
        // Reverse the dump and repeat the physical delivery, retaining the original per-partition order.
        for(int i=lines.size()-1;i>=0;i--) {
            restored.put(i,lines.get(i));
            require(restored.putIfAbsent(i,lines.get(i)).equals(lines.get(i)),"changed replay bytes");
        }
        var counts=new HashMap<UUID,Integer>();
        var histories=new HashMap<UUID,LiveIvHistory.State>();
        var previous=new HashMap<String,ChainCutAnalytics.Prior>();
        var comparisons=new TreeMap<String,Integer>();
        var parents=new HashSet<UUID>();
        int starting=0;
        for (var raw:restored.values()) {
            var c=json.readValue(raw,ChainCut.Capture.class);
            if(c.route()==null) {starting++;continue;}
            require(c.requiredRoutes().equals(List.of(c.route())) && c.cut().prefix()!=null,"missing proof");
            if(counts.merge(c.cut().id(),1,Integer::sum)>1) continue;
            var scope=c.cut().scope();
            var pending=new ChainCutCoordinator.Pending(c.cut(),c.requiredRoutes(),c.expectedContracts(),
                    new TreeMap<>(Map.of(c.route(),c)),false,c.expectedCalls());
            var replay=worker.calculate(pending,c.cut().knowledgeCut().plusSeconds(86400),previous.get(scope),topics.observations());
            var actual=replay.event();
            compare(json,actual,Objects.requireNonNull(events.remove(actual.eventId()),"chain identity"));
            require(actual.eligibleForPointInTime(),"missing private authority");
            var cohort=new HashMap<UUID,LiveIvHistory.Comparison>();
            for(var sample:replay.midSamples()) {
                UUID id=sample.cohort().contract();
                var update=LiveIvHistory.evaluate(LiveIvHistory.DEFAULT,actual.calculationConfigHash(),histories.get(id),
                        sample,c.cut().carry().rateRef(),actual.eventId(),false);
                if(update.state()!=null) histories.put(id,update.state());
                var link=update.comparison();
                require(parents.containsAll(link.inputChainEvents()),"future or orphan in IV history");
                comparisons.merge(link.status(),1,Integer::sum);
                cohort.put(id,link);
            }
            for(var leg:actual.payload().legs()) {
                var row=ContractCutObservation.from(actual,c.cut(),leg.contract(),leg,topics.contracts(),null,
                        cohort.get(leg.contract()));
                compare(json,row,Objects.requireNonNull(contracts.remove(row.eventId()),"contract identity"));
            }
            require(replay.next()!=null,"missing next baseline");
            previous.put(scope,replay.next());
            parents.add(actual.eventId());
        }
        require(starting==192 && counts.size()==96 && counts.values().stream().allMatch(n->n==2),"capture multiplicity");
        require(contracts.isEmpty() && events.isEmpty() && histories.size()==8 && previous.size()==2,"incomplete replay");
        System.out.println("COLD 96 chains and 384 contracts, two scopes, eight IV histories "+comparisons);
    }
}
