package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.math.BigDecimal;
import java.lang.management.ManagementFactory;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.ProviderPolicyTest.*;
import static com.qfae.ingestion.shadow.QuotedChainTest.*;
import static com.qfae.ingestion.shadow.SyntheticQualificationTest.*;

/** Separate process. Never boot a connector. Takes only the generated OPS-09 scratch directory. */
public final class ProviderProbe {
    static final ObjectMapper J = ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules())
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    static volatile Object sink;
    interface Step { Object run(int i) throws Exception; }
    static void check(boolean ok) {
        if (!ok) throw new AssertionError("unexpected observation, decision or authority");
    }
    static long gc() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(b -> b.getCollectionCount()).sum();
    }
    static void cost(String label,int count,Step step) throws Exception {
        var threads = ManagementFactory.getPlatformMXBean(com.sun.management.ThreadMXBean.class);
        var os = ManagementFactory.getPlatformMXBean(com.sun.management.OperatingSystemMXBean.class);
        for (int i=0;i<count/2;i++) sink=step.run(i);
        long[] latency = new long[count];
        long id = Thread.currentThread().threadId(), cycles = gc();
        long allocation = threads.getThreadAllocatedBytes(id), cpu = os.getProcessCpuTime(), start = System.nanoTime();
        for (int i=0;i<count;i++) {
            long before=System.nanoTime();
            sink=step.run(i);
            latency[i]=System.nanoTime()-before;
        }
        long elapsed=System.nanoTime()-start;
        double cores=(os.getProcessCpuTime()-cpu)/(double)elapsed;
        long allocated=(threads.getThreadAllocatedBytes(id)-allocation)/count;
        Arrays.sort(latency);
        System.out.printf(Locale.ROOT,"COST\t%s\t%d\t%.2f\t%d\t%d\t%d\t%d\t%d\t%d\t%.3f\t%d\t%d%n",label,
                count,count*1e9/elapsed,latency[count/2-1],latency[count*95/100-1],latency[count*99/100-1],
                latency[count*999/1000-1],latency[count-1],allocated,cores,gc()-cycles,
                ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
    }
    static void profiles(ReferenceSnapshot.Manifest refs) throws Exception {
        for (var mode : Mode.values()) {
            var example=Path.of("docs/verification/VYT-E2E-QFAE-03/profiles/"+mode+".json");
            var tree=J.readTree(example.toFile());
            var p=J.treeToValue(mode==Mode.KITE_ONLY?tree:tree.get("policy"),ProviderPolicy.class);
            check(p.mode()==mode);
            if(mode!=Mode.KITE_ONLY) J.treeToValue(tree,SourceLedger.Plan.class);
            var dated = new ProviderPolicy(p.version(),p.mode(),refs.generation(),p.session(),p.maxInputs(),p.rules());
            dated.validate(refs,mode==Mode.KITE_ONLY || mode==Mode.HYBRID);
            if(mode==Mode.DHAN_ONLY || mode==Mode.REFERENCE_COMPARISON) {
                try { dated.validate(refs,true); throw new AssertionError("unrestricted activation"); }
                catch (IllegalArgumentException expected) { }
            }
            System.out.println("PROFILE "+mode+" accepted, analytical startup limited to authorized Kite");
        }
    }
    public static void main(String[] args) throws Exception {
        Path root=Path.of(args[0]),review=root.resolve("review");
        var fixture=J.readValue(review.resolve("fixture.json").toFile(),ShadowConfiguration.Deployment.class);
        var refs=fixture.references();
        var actual=fixture.analytics().providers();
        actual.validate(refs,true);
        profiles(refs);
        var targets=new TreeMap<Long,CanonicalObservation.Binding>();
        refs.entries().forEach(e -> targets.put(e.binding().providerToken(),e.binding()));
        var all=new ArrayList<CanonicalObservation>();
        for(var o:J.readTree(review.resolve("qfae-shadow-fixture.v1.replay.journal.json").toFile())) {
            var item=J.treeToValue(o.get("observation"),CanonicalObservation.class);
            check(!ProviderFields.kite(item).isEmpty());
            all.add(item);
        }
        var option=all.stream().filter(o -> o.instrument().product()==CanonicalObservation.Product.OPTION
                && ProviderFields.kite(o).stream().anyMatch(f -> f.group()==Group.OI)).findFirst().orElseThrow();
        var c=option.clocks();
        var only=new ProviderPolicy(actual.version(),Mode.KITE_ONLY,actual.reference(),actual.session(),
                actual.maxInputs(),actual.rules().stream().map(r -> new Rule(r.product(),r.contract(),r.group(),
                r.priority().stream().filter(ch -> ch.provider()==Provider.KITE).toList())).toList());
        var kite=ProviderFields.kite(option);
        check(only.frame(option.instrument(),c.marketAt(),c.knownAt(),kite,List.of(),null).unavailable()==null);
        var wires=new ArrayList<JsonNode>();
        for (String name : List.of("fixture.dhan.json","fixture.wide.json"))
            J.readTree(review.resolve(name).toFile()).forEach(wires::add);
        var nativeFacts=new ArrayList<Fact>();
        for (var wire:wires) {
            var parsed=decode(wire);
            check(!parsed.analyticsEligible());
            var terms=wire.path("binding").path("instrument");
            if ("NSE_FNO".equals(parsed.segment()) && !parsed.observations().isEmpty()) {
                // Explicit peer mappings from the synthetic 10A rehearsal, never inferred from price.
                long token=switch(parsed.securityId().intValue()) {
                    case 21 -> 1026;
                    case 31 -> 1282;
                    case 32 -> 1538;
                    default -> throw new AssertionError();
                };
                var link=new Link(parsed.canonical(),parsed.master(),parsed.mapping(),parsed.source(),
                        terms.get("exchange").asText(),parsed.segment(),parsed.securityId(),"ROOT",targets.get(token),
                        parsed.receipt().minusSeconds(1),parsed.receipt().plusSeconds(30),parsed.receipt());
                var facts=ProviderFields.dhan(parsed,wire,link,parsed.known(),actual.reference());
                check(!facts.isEmpty());
                for(var f:facts) check(!actual.select(f.source().target(),f.group(),Use.PRIVATE_ANALYSIS,
                        parsed.receipt(),parsed.known(),facts,List.of(),null).qualified());
                nativeFacts.addAll(facts);
            }
        }
        int excluded=0,decisions=0,fields=0;
        var hybrid=new ArrayList<HybridReference>();
        for(String line:Files.readAllLines(root.resolve("members.tsv"))) {
            String[] values=line.split(" ",3);
            var b=targets.get(Long.parseLong(values[0]));
            if (b==null) { excluded++;continue; }
            var env=J.readTree(values[2]);
            var h=HybridReference.decode(env,b.canonicalId(),b.providerToken(),"dual-1",Instant.parse(values[1]));
            var facts=ProviderFields.hybrid(h,b,refs.generation());
            check(!h.analyticsEligible() && facts.size()==h.groups().size());
            for(var f:facts) {
                check(!f.continuous() && f.source().origin()==Origin.HYBRID_REFERENCE);
                var pick=h.groups().get(f.group().name());
                check(f.source().generation().equals(pick.generation()) && f.receipt().equals(pick.receipt()));
                check(!actual.select(b,f.group(),Use.PRIVATE_ANALYSIS,h.acquired(),h.acquired(),facts,List.of(),null).qualified());
            }
            fields+=facts.size();
            decisions++;
            hybrid.add(h);
        }
        check(decisions==5 && excluded==1 && fields==11 && wires.size()==20 && all.size()==16);
        int transitions=0,replays=0;
        var comparison = new ProviderPolicy("peer-review",Mode.REFERENCE_COMPARISON,refs.generation(),actual.session(),
                128,List.of(new Rule(CanonicalObservation.Product.FUTURE,null,Group.PRICE,List.of(
                new Choice(Provider.DHAN,"CURRENT_REFERENCE",Duration.ofMinutes(2),0),
                new Choice(Provider.KITE,"CURRENT_REFERENCE",Duration.ofMinutes(2),0)))));
        var firstSeen = new HashMap<String,Fact>();
        Decision previous=null;
        for(String line:Files.readAllLines(root.resolve("transitions.tsv"))) {
            var a=line.split("\t",3);
            var env=J.readTree(a[2]);
            var b=targets.get(env.at("/decision/token").longValue());
            var h=HybridReference.decode(env,b.canonicalId(),b.providerToken(),"dual-1",Instant.parse(a[1]));
            var facts=ProviderFields.hybrid(h,b,refs.generation());
            check(!h.analyticsEligible() && facts.stream().noneMatch(Fact::continuous));
            if (h.replay()) {
                check(facts.stream().noneMatch(f -> h.current(f.group().name(),h.acquired())));
                replays++;
            } else if (b.product()==CanonicalObservation.Product.FUTURE) {
                // Retain the first capture clock for the same price delivery. An upstream heartbeat cannot renew it.
                var incoming = facts.stream().filter(f -> f.group()==Group.PRICE).map(f -> {
                    var first=firstSeen.computeIfAbsent(f.delivery(),key -> f);
                    check(f.at().equals(first.at()) && f.source().equals(first.source()) && f.fields().equals(first.fields()));
                    return first;
                }).toList();
                var selected=comparison.select(b,Group.PRICE,Use.REFERENCE,h.acquired(),h.acquired(),
                        incoming,List.of(),previous);
                check(!selected.qualified() && selected.change()==null);
                if ("suspended".equals(a[0])) check(selected.selected()==null);
                if (Set.of("initial","secondary","mixed","denied","withdrawn").contains(a[0])) {
                    check(selected.selected()!=null);
                    check(selected.selected().fact().source().provider()==("secondary".equals(a[0])?Provider.DHAN:Provider.KITE));
                }
                if (Set.of("denied","withdrawn").contains(a[0]))
                    check(facts.stream().noneMatch(f -> f.source().provider()==Provider.DHAN));
                var cold=J.readValue(J.writeValueAsBytes(selected),Decision.class);
                check(selected.equals(comparison.select(b,Group.PRICE,Use.REFERENCE,h.acquired(),h.acquired(),
                        incoming,List.of(),cold)));
                previous=cold;
            }
            transitions++;
        }
        check(transitions>=7 && replays>0);
        System.out.printf("PROVIDER kite=%d dhan=%d nativeGroups=%d hybrid=%d groups=%d excluded=%d transitions=%d replays=%d%n",
                all.size(),wires.size(),nativeFacts.size(),decisions,fields,excluded,transitions,replays);
        if (args.length>2) return;
        cost("Kite-option",5000,i->only.frame(option.instrument(),c.marketAt(),c.knownAt(),ProviderFields.kite(option),List.of(),null));
        cost("Dhan-reference",10000,i->ProviderFields.evidence(decode(wires.get(i%20)),BigDecimal.valueOf(.05),fixture.analytics().display()));
        var issued=qualify(PricingInputs.Selection.CARRY_FORWARD,false);
        cost("synthetic-Dhan-pricing",1000,i-> {
            var result=WORKER.calculate(issued.pending(),T,null,CHAIN);
            check(result.event().eligibleForPointInTime());
            return result;
        });
        cost("hybrid-reference",10000,i->{
            var h=hybrid.get(i%5);
            return ProviderFields.hybrid(h,targets.get(h.token()),refs.generation());
        });
        var both=List.of(fact(D,Group.PRICE,1,1,101),fact(K,Group.PRICE,1,1,99));
        var grants=List.of(ok(D,Group.PRICE),ok(K,Group.PRICE));
        var policy=policy(Mode.HYBRID);
        var prior=policy.select(B,Group.PRICE,Use.PRIVATE_ANALYSIS,T.plusSeconds(1),T.plusSeconds(1),both,grants,null);
        check(prior.firstMinusSecond().intValueExact()==2);
        cost("two-price-selection",10000,i->policy.select(B,Group.PRICE,Use.PRIVATE_ANALYSIS,T.plusSeconds(1),
                T.plusSeconds(1),both,grants,null));
        for (int n:List.of(5,20,200)) {
            var b=SpecialistSessionTest.capture(SpecialistSessionTest.side(true,n)).observation().sides().getFirst().levels();
            var a=SpecialistSessionTest.capture(SpecialistSessionTest.side(false,n)).observation().sides().getFirst().levels();
            cost("bands-"+n,2000,i->DisplayedBook.bands(n,b,a,BigDecimal.ONE,BigDecimal.TEN,100));
        }
        var tests=new FinancialDiagnosticsTest();
        cost("vendor-scenario",1000,i->{ tests.vendorOnlyComparisonRequiresDatedMatchingConvention();return tests; });
        var secondary=List.of(both.getLast());
        cost("transition",10000,i->{
            var d=policy.select(B,Group.PRICE,Use.PRIVATE_ANALYSIS,T.plusSeconds(2),T.plusSeconds(2),secondary,grants,prior);
            check(d.qualified() && d.change()==null && d.transition().equals("SOURCE_RESET"));return d;
        });
        // Price coherent snapshots while independently switching the synthetic comparison source.
        // No continuity or grant flows from this comparison into the valuation.
        cost("transition-with-pricing",1000,i->{
            var d=policy.select(B,Group.PRICE,Use.PRIVATE_ANALYSIS,T.plusSeconds(2),T.plusSeconds(2),secondary,grants,prior);
            var result=WORKER.calculate(issued.pending(),T,null,CHAIN);
            check(d.change()==null && d.qualified() && result.event().eligibleForPointInTime());
            return result;
        });
        var bytes=J.writeValueAsBytes(prior);
        cost("replay",5000,i->{
            var d=policy.select(B,Group.PRICE,Use.PRIVATE_ANALYSIS,T.plusSeconds(1),T.plusSeconds(1),both,grants,
                    J.readValue(bytes,Decision.class));
            check(d.equals(prior));return d;
        });
    }
    static DhanReference decode(JsonNode n) {
        return DhanReference.decode(n,n.get("schema").intValue(),n.at("/binding/canonical").asText(n.get("delivery").asText()));
    }
}
