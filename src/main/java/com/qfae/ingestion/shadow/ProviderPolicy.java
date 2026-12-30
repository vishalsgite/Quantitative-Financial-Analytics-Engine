package com.qfae.ingestion.shadow;

import com.qfae.ingestion.shadow.CanonicalObservation.Binding;
import com.qfae.ingestion.shadow.CanonicalObservation.Product;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;

import static com.qfae.ingestion.shadow.ExchangeSessionCalendar.MARKET_ZONE;
import static com.qfae.ingestion.shadow.ProviderFields.*;

/**
 * A bounded point-in-time query over retained observations. No mutable "current" provider cache.
 * The installed policy can only narrow the authority of a source.
 */
record ProviderPolicy(String version, Mode mode, String reference, LocalDate session, int maxInputs,
                      List<Rule> rules) {
    enum Mode { KITE_ONLY, DHAN_ONLY, HYBRID, REFERENCE_COMPARISON }
    enum Use { PRIVATE_ANALYSIS, REFERENCE }
    enum Status { QUALIFIED, UNAVAILABLE, DENIED_806, REVOKED, DISCONNECTED, UNPROVEN }

    record Choice(Provider provider, String capability, Duration fresh, int depth) {
        Choice {
            require(provider != null && named(capability) && fresh != null && fresh.isPositive()
                    && fresh.compareTo(Duration.ofDays(1)) <= 0
                    && (depth == 0 || depth == 5 || provider == Provider.DHAN && (depth == 20 || depth == 200)));
        }
    }
    record Rule(Product product, UUID contract, Group group, List<Choice> priority) {
        Rule {
            priority = List.copyOf(priority);
            require(product != null && group != null && !priority.isEmpty() && priority.size() <= 16
                    && priority.stream().allMatch(p -> (group == Group.BOOK) == (p.depth > 0))
                    && priority.stream().map(c -> List.of(c.provider,c.capability,c.depth)).distinct().count() == priority.size());
        }
    }
    ProviderPolicy {
        rules = List.copyOf(rules);
        require(named(version) && named(reference) && mode != null && session != null
                && maxInputs > 0 && maxInputs <= 65536 && !rules.isEmpty() && rules.size() <= 4096);
        var seen = new HashSet<List<?>>();
        for (Rule r : rules) {
            require(seen.add(Arrays.asList(r.product,r.contract,r.group)));
            for (var c : r.priority)
                require(mode != Mode.KITE_ONLY || c.provider == Provider.KITE);
            for (var c : r.priority)
                require(mode != Mode.DHAN_ONLY || c.provider == Provider.DHAN);
        }
    }

    /** Test issuer only. There is no such grant on either current MBDC Dhan topic. */
    record Attestation(String id, Source source, Group group, String policyVersion, Status status,
                       Instant from, Instant until, Instant known, String clearsDenial) {
        Attestation {
            require(named(id) && source != null && group != null && named(policyVersion) && status != null
                    && from != null && until != null && until.isAfter(from) && known != null
                    && source.origin() == Origin.SYNTHETIC_QUALIFICATION);
        }
    }
    record Candidate(Fact fact, String reason, String grant) {}
    record Decision(String id, String query, Fact lastAccepted, String policy, Mode mode, Use use, Binding target, Group group,
                    Instant marketCut, Instant knowledgeCut, Candidate selected, List<Candidate> reviewed,
                    String previous, Source previousSource, String transition, BigDecimal change,
                    BigDecimal firstMinusSecond, String reason) {
        boolean qualified() {
            return use == Use.PRIVATE_ANALYSIS && selected != null;
        }
    }

    private static boolean named(String s) { return s != null && !s.isBlank(); }
    private static void require(boolean ok) {
        if (!ok) throw new IllegalArgumentException("Invalid provider policy, input or predecessor");
    }

    Rule rule(Binding b, Group group) {
        Rule fallback = null;
        for (var r : rules) {
            if (r.group != group || r.product != b.product()) continue;
            if (b.canonicalId().equals(r.contract)) return r;
            if (r.contract == null) fallback = r;
        }
        return fallback;
    }

    void validate(ReferenceSnapshot.Manifest manifest, boolean cuts) {
        require(reference.equals(manifest.generation()));
        if (cuts) require(mode == Mode.KITE_ONLY || mode == Mode.HYBRID);
        for (var r : rules) require(manifest.entries().stream().map(ReferenceSnapshot.Entry::binding)
                .anyMatch(b -> b.product() == r.product && (r.contract == null || r.contract.equals(b.canonicalId()))));
        for (var entry : manifest.entries()) {
            var b = entry.binding();
            if (!cuts) continue;
            require("kite".equals(b.provider()));
            for (var g : required(b.product())) {
                var r = rule(b,g);
                require(r != null && r.priority.stream().anyMatch(c -> c.provider == Provider.KITE
                        && c.capability.equals("KITE_V3")));
            }
        }
    }

    private static List<Group> required(Product product) {
        return switch (product) {
            case SPOT -> List.of(Group.PRICE);
            case OPTION -> List.of(Group.PRICE,Group.OI,Group.VOLUME,Group.BOOK);
            case FUTURE -> List.of(Group.PRICE,Group.TRADE);
        };
    }

    /** Applied only after canonical admission, in addition to existing cut, clock and model checks. */
    String reject(CanonicalObservation o, ChainCut cut) {
        return o == null ? "MISSING_CONTEXT" : admitted(o,cut).unavailable();
    }

    Frame admitted(CanonicalObservation o, ChainCut cut) {
        return frame(o.instrument(),cut.marketCut(),cut.knowledgeCut(),ProviderFields.kite(o),List.of(),null);
    }

    /** Cross-source fields stay separate. Only coherent price and premium books may enter one inversion. */
    record Frame(String id, Binding target, Map<Group,Decision> decisions, String unavailable) {
        Fact selected(Group group) {
            var d = decisions.get(group);
            return d == null || !d.qualified() ? null : d.selected.fact;
        }
    }
    Frame frame(Binding b, Instant market, Instant knowledge, List<Fact> inputs, List<Attestation> grants, Frame prior) {
        var decisions = new EnumMap<Group,Decision>(Group.class);
        String reason = null;
        for (var g : required(b.product())) {
            var d = select(b,g,Use.PRIVATE_ANALYSIS,market,knowledge,inputs,grants,
                    prior == null ? null : prior.decisions.get(g));
            decisions.put(g,d);
            if (!d.qualified() && reason == null) reason = g + "_" + d.reason();
        }
        if (reason == null) {
            var price = decisions.get(Group.PRICE).selected.fact;
            for (var item : decisions.values()) {
                var f = item.selected.fact;
                if (f.source().origin() != price.source().origin()) reason = "MIXED_AUTHORITY";
                if (f.source().provider() == price.source().provider()
                        && (!f.source().generation().equals(price.source().generation())
                        || !f.source().master().equals(price.source().master())
                        || !f.source().nativeId().equals(price.source().nativeId())
                        || !f.source().mapping().equals(price.source().mapping()))) reason = "MIXED_MAPPING";
                if ((f.group() == Group.BOOK || f.group() == Group.TRADE)
                        && (!price.source().equals(f.source()) || !price.delivery().equals(f.delivery())
                            || !price.position().equals(f.position()))) reason = "INCOHERENT_PRICE_GROUP";
            }
        }
        String id = CutIdentity.hash("provider-frame-v1",decisions.values().stream().map(Decision::id).toList(),reason);
        return new Frame(id,b,Map.copyOf(decisions),reason);
    }

    Decision select(Binding target, Group group, Use use, Instant market, Instant knowledge,
                    List<Fact> inputs, List<Attestation> grants, Decision prior) {
        return select(target,group,use,market,knowledge,inputs,grants,prior,Map.of());
    }

    Decision select(Binding target, Group group, Use use, Instant market, Instant knowledge,
                    List<Fact> inputs, List<Attestation> grants, Decision prior,Map<Fact,Candidate> certified) {
        require(target != null && group != null && use != null && market != null && knowledge != null
                && !knowledge.isBefore(market) && inputs.size() <= maxInputs && grants.size() <= maxInputs);
        require(prior == null || prior.target.canonicalId().equals(target.canonicalId()) && prior.group == group
                && prior.use == use && !prior.marketCut.isAfter(market) && !prior.knowledgeCut.isAfter(knowledge));
        var r = rule(target,group);
        var old = prior == null || prior.selected == null ? null : prior.selected.fact;
        var reviewed = new ArrayList<Candidate>();
        var allowed = new ArrayList<Candidate>();
        var delayed = new ArrayList<Candidate>();
        if (r != null) for (var choice : r.priority) {
            var candidate = evaluate(target,group,choice,use,market,knowledge,inputs,grants,certified,prior,delayed);
            reviewed.add(candidate);
            if ("SELECTABLE".equals(candidate.reason)) allowed.add(candidate);
        }
        Candidate selected = allowed.isEmpty() ? null : allowed.getFirst();
        String reason = r == null ? "NO_RULE" : selected == null
                ? reviewed.stream().map(Candidate::reason).filter(v -> !v.equals("MISSING")).findFirst().orElse("MISSING")
                : selected == reviewed.getFirst() ? "PREFERRED" : "FALLBACK";
        reviewed.addAll(delayed);
        var query = CutIdentity.hash("provider-input-v1",this,target,group,use,market,knowledge,reviewed,reason);
        if (prior != null && query.equals(prior.query)) return prior;
        var high = prior == null ? null : prior.lastAccepted;
        var next = selected == null ? null : selected.fact;
        BigDecimal change = null;
        String transition;
        if (next == null) transition = old == null ? "UNAVAILABLE" : "WITHDRAW";
        else if (high != null && high.source().equals(next.source()) && !high.equals(next)
                && (next.at().isBefore(high.at()) || next.position().compareTo(high.position()) <= 0
                    && !(high.equals(old) && delayedPrice(next,high)))) {
            transition = "WITHDRAW";
            reason = "CLOCK_OR_POSITION_REGRESSION";
            selected = null;
        }
        else if (old == null) transition = prior == null ? "INITIAL" : "RECOVERED";
        else if (!old.source().equals(next.source()) || !prior.policy.equals(version) || prior.mode != mode
                || !Objects.equals(prior.selected.grant,selected.grant)) transition = "SOURCE_RESET";
        else if (old.equals(next)) transition = "RETAINED";
        else if (!next.continuous() || !old.continuous() || use == Use.REFERENCE) transition = "UNPROVEN";
        else {
            transition = "CONTINUOUS";
            change = difference(next,old);
            if (group == Group.VOLUME && change != null && change.signum() < 0) {
                transition = "COUNTER_RESET";
                change = null;
            }
        }
        BigDecimal spread = null;
        if (next != null && selected != null) for (var other : allowed) {
            if (other.fact.source().provider() != next.source().provider()
                    && (group == Group.PRICE || use == Use.PRIVATE_ANALYSIS)) {
                spread = difference(next,other.fact);
                break;
            }
        }
        var id = CutIdentity.hash("provider-decision-v1",query,prior == null ? null : prior.id,transition,reason);
        return new Decision(id,query,selected == null ? high : next,version,mode,use,target,group,market,knowledge,selected,List.copyOf(reviewed),
                prior == null ? null : prior.id,old == null ? null : old.source(),transition,change,spread,reason);
    }

    private static BigDecimal difference(Fact a, Fact b) {
        String k = a.group().name();
        var x = a.fields().get(k);
        var y = b.fields().get(k);
        return x == null || y == null ? null : x.subtract(y);
    }

    // Source position is delivery order, not necessarily exchange order. A backwards
    // receipt, missing continuity or unresolved update cannot prove a delayed quote.
    private static boolean delayedPrice(Fact newer, Fact late) {
        return newer.group() == Group.PRICE && newer.clock() == Clock.EXCHANGE && late.clock() == Clock.EXCHANGE
                && newer.continuous() && late.continuous() && newer.issue() == null && late.issue() == null
                && newer.at().isAfter(late.at()) && newer.position().compareTo(late.position()) < 0
                && !late.receipt().isBefore(newer.receipt()) && !late.known().isBefore(newer.known());
    }

    private Candidate evaluate(Binding target, Group group, Choice choice, Use use, Instant market,
                               Instant knowledge, List<Fact> inputs, List<Attestation> grants,Map<Fact,Candidate> certified,
                               Decision prior, List<Candidate> delayed) {
        var byPosition = new TreeMap<Position,Fact>();
        Source current = null;
        for (var f : inputs) {
            var s = f.source();
            if (f.group() != group || !s.target().canonicalId().equals(target.canonicalId())
                    || choice.provider != s.provider() || !choice.capability.equals(s.capability())
                    // A depthless exclusion fences the entire matching native capability.
                    || (choice.depth != f.depth() && !(group == Group.BOOK && f.depth() == 0))
                    || f.known().isAfter(knowledge) || f.at().isAfter(market)) continue;
            if (!s.target().equals(target) || !s.reference().equals(reference))
                return new Candidate(null,"MAPPING_MISMATCH",null);
            if (!session.equals(s.session()) || !session.equals(f.at().atZone(MARKET_ZONE).toLocalDate())) continue;
            if (current != null && !current.equals(s)) return new Candidate(null,"AMBIGUOUS_SOURCE",null);
            current = s;
            var old = byPosition.putIfAbsent(f.position(),f);
            if (old != null && !old.equals(f)) return new Candidate(null,"CONFLICT",null);
        }
        if (byPosition.isEmpty()) return new Candidate(null,"MISSING",null);
        // A withdrawn high-water mark can fence a conflicting retry. Only a currently selected
        // quote may compete with a delayed delivery, subject to all the original checks below.
        var retained = prior == null ? null : prior.lastAccepted;
        if (group == Group.PRICE && retained != null && current.equals(retained.source())) {
            var same = byPosition.get(retained.position());
            if (same != null && !same.equals(retained)) return new Candidate(null,"CONFLICT",null);
            if (prior.selected != null && version.equals(prior.policy) && mode == prior.mode)
                byPosition.put(retained.position(),retained);
        }
        Fact f = null;
        for (var e : byPosition.values()) {
            if (f != null && f.at().isAfter(e.at())) {
                if (!delayedPrice(f,e)) return new Candidate(byPosition.lastEntry().getValue(),"CLOCK_REGRESSION",null);
                delayed.add(new Candidate(e,"LATE_PRICE",null));
            } else f = e;
        }
        if (!market.atZone(MARKET_ZONE).toLocalDate().equals(session)
                || Duration.between(f.at(),market).compareTo(choice.fresh) > 0
                || f.expires() != null && !market.isBefore(f.expires())) return new Candidate(f,"STALE",null);
        if (f.issue() != null) return new Candidate(f,f.issue(),null);
        if (use == Use.REFERENCE) return new Candidate(f,"SELECTABLE",null);
        if (mode == Mode.REFERENCE_COMPARISON || !f.continuous()
                || group == Group.PREVIOUS_CLOSE || group == Group.PREVIOUS_OI || group == Group.VENDOR || group == Group.HISTORY)
            return new Candidate(f,"REFERENCE_ONLY",null);
        if (current.origin() == Origin.ADMITTED_KITE && current.provider() == Provider.KITE)
            return new Candidate(f,"SELECTABLE","MBDC_ADMITTED");
        if (current.origin() == Origin.MBDC_ANALYTICAL)
            return certified.getOrDefault(f,new Candidate(f,"NO_AUTHORITY",null));
        if (current.origin() != Origin.SYNTHETIC_QUALIFICATION)
            return new Candidate(f,"REFERENCE_ONLY",null);
        return synthetic(f,market,knowledge,grants);
    }

    private Candidate synthetic(Fact f, Instant market, Instant knowledge, List<Attestation> grants) {
        Attestation active = null, denial = null;
        var src = f.source();
        for (var g : grants) {
            if (g.group != f.group() || g.known.isAfter(knowledge) || g.from.isAfter(market)
                    || src.provider() != g.source.provider() || !src.capability().equals(g.source.capability())
                    || !src.target().canonicalId().equals(g.source.target().canonicalId())) continue;
            if (g.status == Status.DENIED_806 || g.status == Status.REVOKED) {
                if (denial != null && g.known.equals(denial.known) && !g.equals(denial))
                    return new Candidate(f,"CONFLICTING_DENIAL",null);
                if (denial == null || denial.known.isBefore(g.known)) denial = g;
            }
            if (!src.equals(g.source)) continue;
            if (active != null && g.known.equals(active.known) && !g.equals(active))
                return new Candidate(f,"CONFLICTING_AUTHORITY",null);
            if (active == null || active.known.isBefore(g.known)) active = g;
        }
        if (denial != null && (active == null || !active.known.isAfter(denial.known)
                || !denial.id.equals(active.clearsDenial))) return new Candidate(f,denial.status.name(),denial.id);
        if (active == null || !active.policyVersion.equals(version)) return new Candidate(f,"NO_AUTHORITY",null);
        if (active.status != Status.QUALIFIED) return new Candidate(f,active.status.name(),active.id);
        if (f.at().isBefore(active.from) || !market.isBefore(active.until) || !knowledge.isBefore(active.until))
            return new Candidate(f,"EXPIRED_OR_OUTSIDE_GRANT",active.id);
        return new Candidate(f,"SELECTABLE",active.id);
    }
}
