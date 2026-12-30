package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** A cutoff-local fold of the independently retained MBDC decisions. A credential is never a key. */
final class AnalyticalRights {
    record Scope(String provider,String account,String product,UUID canonical,String field) {}
    enum Action { GRANT, DENY, DENIED_806, REVOKE, OUTAGE, EXPIRED, RESTORE }
    record Decision(UUID id,UUID predecessor,Scope scope,Action action,Instant known,Instant from,Instant until,
                    String issuer,String evidence,String entitlement,JsonNode contract,UUID master,String roster,
                    String generation,LocalDate session,String clock,String unit,String counter,String position,
                    boolean privateUse,boolean history,boolean candle,boolean retention,boolean healthy,
                    boolean continuous,String closure) {
        boolean positive() { return action==Action.GRANT || action==Action.RESTORE; }
    }
    record Snapshot(String schema,List<Decision> decisions) {}
    record Verdict(Decision decision,String reason) {
        boolean permitted() { return reason==null; }
    }
    private final Map<Scope,List<Decision>> chains=new HashMap<>();
    private final Instant knowledge;

    AnalyticalRights(Snapshot journal,Instant knowledge,Set<String> issuers,int limit) {
        this.knowledge=knowledge;
        check("mbdc-authority-v1".equals(journal.schema) && journal.decisions.size()<=limit,"AUTHORITY_LIMIT");
        var seen=new HashSet<UUID>();
        for(var d:journal.decisions) {
            var s=d.scope;
            check(issuers.contains(d.issuer) && d.id!=null && seen.add(d.id) && !d.evidence.isBlank()
                    && d.action!=null && d.known!=null && d.from.isBefore(d.until)
                    && !s.account.isBlank() && s.canonical!=null && !s.product.isBlank()
                    && Set.of("kite","dhan").contains(s.provider),"UNTRUSTED_DECISION");
            var chain=chains.computeIfAbsent(s,k->new ArrayList<>());
            var old=chain.isEmpty()?null:chain.getLast();
            check(old==null?d.predecessor==null:old.id.equals(d.predecessor) && !d.known.isBefore(old.known),
                    "CONFLICTING_DECISIONS");
            if(d.positive()) check((d.action==Action.RESTORE)==(old!=null && !old.positive())
                    && (d.action!=Action.RESTORE || d.closure!=null && !d.closure.isBlank()),"UNCLEARED_DENIAL");
            chain.add(d);
        }
    }

    Verdict resolve(Scope scope,Instant at,Instant end,UUID master,String roster,String generation,LocalDate session,
                    String clock,String unit,String counter,String position) {
        return resolve(scope,at,end,false,master,roster,generation,session,clock,unit,counter,position);
    }

    Verdict point(Scope scope,Instant at,Instant cut,UUID master,String roster,String generation,LocalDate session,
                  String clock,String unit,String counter,String position) {
        if(at.isAfter(cut)) return new Verdict(null,"FUTURE_OBSERVATION");
        return resolve(scope,at,cut,true,master,roster,generation,session,clock,unit,counter,position);
    }

    private Verdict resolve(Scope scope,Instant at,Instant end,boolean point,UUID master,String roster,
                            String generation,LocalDate session,String clock,String unit,String counter,String position) {
        var chain=chains.getOrDefault(scope,List.of());
        Decision active=null;
        for(var d:chain) {
            if(d.known.isAfter(knowledge)) break;
            // Candles cover [at,end). A point quote must remain authorised through end inclusive.
            // A fresh grant covering only the suffix cannot confer continuity on a prior observation.
            if(!d.from.isAfter(at) || d.from.isBefore(end) || point && d.from.equals(end)) active=d;
        }
        if(active==null) return new Verdict(null,"NO_GRANT");
        var d=active;
        if(!d.positive()) return new Verdict(d,d.action.name());
        if(d.from.isAfter(at)) return new Verdict(d,"AUTHORITY_CHANGED");
        if(!d.privateUse || !d.retention || !d.healthy || !d.continuous || d.entitlement.isBlank()
                || scope.field.equals("HISTORY") && (!d.candle || !d.history))
            return new Verdict(d,"UNPROVEN");
        if(!at.isBefore(d.until) || end.isAfter(d.until) || point && end.equals(d.until) || !knowledge.isBefore(d.until))
            return new Verdict(d,"EXPIRED");
        if(!master.equals(d.master) || !roster.equals(d.roster) || !generation.equals(d.generation)
                || !session.equals(d.session) || !clock.equals(d.clock) || !unit.equals(d.unit)
                || !counter.equals(d.counter) || !position.equals(d.position)) return new Verdict(d,"BINDING_MISMATCH");
        return new Verdict(d,null);
    }
    static Binding binding(Decision decision) {
        return HistoryWorker.parse(HistoryWorker.bytes(decision.contract),Binding.class);
    }
}
