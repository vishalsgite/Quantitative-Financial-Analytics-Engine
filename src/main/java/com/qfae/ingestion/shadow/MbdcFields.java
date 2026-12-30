package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.DhanReference.text;
import static com.qfae.ingestion.shadow.DhanReference.integer;

/** Point-in-time reconciliation of *separate* private observations. No rewriting a broker packet. */
final class MbdcFields {
    record Request(String digest,ProviderPolicy policy,List<Lane> lanes) {}
    record Lane(UUID instrument,Group group,String unit,String counter) {}
    record Packet(String account,String product,String roster,String position,JsonNode source) {}
    record Capture(String schema,List<Packet> observations) {}
    private MbdcFields() {}

    static List<Decision> evaluate(Request request,Capture capture,HistoryBatch job,AnalyticalRights rights,int max) {
        var policy=request.policy;
        check("mbdc-fields-v1".equals(capture.schema) && !request.lanes.isEmpty() && !capture.observations.isEmpty()
                && new HashSet<>(request.lanes).size()==request.lanes.size()
                && (long)request.lanes.size()*capture.observations.size()<=max
                && policy.reference().equals(job.references().generation()),"FIELD_SCOPE");
        var results=new ArrayList<Decision>();
        for(var lane:request.lanes) {
            var matching=job.references().entries().stream().map(ReferenceSnapshot.Entry::binding)
                    .filter(b->b.canonicalId().equals(lane.instrument)).distinct().toList();
            check(matching.size()==1,"AMBIGUOUS_TARGET");
            var target=matching.getFirst();
            var resolved=new ReferenceSnapshot(job.references()).resolve(target.canonicalId(),target.provider(),
                    target.providerToken(),job.market().minusNanos(1),job.market().minusNanos(1),job.knowledge());
            check(target.equals(resolved.binding()) && resolved.reason()==Reason.ACCEPTED,"FIELD_TARGET");
            var rule=policy.rule(target,lane.group);
            check(rule!=null && Set.of(Group.PRICE,Group.OI,Group.VOLUME,Group.BOOK,Group.TRADE).contains(lane.group)
                    && (target.product()!=Product.SPOT || lane.group==Group.PRICE),"FIELD_RULE");
            check(!lane.unit.isBlank() && !lane.counter.isBlank(),"FIELD_UNIT");
            var accepted=new LinkedHashMap<Fact,Candidate>();
            for(var record:capture.observations) {
                var source=record.source;
                var scope=source.path("scope");
                if(!lane.instrument.toString().equals(scope.path("canonical").asText())) continue;
                var provider=Provider.valueOf(text(scope,"provider"));
                if(rule.priority().stream().noneMatch(c->c.provider()==provider && c.capability().equals(record.product))) continue;
                var values=source.path("fields");
                var group=lane.group;
                var code=group==Group.TRADE?"PRICE":group.name();
                boolean book=group==Group.BOOK;
                if(book?!values.has("BIDS") && !values.has("ASKS"):!values.has(code)) continue;
                var delivery=source.path("delivery");
                var clocks=source.path("clocks");
                var known=Instant.parse(text(clocks,"knownAt"));
                if(known.isAfter(job.knowledge())) continue;
                var receipt=Instant.parse(text(clocks,"receipt"));
                var session=LocalDate.parse(text(scope,"session"));
                var master=UUID.fromString(text(scope,"master"));
                var generation=UUID.fromString(text(scope,"generation"));
                long token=integer(scope.path("securityId"));
                check(provider.name().equals(text(delivery,"provider"))
                        && generation.toString().equals(text(delivery,"generation")) && "LIVE".equals(text(scope,"role"))
                        && target.exchange().equals(text(scope,"venue")) && target.segment().equals(text(scope,"segment"))
                        && record.roster.equals(policy.reference()),"ORIGIN");
                check(integer(delivery.path("frame"))>0,"DELIVERY");
                var position=new Position(integer(delivery.path("frame")),Math.toIntExact(integer(delivery.path("packet"))),
                        Math.toIntExact(integer(delivery.path("component"))));
                var field=group==Group.TRADE?"lastTrade":"exchange";
                // Receipt-only or one-sided evidence never refreshes a field.
                var clock=clocks.hasNonNull(field)?(group==Group.TRADE?Clock.LAST_TRADE:Clock.EXCHANGE):Clock.RECEIPT;
                var at=clock==Clock.RECEIPT?receipt:Instant.parse(text(clocks,field));
                var key=new AnalyticalRights.Scope(provider.name().toLowerCase(Locale.ROOT),record.account,
                        record.product,lane.instrument,group.name());
                var right=rights.point(key,at,job.market(),master,record.roster,generation.toString(),session,
                        clock.name(),lane.unit,lane.counter,record.position);
                String issue=right.reason();
                if(issue==null) {
                    var nativeTerms=AnalyticalRights.binding(right.decision());
                    var mapped=new Binding(target.canonicalId(),target.underlyingId(),key.provider(),token,
                            target.exchange(),target.segment(),nativeTerms.symbol(),target.product(),target.expiry(),
                            target.strike(),target.side(),target.tickSize(),target.lotSize(),target.specVersion());
                    if(!mapped.equals(nativeTerms)) issue="CONTRACT_MISMATCH";
                }
                if(source.hasNonNull("revises") || !Set.of("QUOTE","FULL","INDEX","LAST_PRICE","OI_ONLY","DEPTH")
                        .contains(text(source,"kind"))) issue="UNRESOLVED_UPDATE";
                var raw=values.path(code).path("number");
                if(!book && !raw.isNumber()) issue="MISSING_FIELD";
                if(issue==null && !book && !AnalyticalSemantics.validValue(group.name(),raw.decimalValue(),target.tickSize()))
                    issue="INVALID_FIELD_VALUE";
                var src=new ProviderFields.Source(provider,Origin.MBDC_ANALYTICAL,record.product,target,lane.instrument,
                        target.segment(),token,master,record.position,generation,session,record.account,record.roster);
                var bids=book?levels(values.path("BIDS")):List.<DisplayedBook.Level>of();
                var asks=book?levels(values.path("ASKS")):List.<DisplayedBook.Level>of();
                int depth=book?Math.max(bids.size(),asks.size()):0;
                if(book) {
                    if(depth==0) issue=absence(values,text(source,"kind"));
                    else if(depth!=5 && depth!=20 && depth!=200) {
                        issue="UNSUPPORTED_DEPTH";
                        depth=0;
                        bids=List.of();
                        asks=List.of();
                    } else if(issue==null) issue=DisplayedBook.quality(depth,bids,asks);
                }
                var fact=new Fact(src,group,position,CutIdentity.hash(source),clock,at,receipt,known,null,
                        book?Map.of():raw.isNumber()?Map.of(group.name(),raw.decimalValue()):Map.of(),
                        depth,bids,asks,issue==null,issue);
                accepted.put(fact,new Candidate(fact,issue==null?"SELECTABLE":issue,
                        right.decision()==null?null:right.decision().id().toString()));
            }
            results.add(policy.select(target,lane.group,Use.PRIVATE_ANALYSIS,job.market(),job.knowledge(),
                    List.copyOf(accepted.keySet()),List.of(),null,accepted));
        }
        return List.copyOf(results);
    }
    static String absence(JsonNode values,String kind) {
        var reasons=new HashSet<String>();
        for(var name:List.of("BIDS","ASKS")) {
            if(!values.has(name)) continue;
            var side=values.path(name);
            if(!"missing".equals(side.path("type").asText())) return "EMPTY_BOOK";
            reasons.add(side.path("presence").asText());
        }
        if("WITHDRAWAL".equals(kind) && reasons.equals(Set.of("WITHDRAWN"))) return "BOOK_WITHDRAWN";
        if(reasons.equals(Set.of("PROVIDER_UNAVAILABLE"))) return "PROVIDER_UNAVAILABLE";
        if(reasons.equals(Set.of("ABSENT_BY_MODE"))) return "ABSENT_BY_MODE";
        return "UNRESOLVED_BOOK";
    }

    private static List<DisplayedBook.Level> levels(JsonNode side) {
        var out=new ArrayList<DisplayedBook.Level>();
        for(var row:side.path("levels")) {
            check(row.path("price").isNumber() && out.size()<200,"LEVEL");
            out.add(new DisplayedBook.Level(out.size()+1,row.path("price").decimalValue(),
                    integer(row.path("quantity")),Math.toIntExact(integer(row.path("orderCount")))));
        }
        return List.copyOf(out);
    }
}
