package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.DhanReference.*;

/**
 * MBDC rolling archive pages are not fixed-contract datasets. Bind a single observation
 * only with an independently dated map. A scan snapshot is not an authority grant.
 */
public final class RollingEvidence {
    private RollingEvidence() {}

    public record Request(String series, String underlying, String segment, String instrument,
                          String expiryFlag, int expiryCode, String label, Side side, int intervalMinutes,
                          Instant from, Instant to, int size, int maxRows) {
        public Request {
            require(size>0 && size<=maxRows && from.isBefore(to) && side!=null && expiryCode>=0 && intervalMinutes>0);
            require(Set.of("WEEK","MONTH").contains(expiryFlag));
            for (String s : List.of(series,underlying,segment,instrument,label)) require(!s.isBlank());
        }
    }

    public record Mapping(UUID master, String generation, String reference, String digest, String underlying,
                          String instrument, Binding contract, Instant from, Instant to, Instant known) {}

    public record Observation(String recordId, String series, long snapshot, String underlying, String segment,
                              String instrument, Side side, Instant market, Instant until, Instant ingested, Instant received,
                              BigDecimal actualStrike, BigDecimal spot, BigDecimal vendorIv, Long volume, Long oi, JsonNode row) {
        public Observation {
            // The archived row and the typed values must remain a single snapshot.
            row = row.deepCopy();
        }

        @Override public JsonNode row() { return row.deepCopy(); }

        public String digest() { return CutIdentity.hash("rolling-v1",snapshot,row); }

        public Binding associate(ReferenceSnapshot reference, Mapping mapping, Instant knowledge) {
            var b=mapping.contract;
            require(mapping.master!=null && mapping.reference!=null && !mapping.reference.isBlank()
                    && reference.generation().equals(mapping.generation) && digest().equals(mapping.digest)
                    && !mapping.known.isAfter(knowledge) && !ingested.isAfter(knowledge) && !received.isAfter(knowledge)
                    && !market.isBefore(mapping.from) && !until.isAfter(mapping.to)
                    && mapping.underlying.equals(underlying) && instrument.equals(mapping.instrument)
                    && b.provider().equals("dhan") && b.segment().equals(segment)
                    && b.product()==Product.OPTION && b.side()==side && actualStrike!=null
                    && b.strike().compareTo(actualStrike)==0);
            var resolved = reference.resolve(b.canonicalId(),b.provider(),b.providerToken(),market,
                    until.minusNanos(1),knowledge);
            require(resolved.reason()==Reason.ACCEPTED && b.equals(resolved.binding()));
            return b;
        }

        public boolean analyticsEligible() { return false; }
    }

    public record Page(long snapshot, long total, List<Observation> observations) {}

    public static Page page(Request q, int index, JsonNode response, Instant receipt) {
        var p=response.path("page");
        long snapshot = integer(response.path("resolvedSnapshotId"));
        long total=integer(p.path("totalElements"));
        long first=(long)index*q.size;
        require(response.path("truncated").isBoolean() && !response.get("truncated").booleanValue()
                && total<=q.maxRows && index>=0 && (first==0 || first<total)
                && integer(p.path("page"))==index && integer(p.path("size"))==q.size
                && integer(p.path("totalPages"))==(total+q.size-1)/q.size
                && p.path("items").isArray() && p.get("items").size()==Math.min(total-first,q.size));
        var observations = new ArrayList<Observation>();
        for (var r:p.get("items")) {
            require(integer(r.path("schemaVersion"))==1 && "DHAN".equals(text(r,"sourceProvider"))
                    && "ATM_RELATIVE_ROLLING_OPTION".equals(text(r,"datasetCategory"))
                    && q.underlying.equals(text(r,"underlyingSecurityId")) && q.segment.equals(text(r,"exchangeSegment"))
                    && q.series.equals(text(r,"rollingSeriesId")) && q.instrument.equals(text(r,"instrumentType"))
                    && q.expiryFlag.equals(text(r,"expiryFlag")) && q.expiryCode==integer(r.path("expiryCode"))
                    && q.label.equals(text(r,"strikeLabel")) && q.side.name().equals(text(r,"optionType"))
                    && q.intervalMinutes==integer(r.path("intervalMinutes")));
            Instant market = Instant.parse(text(r,"observationTime"));
            Instant until = market.plusSeconds(q.intervalMinutes*60L);
            Instant ingested = Instant.parse(text(r,"ingestedAt"));
            require(!market.isBefore(q.from) && !until.isAfter(q.to) && !ingested.isBefore(until));
            for (var field:List.of("open","high","low","close","actualStrike","underlyingSpot","impliedVolatility"))
                if (r.hasNonNull(field)) require(r.get(field).isNumber() && r.get(field).decimalValue().signum()>=0);
            var high = value(r,"high");
            var low = value(r,"low");
            require(high == null || low == null || high.compareTo(low)>=0);
            for (var field : List.of("open","close")) {
                var v = value(r,field);
                require(v == null || (high == null || high.compareTo(v)>=0) && (low == null || low.compareTo(v)<=0));
            }
            for (var field:List.of("sourceJobId","sourceChunkId")) text(r,field);
            observations.add(new Observation(text(r,"recordId"),q.series,snapshot,q.underlying,q.segment,q.instrument,q.side,
                    market,until,ingested,receipt,value(r,"actualStrike"),value(r,"underlyingSpot"),value(r,"impliedVolatility"),
                    r.hasNonNull("volume")?integer(r.get("volume")):null,
                    r.hasNonNull("openInterest")?integer(r.get("openInterest")):null,r));
        }
        return new Page(snapshot,total,List.copyOf(observations));
    }

    private static BigDecimal value(JsonNode row,String key) {
        return row.hasNonNull(key)?row.get(key).decimalValue():null;
    }
}
