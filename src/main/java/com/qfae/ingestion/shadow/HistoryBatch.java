package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import com.qfae.pricing.service.DatedCarry;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.DhanReference.*;
import static com.qfae.ingestion.shadow.FixedHistoryEvidence.*;

/** A content-pinned capture of the MBDC revision, coverage, constituents and per-constituent queries.
 * Approval of the file is external to the capture. Research rows alone are never candle authority. */
record HistoryBatch(UUID series, View view, UUID cause, String predecessor, Instant approved,
                    Instant received, Instant market, Instant knowledge, JsonNode revision, JsonNode quality,
                    List<JsonNode> constituents, ReferenceSnapshot.Manifest references, List<Slice> slices,
                    List<Rolling> rolling, Policy policy, boolean withdraw,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    MarketTape.Input tape,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    AdvancedVolatility.Request advanced,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    ExposureHistory.Request exposure,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    ExchangeStudy.Request exchange,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    DescriptiveStudy.Request analytics,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    PortfolioStudy.Request portfolio,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    PortfolioHistory.Convention historyShock,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                    ResearchStudy.Request research) {
    enum View { AS_KNOWN, LATEST_APPROVED, SYNTHETIC_REPLAY }
    enum Volume { INTERVAL, SESSION_COUNTER }
    record Policy(List<String> frames, int lookback, Map<String,Double> annualPeriods, String convention,
                  DatedCarry.Curve rate, DatedCarry.Curve dividend, String currency,
                  List<ChainCut.QuantityEvidence> units, String pricingFrame,
                  com.qfae.pricing.model.PricingModelType model, int iterations, double tolerance,
                  double volMin, double volMax, double volRadius,
                  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                  Positioning.Config positioning) {}
    record Slice(long constituent, long snapshot, Pin pin, String feedGeneration, Volume volume,
                 List<Capture> pages) {}
    record Capture(UUID revisionId, UUID instrumentId, String scope, Instant received,
                   JsonNode response, List<Proof> proofs) {}
    record Proof(JsonNode archive, String scope, Instant cutoff, Instant received, JsonNode decision) {}
    record Rolling(RollingEvidence.Request request, Instant received, List<JsonNode> responses,
                   Map<String,RollingEvidence.Mapping> mappings) {}
    record Relative(RollingEvidence.Observation row, Binding resolved, String state) {}
    record Sample(Bar bar, Instant expires, String reason) {}
    record Checked(Slice slice, List<Sample> samples, int records, String reason) {}

    static void check(boolean valid, String reason) {
        if (!valid) throw new IllegalArgumentException(reason);
    }
    private static Instant time(JsonNode node,String field) { return Instant.parse(text(node,field)); }
    private static UUID id(JsonNode node,String field) { return UUID.fromString(text(node,field)); }
    UUID revisionId() { return id(revision,"id"); }
    private static JsonNode items(JsonNode p,int index,long size,long count) {
        long first=Math.multiplyExact(index,size);
        check(size>0 && index==integer(p.path("page")) && size==integer(p.path("size"))
                && count==integer(p.path("totalElements")) && first<count
                && integer(p.path("totalPages"))==1+(count-1)/size && p.path("items").isArray()
                && p.get("items").size()==Math.min(size,count-first),"PAGE_COVERAGE");
        return p.get("items");
    }

    Map<Long,JsonNode> validate(UUID root, int maxRows) {
        check(series!=null && cause!=null && view!=null && !approved.isAfter(received)
                && !received.isAfter(knowledge) && !market.isAfter(knowledge)
                && knowledge.getNano()%1000==0,"CUT_OR_APPROVAL");
        check(!time(revision,"publishedAt").isAfter(approved) && id(revision,"researchDatasetId")!=null
                && integer(revision.path("revisionNumber"))>0 && integer(revision.path("datasetSchemaVersion"))>0
                && !time(revision,"createdAt").isAfter(time(revision,"publishedAt"))
                && "PUBLISHED".equals(text(revision,"status")) && !text(revision,"outputContentHash").isBlank(),
                "UNPUBLISHED_REVISION");
        check(research==null || !withdraw && policy.pricingFrame()!=null
                && !research.cuts().getLast().isAfter(market),"RESEARCH_SCOPE");
        check(historyShock==null || portfolio!=null,"SHOCK_WITHOUT_PORTFOLIO");
        if(withdraw) {
            check(predecessor!=null && slices.isEmpty() && rolling.isEmpty() && tape==null && advanced==null && exposure==null && exchange==null && analytics==null && portfolio==null,"INVALID_WITHDRAWAL");
            return Map.of();
        }
        check(policy.lookback>=3 && policy.lookback<=4096 && !policy.frames.isEmpty()
                && new HashSet<>(policy.frames).size()==policy.frames.size()
                && policy.frames.stream().allMatch(f->Candle.nominalSeconds(f)>0)
                && !policy.convention.isBlank() && policy.annualPeriods.entrySet().stream().allMatch(a->
                policy.frames.contains(a.getKey()) && a.getValue()>0 && Double.isFinite(a.getValue())),"WINDOW_POLICY");
        check(policy.positioning==null || policy.frames.contains(policy.positioning.frame()),"POSITION_FRAME");
        check(analytics==null || policy.frames.containsAll(analytics.frames()),"STUDY_FRAME");
        check(exchange==null || root.equals(exchange.underlying()) && exchange.maxItems()<=maxRows,"EXCHANGE_SCOPE");
        check(portfolio==null || policy.pricingFrame!=null,"PORTFOLIO_REQUIRES_PRICING");
        check(exposure==null || policy.pricingFrame!=null,"EXPOSURE_REQUIRES_PRICING");
        check(policy.pricingFrame==null || policy.frames.contains(policy.pricingFrame) && policy.model!=null
                && "INR".equals(policy.currency),"PRICING_POLICY");
        check(references.entries().stream().allMatch(a->root.equals(a.binding().underlyingId())),"WRONG_UNIVERSE");
        int n=slices.size();
        check(n>0 && n<=maxRows && id(quality,"revisionId").equals(revisionId())
                && "COMPLETE".equals(text(revision,"completenessStatus"))
                && "COMPLETE".equals(text(quality,"completenessStatus"))
                && integer(quality.path("totalConstituents"))==n
                && integer(quality.path("countsByAvailabilityStatus").path("AVAILABLE"))==n,"INCOMPLETE_DATASET");
        var byId=new HashMap<Long,JsonNode>();
        long size=integer(constituents.getFirst().path("size"));
        int rows=0;
        for(int i=0;i<constituents.size();i++) for(var c:items(constituents.get(i),i,size,n)) {
            check("AVAILABLE".equals(text(c,"availabilityStatus")) && byId.put(integer(c.path("id")),c)==null,"CONSTITUENT");
            rows=Math.addExact(rows,Math.toIntExact(integer(c.path("recordCount"))));
        }
        check(byId.size()==n && rows<=maxRows,"TRUNCATED_OR_OVER_BUDGET");
        check(text(revision,"outputContentHash").equals(contentHash(revision,byId.values())),"REVISION_HASH");
        // Session inventory is separately pinned. A closed market day is absent or explicitly non-trading.
        var scheduled=new HashSet<Instant>();
        for(var s:references.sessions()) if(!s.knownAt().isAfter(knowledge) && !s.from().isBefore(time(revision,"coveredFrom"))
                && !s.to().isAfter(time(revision,"coveredTo"))) scheduled.add(s.from());
        for(var day:references.contractDays()) if(!day.receivedAt().isAfter(knowledge) && day.schedule().hours().isTradingDay()
                && !day.schedule().open().isBefore(time(revision,"coveredFrom"))
                && !day.schedule().close().isAfter(time(revision,"coveredTo"))) scheduled.add(day.schedule().open());
        var distinct=new HashSet<Long>();
        var slots=new HashSet<String>();
        String calendar=slices.getFirst().pin.calendar();
        for(var a:slices) {
            var pin=a.pin;
            var b=pin.contract();
            scheduled.remove(pin.opening());
            JsonNode c=byId.get(a.constituent);
            var day=pin.opening().atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate();
            check(c!=null && distinct.add(a.constituent) && slots.add(b.canonicalId()+"/"+day)
                    && pin.calendar().equals(calendar) && a.volume!=null && !a.feedGeneration.isBlank()
                    && !pin.known().isAfter(knowledge) && !pin.closing().isAfter(market)
                    && day.toString().equals(text(c,"tradingDate")) && id(c,"canonicalInstrumentId").equals(b.canonicalId())
                    && integer(c.path("instrumentToken"))==b.providerToken()
                    && minutes(text(c,"timeframe"),b.provider())==minutes(pin.interval(),b.provider())
                    && !pin.opening().isBefore(time(revision,"coveredFrom"))
                    && !pin.closing().isAfter(time(revision,"coveredTo"))
                    && a.snapshot>0 && !a.pages.isEmpty(),"UNBOUND_CONSTITUENT");
        }
        check(scheduled.isEmpty(),"MISSING_SESSION");
        int total=tape==null ? rows : Math.addExact(rows,tape.rows());
        for(var r:rolling) total=Math.addExact(total,Math.toIntExact(integer(r.responses.getFirst().path("page").path("totalElements"))));
        if(advanced!=null) {
            check(policy.frames.contains(advanced.frame()) && advanced.vix().size()<=maxRows-total,"VOLATILITY_SCOPE");
            total=Math.addExact(total,advanced.vix().size());
        }
        if(exchange!=null) total=Math.addExact(total,exchange.maxItems());
        check(total<=maxRows,"ROW_BUDGET");
        return byId;
    }

    Checked readSlice(Slice a,JsonNode c,ReferenceSnapshot reference) {
        var pin=a.pin;
        var b=pin.contract();
        long total=integer(c.path("recordCount"));
        long size=integer(a.pages.getFirst().response.path("page").path("size"));
        var samples=new ArrayList<Sample>();
        int records=0;
        Instant last=null;
        String reason=null;
        var resolved=reference.resolve(b.canonicalId(),b.provider(),b.providerToken(),pin.opening(),
                pin.closing().minusNanos(1),knowledge);
        check(resolved.reason()==Reason.ACCEPTED && b.equals(resolved.binding()) && (b.product()==Product.SPOT
                || b.expiry().equals(resolved.expiresAt().atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate())),
                "UNRESOLVED_BINDING");
        check(reference.closesSession(b,pin.opening(),pin.closing(),knowledge)
                && reference.aligned(b,pin.opening(),60L*minutes(pin.interval(),b.provider()),knowledge),"SESSION");
        for(int i=0;i<a.pages.size();i++) {
            var page=a.pages.get(i);
            var body=page.response;
            check(page.revisionId.equals(revisionId()) && page.instrumentId.equals(b.canonicalId())
                    && (page.scope.equals("UNVERIFIED_V1") || page.scope.equals(MbdcImport.SCOPE)) && !page.received.isAfter(approved)
                    && !page.received.isBefore(time(revision,"publishedAt"))
                    && integer(body.path("resolvedSnapshotId"))==a.snapshot
                    && body.path("truncated").isBoolean() && !body.path("truncated").asBoolean(),"MOVING_SNAPSHOT");
            int at=0;
            var list=items(body.path("page"),i,size,total);
            check(page.proofs.isEmpty() || page.proofs.size()==list.size(),"PROOF_COUNT");
            for(var row:list) {
                Instant start=time(row,"bucketStartTime"), end=time(row,"bucketEndTime");
                check(start.isBefore(end) && (last==null || !start.isBefore(last)) && !end.isAfter(page.received)
                        && text(row,"provider").equalsIgnoreCase(b.provider())
                        && text(row,"timeframe").equals(text(c,"timeframe")),"CONFLICTING_ROWS");
                last=end;
                records++;
                if(page.proofs.isEmpty()) { reason="UNVERIFIED_V1"; continue; }
                var proof=page.proofs.get(at++);
                var bar=FixedHistoryEvidence.read(proof.archive,pin,reference,page.received,knowledge);
                check(bar.job().equals(id(c,"sourceJobId")) && same(row,bar),"ARCHIVE_MISMATCH");
                check(page.scope.equals(MbdcImport.SCOPE)==MbdcImport.SCOPE.equals(proof.scope),"PROOF_ORIGIN");
                String missing=qualification(proof,bar,c);
                if(missing!=null) reason=missing;
                samples.add(new Sample(bar,resolved.expiresAt(),missing));
            }
        }
        check(records==total,"TRUNCATED_EXPORT");
        return new Checked(a,List.copyOf(samples),records,reason);
    }

    private String qualification(Proof proof,Bar bar,JsonNode c) {
        if(!bar.availableAt(knowledge)) return "UNKNOWN_AVAILABILITY";
        var d=proof.decision;
        var binding=bar.pin().contract();
        boolean joined=MbdcImport.SCOPE.equals(proof.scope);
        if(joined) {
            if(d.hasNonNull("exclusion")) return text(d,"exclusion");
            check(d.hasNonNull("permission") && bar.ingested().compareTo(proof.cutoff)<=0,"MISSING_PERMISSION");
            if(binding.product()!=Product.SPOT && policy.units.stream().noneMatch(u->
                    u.unit().name().equals(text(d,"unit")) && u.verifiedMultiplier(binding)!=null
                    && u.appliesAt(bar.end(),knowledge))) return "MISSING_QUANTITY_PROOF";
        } else if(!binding.provider().equals("kite")) return "REFERENCE_ONLY";
        if(!joined && !"LOCAL_INVENTORY_V1".equals(proof.scope) || d==null || !d.hasNonNull("eligibleCandle"))
            return "CANDLE_AUTHORITY_MISSING";
        if(!Set.of("COMPLETE_LOCAL","RECOVERED_ORIGINAL").contains(text(d,"coverage"))
                || !"AVAILABLE".equals(text(d,"availability")) || !"FULL".equals(text(d,"alignment"))
                || !d.path("evidence").isArray() || d.path("evidence").isEmpty()) return "COVERAGE_DENIED";
        var candle=d.get("eligibleCandle");
        Instant evidence=time(d,"evidenceAt");
        check(!joined || !evidence.isAfter(proof.cutoff) && !time(candle,"generatedAt").isAfter(proof.cutoff),
                "FUTURE_DECISION");
        check(bar.end().equals(bar.start().plusSeconds(Candle.nominalSeconds(text(candle,"timeFrame"))))
                && !proof.received.isAfter(approved) && !proof.cutoff.isAfter(proof.received)
                && !proof.cutoff.isBefore(bar.available()) && !evidence.isAfter(proof.received)
                && !evidence.isBefore(bar.end()) && !time(candle,"generatedAt").isAfter(proof.received)
                && !time(candle,"generatedAt").isBefore(bar.end()) && same(candle,bar)
                && integer(candle.path("instrumentToken"))==bar.pin().contract().providerToken()
                && Candle.nominalSeconds(text(candle,"timeFrame"))==60L*minutes(text(c,"timeframe"),bar.pin().contract().provider())
                && !text(candle,"timeFrame").equals("ONE_DAY")
                && candle.path("isClosed").isBoolean() && candle.path("isClosed").asBoolean()
                && candle.path("isSynthetic").isBoolean() && !candle.path("isSynthetic").asBoolean(),"CANDLE_MISMATCH");
        return null;
    }

    private static boolean same(JsonNode row,Bar b) {
        return time(row,"bucketStartTime").equals(b.start()) && time(row,"bucketEndTime").equals(b.end())
                && new BigDecimal(textNumber(row,"open")).compareTo(b.open())==0
                && new BigDecimal(textNumber(row,"high")).compareTo(b.high())==0
                && new BigDecimal(textNumber(row,"low")).compareTo(b.low())==0
                && new BigDecimal(textNumber(row,"close")).compareTo(b.close())==0
                && integer(row.path("volume"))==b.volume()
                && (b.openInterest()==null ? !row.hasNonNull("openInterest") : integer(row.path("openInterest"))==b.openInterest());
    }

    private static String textNumber(JsonNode r,String name) {
        check(r.path(name).isNumber(),"NON_NUMERIC");
        return r.get(name).asText();
    }

    List<Relative> relative(ReferenceSnapshot reference) {
        var output=new ArrayList<Relative>();
        var ids=new HashSet<String>();
        var seriesIds=new HashSet<String>();
        for(var group:rolling) {
            check(seriesIds.add(group.request.series()) && !group.received.isAfter(approved),"ROLLING_CLOCK");
            var sorted=new TreeMap<Instant,RollingEvidence.Observation>();
            RollingEvidence.Page first=null;
            for(int index=0;index<group.responses.size();index++) {
                var page=RollingEvidence.page(group.request,index,group.responses.get(index),group.received);
                if(first==null) first=page;
                check(page.total()==first.total() && page.snapshot()==first.snapshot(),"ROLLING_SNAPSHOT");
                for(var row:page.observations()) {
                    check(ids.add(row.recordId()) && !row.ingested().isAfter(group.received) && !row.until().isAfter(market)
                            && sorted.put(row.market(),row)==null,"ROLLING_CONFLICT");
                }
            }
            check(first!=null && sorted.size()==first.total(),"ROLLING_TRUNCATED");
            Binding prior=null;
            for(var row:sorted.values()) {
                var map=group.mappings.get(row.recordId());
                var selected=map==null ? null : row.associate(reference,map,knowledge);
                String state=selected==null ? "UNMAPPED" : prior==null ? "FIRST_MAPPING"
                        : prior.equals(selected) ? "SAME_CONTRACT" : "ROLL_OR_REMAP";
                output.add(new Relative(row,selected,state));
                prior=selected;
            }
        }
        return output;
    }

    static String contentHash(JsonNode revision,Collection<JsonNode> rows) {
        var description=new StringBuilder().append(time(revision,"coveredFrom")).append('|')
                .append(time(revision,"coveredTo")).append('|').append(text(revision,"completenessStatus")).append('|');
        rows.stream().sorted(Comparator.comparingLong((JsonNode c)->integer(c.path("instrumentToken")))
                .thenComparing(c->text(c,"timeframe")).thenComparing(c->text(c,"tradingDate"))).forEach(c->
                description.append(integer(c.path("instrumentToken"))).append(':').append(text(c,"timeframe"))
                        .append(':').append(text(c,"tradingDate")).append(':').append(text(c,"availabilityStatus"))
                        .append(':').append(integer(c.path("recordCount"))).append(';'));
        return HistoryWorker.digest(description.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
}
