package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.Duration;
import java.time.LocalDate;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.DhanReference.require;
import static com.qfae.ingestion.shadow.ExchangeSessionCalendar.MARKET_ZONE;

/** One source and one economic clock per field group. Never a replacement canonical tick. */
final class ProviderFields {
    private ProviderFields() {}
    enum Group { PRICE, TRADE, OI, VOLUME, DAY, BOOK, PREVIOUS_CLOSE, PREVIOUS_OI, VENDOR, HISTORY }
    enum Provider { KITE, DHAN }
    enum Origin { ADMITTED_KITE, DHAN_REFERENCE, HYBRID_REFERENCE, MBDC_ANALYTICAL, SYNTHETIC_QUALIFICATION }
    enum Clock { EXCHANGE, LAST_TRADE, RECEIPT, REFERENCE }
    record Source(Provider provider, Origin origin, String capability, Binding target, UUID nativeId,
                  String segment, long token, UUID master, String mapping, UUID generation,
                  LocalDate session, String instance, String reference) {
        Source {
            require(provider != null && origin != null && nativeId != null && master != null && generation != null
                    && session != null && target != null && token > 0 && target.underlyingId() != null);
            for (var s : List.of(capability,segment,mapping,instance,reference,target.specVersion()))
                require(!s.isBlank());
            if (origin == Origin.SYNTHETIC_QUALIFICATION) require(instance.startsWith("synthetic/"));
            if (origin == Origin.ADMITTED_KITE) require(provider == Provider.KITE && target.provider().equals("kite")
                    && target.canonicalId().equals(nativeId) && target.providerToken() == token);
        }
    }
    record Position(long frame, int packet, int component) implements Comparable<Position> {
        Position { require(frame >= 0 && packet >= 0 && component >= 0); }
        public int compareTo(Position b) {
            int order = Long.compare(frame,b.frame);
            if (order == 0) order = Integer.compare(packet,b.packet);
            return order == 0 ? Integer.compare(component,b.component) : order;
        }
    }
    record Fact(Source source, Group group, Position position, String delivery, Clock clock, Instant at,
                Instant receipt, Instant known, Instant expires, Map<String,BigDecimal> fields,
                int depth, List<DisplayedBook.Level> bids, List<DisplayedBook.Level> asks,
                boolean continuous, String issue) {
        Fact {
            require(source != null && group != null && position != null && delivery != null && !delivery.isBlank()
                    && clock != null && at != null && receipt != null && known != null && !known.isBefore(receipt));
            fields = Map.copyOf(fields);
            bids = List.copyOf(bids);
            asks = List.copyOf(asks);
            if (at.isAfter(receipt)) issue = "FUTURE_CLOCK";
            if (clock == Clock.LAST_TRADE && group != Group.TRADE && group != Group.PRICE
                    || group == Group.TRADE && clock != Clock.LAST_TRADE) continuous = false;
            if (source.origin == Origin.DHAN_REFERENCE || source.origin == Origin.HYBRID_REFERENCE
                    || clock == Clock.RECEIPT || clock == Clock.REFERENCE) continuous = false;
            if (group == Group.BOOK) {
                // Zero carries a scoped MBDC exclusion only. It never describes a depth product.
                require(depth == 5 || depth == 20 || depth == 200
                        || depth == 0 && source.origin == Origin.MBDC_ANALYTICAL && issue != null
                        && !continuous && bids.isEmpty() && asks.isEmpty() && fields.isEmpty());
                if (issue == null) issue = DisplayedBook.quality(depth,bids,asks);
            } else {
                require(depth == 0 && bids.isEmpty() && asks.isEmpty() && (!fields.isEmpty() || issue!=null));
                if (group == Group.PRICE || group == Group.TRADE || group == Group.OI || group == Group.VOLUME) {
                    BigDecimal n = fields.get(group.name());
                    if (n == null || n.signum() < 0 || (group == Group.PRICE || group == Group.TRADE) && n.signum() == 0)
                        issue = "INVALID_VALUE";
                    else if (group == Group.OI || group == Group.VOLUME) {
                        try { n.longValueExact(); }
                        catch (ArithmeticException e) { issue = "INVALID_COUNTER"; }
                    }
                }
            }
        }
    }

    static String lineage(CanonicalObservation option, CanonicalObservation context, ProviderPolicy policy) {
        if (policy == null && option.source().wire() == null && context.source().wire() == null
                && "kite".equals(option.instrument().provider()) && "kite".equals(context.instrument().provider())) return null;
        return CutIdentity.hash("iv-source-v1",policy,identity(option),identity(context));
    }

    private static List<?> identity(CanonicalObservation o) {
        var w = o.source().wire();
        return Arrays.asList(o.instrument().provider(),o.instrument().canonicalId(),o.instrument().specVersion(),
                o.instrument().providerToken(),o.source().instanceId(),o.source().topic(),
                w == null ? null : w.masterVersion(),w == null || w.delivery() == null ? null : w.delivery().generation());
    }

    static List<Fact> kite(CanonicalObservation o) {
        var w = o.source().wire();
        var b = o.instrument();
        var c = o.clocks();
        if (!o.quality().eligible() || !b.provider().equals("kite") || !(o.body() instanceof Quote q)
                || c.source() != TimestampSource.EXCHANGE_WIRE || !c.marketAt().equals(c.exchangeAt())
                || w == null || !"KITE_V3".equals(w.protocol()) || w.masterVersion() == null || w.delivery() == null
                || !"KITE".equals(w.delivery().provider()) || w.delivery().generation() == null
                || c.receivedAt() == null || c.knownAt().isBefore(c.receivedAt()) || o.source().instanceId() == null)
            return List.of();
        var d = w.delivery();
        var src = new Source(Provider.KITE,Origin.ADMITTED_KITE,w.protocol(),b,b.canonicalId(),b.segment(),
                b.providerToken(),w.masterVersion(),b.specVersion(),d.generation(),c.marketAt().atZone(MARKET_ZONE).toLocalDate(),
                o.source().instanceId(),o.quality().referenceGeneration());
        var pos = new Position(d.frame(),d.packet(),d.component());
        var out = new ArrayList<Fact>();
        var id = o.id().toString();
        for (var g : List.of(Group.PRICE,Group.OI,Group.VOLUME,Group.DAY,Group.TRADE)) {
            var fields = new TreeMap<String,BigDecimal>();
            switch (g) {
                case PRICE -> number(fields,"PRICE",q.lastPrice());
                case OI -> {
                    if (q.openInterest() == null) continue;
                    number(fields,"OI",q.openInterest());
                    number(fields,"OI_HIGH",q.oiDayHigh());
                    number(fields,"OI_LOW",q.oiDayLow());
                }
                case VOLUME -> number(fields,"VOLUME",q.totalVolume());
                case TRADE -> {
                    if (c.lastTradeAt() == null || c.lastTradeAt().isAfter(c.marketAt())) continue;
                    number(fields,"TRADE",q.lastPrice());
                    number(fields,"LAST_QUANTITY",q.lastTradedQuantity());
                }
                case DAY -> {
                    number(fields,"OPEN",w.dayOpen());
                    number(fields,"HIGH",w.dayHigh());
                    number(fields,"LOW",w.dayLow());
                    number(fields,"CLOSE",w.close());
                    number(fields,"AVERAGE",q.averagePrice());
                    number(fields,"BUY_TOTAL",q.totalBuyQuantity());
                    number(fields,"SELL_TOTAL",q.totalSellQuantity());
                }
                default -> throw new AssertionError();
            }
            if (!fields.isEmpty()) out.add(new Fact(src,g,pos,id,g == Group.TRADE ? Clock.LAST_TRADE : Clock.EXCHANGE,
                    g == Group.TRADE ? c.lastTradeAt() : c.marketAt(),c.receivedAt(),c.knownAt(),null,
                    fields,0,List.of(),List.of(),true,null));
        }
        if (q.marketDepth() != null) out.add(new Fact(src,Group.BOOK,pos,id,Clock.EXCHANGE,c.marketAt(),c.receivedAt(),
                c.knownAt(),null,Map.of(),5,levels(q.marketDepth().bids()),levels(q.marketDepth().asks()),true,null));
        return List.copyOf(out);
    }

    private static List<DisplayedBook.Level> levels(List<Level> rows) {
        var result = new ArrayList<DisplayedBook.Level>();
        for (var level : rows)
            result.add(new DisplayedBook.Level(result.size()+1,level.price(),level.quantity(),level.orderCount()));
        return result;
    }

    /** The raw observation remains in SourceLedger. Counters here are native, with no implicit lot conversion. */
    record Evidence(String product, String disposition, Instant receipt, Instant available, Instant exchange,
                    Instant update, Instant lastTrade, Map<String,BigDecimal> fields,
                    Map<String,String> clocks, Integer disconnectReason, String bookQuality,
                    DisplayedBook.Snapshot display, String delivery, UUID generation) {}

    static Evidence evidence(DhanReference d, BigDecimal tick, ChainCutAnalytics.Display display) {
        var fields = new TreeMap<String,BigDecimal>();
        var clocks = new TreeMap<String,String>();
        Instant exchange = null, update = null;
        if (d.observations() != null) for (var obs : d.observations()) {
            var times = obs.path("clocks");
            if (times.hasNonNull("exchange")) exchange = Instant.parse(times.get("exchange").asText());
            if (times.hasNonNull("providerUpdate")) update = Instant.parse(times.get("providerUpdate").asText());
            var ex = exchange;
            obs.path("fields").fields().forEachRemaining(pair -> {
                var k = pair.getKey();
                var value = pair.getValue().get("number");
                if (value != null && !value.isNull()) {
                    require(value.isNumber());
                    fields.put(k,value.decimalValue());
                }
                String clock = k.startsWith("PRIOR_") ? "PREVIOUS_REFERENCE"
                        : k.equals("LAST_QUANTITY") ? d.lastTrade() == null ? "RECEIPT_ONLY" : "LAST_TRADE"
                        : ex != null ? "EXCHANGE" : k.equals("PRICE") && d.lastTrade() != null
                        ? "LAST_TRADE" : "RECEIPT_ONLY";
                clocks.put(k,clock);
            });
        }
        Integer reason = null;
        if (d.product().equals("DISCONNECT") && d.nativeData().hasNonNull("reason"))
            reason = Math.toIntExact(DhanReference.integer(d.nativeData().get("reason")));
        var v = d.vendor();
        if (v != null) {
            var last = d.nativeData().at("/result/providerLeg/last_price");
            if (last.isNumber()) fields.put("LAST",last.decimalValue());
            number(fields,"IV",v.iv());
            number(fields,"DELTA",v.delta());
            number(fields,"GAMMA",v.gamma());
            number(fields,"VEGA",v.vega());
            number(fields,"THETA",v.theta());
            number(fields,"OI",v.oi());
            number(fields,"PRIOR_OI",v.priorOi());
            number(fields,"VOLUME",v.volume());
            number(fields,"PRIOR_VOLUME",v.priorVolume());
            number(fields,"BID",v.bid());
            number(fields,"ASK",v.ask());
            number(fields,"BID_QUANTITY",v.bidQuantity());
            number(fields,"ASK_QUANTITY",v.askQuantity());
            number(fields,"UNDERLYING",v.underlying());
            fields.keySet().forEach(k -> clocks.put(k,"VENDOR_REFERENCE"));
        }
        String quality = null;
        DisplayedBook.Snapshot snapshot = null;
        if (d.sides().size() == 2) {
            var bid = d.sides().getFirst();
            var ask = d.sides().getLast();
            quality = DisplayedBook.quality(bid.requested(),bid.levels(),ask.levels());
            if (quality == null && tick != null && tick.signum() > 0 && display != null) {
                snapshot = DisplayedBook.measure(bid.requested(),bid.levels(),ask.levels(),tick,display.bandBps(),display.sweepUnits());
                quality = snapshot.partial() ? "PARTIAL" : "COMPLETE";
            }
        } else if (!d.sides().isEmpty()) quality = "SINGLE_SIDE";
        return new Evidence(d.product(),Integer.valueOf(806).equals(reason) ? "DENIED_806" : "REFERENCE_ONLY",
                d.receipt(),d.known(),exchange,update,d.lastTrade(),Map.copyOf(fields),Map.copyOf(clocks),
                reason,quality,snapshot,d.delivery(),d.source());
    }

    private static void number(Map<String,BigDecimal> out, String k, Number value) {
        if (value != null) out.put(k,value instanceof BigDecimal d ? d : BigDecimal.valueOf(value.longValue()));
    }

    /** Operator-pinned economic identity, never inferred from equal tokens or strike alone. */
    record Link(UUID nativeId, UUID master, long version, UUID generation, String venue, String segment,
                long token, String underlying, Binding target, Instant from, Instant until, Instant known) {
        Link {
            require(nativeId != null && master != null && version > 0 && generation != null && token > 0
                    && !venue.isBlank() && !segment.isBlank() && !underlying.isBlank() && target != null
                    && target.tickSize() != null && target.tickSize().signum() > 0
                    && target.lotSize() != null && target.lotSize() > 0 && target.underlyingId() != null
                    && from.isBefore(until) && known != null);
        }
        boolean matches(DhanReference d, JsonNode doc, Instant captured) {
            var i = doc.at("/binding/instrument");
            return nativeId.equals(d.canonical()) && master.equals(d.master()) && version == d.mapping()
                    && generation.equals(d.source()) && token == d.securityId() && segment.equals(d.segment())
                    && venue.equals(i.path("exchange").asText()) && segment.equals(i.path("segment").asText())
                    && underlying.equals(i.path("underlying").asText()) && !known.isAfter(captured)
                    && !d.receipt().isBefore(from) && d.receipt().isBefore(until) && terms(target,i);
        }
    }

    private static boolean terms(Binding b, JsonNode nativeTerms) {
        return (b.product() == Product.SPOT ? "INDEX" : b.product().name()).equals(nativeTerms.path("instrumentClass").asText())
                && Objects.equals(Objects.toString(b.expiry(),null),nativeTerms.path("expiryDate").asText(null))
                && Objects.equals(Objects.toString(b.side(),null),nativeTerms.path("optionType").asText(null))
                && nativeTerms.path("lotSize").isIntegralNumber() && b.lotSize() != null
                && nativeTerms.get("lotSize").longValue() == b.lotSize()
                && equal(b.tickSize(),nativeTerms.path("tickSize")) && equal(b.strike(),nativeTerms.path("strikePrice"));
    }

    private static boolean equal(BigDecimal value, JsonNode n) {
        return value == null ? n.isNull() : n.isNumber() && value.compareTo(n.decimalValue()) == 0;
    }

    record Review(String status, List<ProviderPolicy.Decision> groups) {}

    static Review referenceDecisions(DhanReference d, JsonNode doc, Instant captured, SourceLedger.Plan plan) {
        var links = plan.links().stream().filter(link -> link.matches(d,doc,captured)).toList();
        if (links.size() != 1) return new Review(links.isEmpty() ? "NO_DATED_LINK" : "AMBIGUOUS_LINK",List.of());
        var policy = plan.policy();
        var link = links.getFirst();
        if (captured.isBefore(d.known())) return new Review("FUTURE_KNOWLEDGE",List.of());
        var facts = dhan(d,doc,link,captured,policy.reference());
        return new Review("REFERENCE_ONLY",facts.stream().map(f -> policy.select(link.target(),f.group(),
                ProviderPolicy.Use.REFERENCE,captured,captured,facts,List.of(),null)).toList());
    }

    /** Receipt-only OI, depth and counters remain reference evidence. A trade stamp belongs to the price. */
    static List<Fact> dhan(DhanReference d, JsonNode doc, Link link, Instant captured, String reference) {
        require(link.matches(d,doc,captured) && !captured.isBefore(d.known()));
        if (d.observations().isEmpty() && d.vendor() == null) return List.of();
        var source = new Source(Provider.DHAN,Origin.DHAN_REFERENCE,d.product(),link.target,d.canonical(),
                d.segment(),d.securityId(),d.master(),d.mapping().toString(),d.source(),d.session(),
                d.source().toString(),reference);
        var e = evidence(d,null,null);
        var out = new ArrayList<Fact>();
        if (d.vendor() != null) {
            if (!e.fields.isEmpty()) out.add(new Fact(source,Group.VENDOR,new Position(0,0,0),d.delivery(),
                    Clock.REFERENCE,d.receipt(),d.receipt(),captured,link.until,e.fields,0,List.of(),List.of(),false,null));
            return List.copyOf(out);
        }
        for (var obs : d.observations()) {
            var p = position(obs.path("delivery"));
            var values = obs.path("fields");
            for (var g : Group.values()) {
                var metrics = new TreeMap<String,BigDecimal>();
                for (var entry : e.fields.entrySet()) {
                    var k = entry.getKey();
                    if (!values.has(k)) continue;
                    var family = switch (k) {
                        case "PRICE" -> Group.PRICE;
                        case "LAST_QUANTITY" -> Group.TRADE;
                        case "VOLUME" -> Group.VOLUME;
                        case "OI", "OI_HIGH", "OI_LOW" -> Group.OI;
                        case "PRIOR_CLOSE" -> Group.PREVIOUS_CLOSE;
                        case "PRIOR_OI" -> Group.PREVIOUS_OI;
                        default -> Group.DAY;
                    };
                    if (g == family) metrics.put(k,entry.getValue());
                }
                boolean trade = d.lastTrade() != null && values.has("PRICE") && d.price() != null;
                if (g == Group.TRADE && trade) metrics.put("TRADE",d.price());
                boolean book = g == Group.BOOK && values.has("BIDS") && values.has("ASKS") && d.sides().size()==2;
                if (!book && metrics.isEmpty()) continue;
                Clock clock = g == Group.PREVIOUS_CLOSE || g == Group.PREVIOUS_OI ? Clock.REFERENCE
                        : trade && (g == Group.TRADE || g == Group.PRICE && e.exchange == null) ? Clock.LAST_TRADE
                        : g != Group.TRADE && e.exchange != null ? Clock.EXCHANGE : Clock.RECEIPT;
                var at = clock == Clock.LAST_TRADE ? d.lastTrade() : clock == Clock.EXCHANGE ? e.exchange : d.receipt();
                out.add(new Fact(source,g,p,d.delivery(),clock,at,d.receipt(),captured,link.until,metrics,book ? 5 : 0,
                        book ? d.sides().getFirst().levels() : List.of(),book ? d.sides().getLast().levels() : List.of(),
                        false,at.isAfter(d.receipt()) ? "FUTURE_CLOCK" : null));
            }
        }
        return List.copyOf(out);
    }

    private static Position position(JsonNode p) {
        return new Position(DhanReference.integer(p.path("frame")),Math.toIntExact(DhanReference.integer(p.path("packet"))),
                Math.toIntExact(DhanReference.integer(p.path("component"))));
    }

    static List<Fact> hybrid(HybridReference h, Binding b, String reference) {
        var decision = h.upstream().path("decision");
        var nativeKite = decision.at("/contract/instrument");
        require(h.canonical().equals(b.canonicalId()) && b.providerToken() == h.token() && b.provider().equals("kite")
                && b.exchange().equals(nativeKite.path("exchange").asText())
                && b.segment().equals(nativeKite.path("segment").asText()) && terms(b,nativeKite));
        var facts = new ArrayList<Fact>();
        for (var group : new TreeMap<>(h.groups()).entrySet()) {
            var p = group.getValue();
            var g = Group.valueOf(group.getKey());
            var expectedUnit = switch (g) {
                case PRICE -> b.product() == Product.SPOT ? "INDEX_POINTS" : "INR";
                case DAY -> "INR";
                case OI -> "PROVIDER_SNAPSHOT_UNITS";
                case VOLUME -> "PROVIDER_CUMULATIVE_UNITS";
                case BOOK -> "INR_PROVIDER_QUANTITY_ORDERS";
                default -> throw new IllegalArgumentException("Unknown hybrid group");
            };
            require(expectedUnit.equals(p.unit()));
            var src = new Source(Provider.valueOf(p.source()),Origin.HYBRID_REFERENCE,"CURRENT_REFERENCE",b,
                    p.sourceCanonical(),p.segment(),p.securityId(),p.master(),h.policy(),p.generation(),
                    LocalDate.parse(decision.get("session").asText()),Long.toString(h.gateway()),reference);
            var clock = switch (p.clock()) {
                case "EXCHANGE" -> Clock.EXCHANGE;
                case "LAST_TRADE" -> Clock.LAST_TRADE;
                case "RECEIPT_ONLY" -> Clock.RECEIPT;
                default -> throw new IllegalArgumentException("Unknown hybrid clock");
            };
            var at = switch (clock) {
                case EXCHANGE -> Instant.parse(decision.at("/selection/selected/"+g+"/clocks/exchange").asText());
                case LAST_TRADE -> p.trade();
                default -> p.receipt();
            };
            var fields = new TreeMap<String,BigDecimal>();
            p.fields().fields().forEachRemaining(k -> {
                var n = k.getValue().path("number");
                if (n.isNumber()) fields.put(k.getKey(),n.decimalValue());
            });
            boolean book = g == Group.BOOK;
            var pos = position(p.delivery());
            facts.add(new Fact(src,g,pos,CutIdentity.hash(p.delivery()),clock,at,p.receipt(),
                    p.available().isAfter(h.acquired()) ? p.available() : h.acquired(),p.expires(),fields,book ? 5 : 0,
                    book ? DhanReference.book(p.fields().at("/BIDS/levels"),"BID",5,p.receipt(),null,true).levels() : List.of(),
                    book ? DhanReference.book(p.fields().at("/ASKS/levels"),"ASK",5,p.receipt(),null,true).levels() : List.of(),
                    false,h.replay() ? "REPLAY" : at.isAfter(p.receipt()) ? "FUTURE_CLOCK" : null));
        }
        return List.copyOf(facts);
    }

    /** Select both specialist sides for one generation. The older receipt controls freshness. */
    static Optional<Fact> specialist(List<DhanReference.Captured> scope, Link link, int capacity, Instant market,
                                     Instant knowledge, Duration maxSkew, ProviderPolicy policy) {
        require(scope.size() <= policy.maxInputs() && !link.known.isAfter(knowledge)
                && !market.isBefore(link.from) && market.isBefore(link.until));
        var pair = DhanReference.specialist(scope,link.generation,capacity,market,knowledge,maxSkew);
        if (!pair.withinSkew()) return Optional.empty();
        var b = pair.bid().observation();
        var a = pair.ask().observation();
        require(link.master.equals(b.master()) && b.mapping() == link.version && link.nativeId.equals(b.canonical())
                && link.segment.equals(b.segment()) && link.token == b.securityId()
                && !b.receipt().isBefore(link.from) && !a.receipt().isBefore(link.from));
        var src = new Source(Provider.DHAN,Origin.DHAN_REFERENCE,"DEPTH_"+capacity,link.target,b.canonical(),b.segment(),
                b.securityId(),b.master(),b.mapping().toString(),b.source(),b.session(),b.source().toString(),policy.reference());
        var latest = DhanReference.comparePosition(b,a) > 0 ? b : a;
        var oldest = latest == b ? a : b;
        var captured = pair.bid().captured().isAfter(pair.ask().captured()) ? pair.bid().captured() : pair.ask().captured();
        if (captured.isBefore(link.known)) captured=link.known;
        var bid = b.sides().getFirst();
        var ask = a.sides().getFirst();
        var until = bid.staleAt().isBefore(ask.staleAt()) ? bid.staleAt() : ask.staleAt();
        var pos = latest.delivery().split("/");
        return Optional.of(new Fact(src,Group.BOOK,new Position(Long.parseLong(pos[1]),Integer.parseInt(pos[2]),0),
                b.delivery()+"|"+a.delivery(),Clock.RECEIPT,oldest.receipt(),latest.receipt(),captured,
                until.isAfter(link.until) ? link.until : until,
                Map.of(),capacity,bid.levels(),ask.levels(),false,null));
    }
}
