package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Lossless reference evidence. No conversion into a Kite tick, trade or executable chain input. */
public record DhanReference(String delivery, String product, UUID master, UUID source, LocalDate session,
                            UUID canonical, String segment, Long securityId, Long mapping,
                            Instant receipt, Instant known, Instant lastTrade, BigDecimal price, Long oi, Long volume,
                            List<BookSide> sides, VendorLeg vendor, JsonNode observations, JsonNode nativeData) {
    public record BookSide(String side, int requested, Instant receipt, Instant staleAt,
                           List<DisplayedBook.Level> levels) {
        public boolean partial() { return levels.size() != requested; }
    }

    /** Vendor conventions only. No assumption that vendor IV is a decimal or theta is annual. */
    public record VendorLeg(LocalDate expiry, BigDecimal strike, String right, BigDecimal underlying,
                            BigDecimal iv, BigDecimal delta, BigDecimal gamma, BigDecimal theta, BigDecimal vega,
                            Long oi, Long priorOi, Long volume, Long priorVolume, BigDecimal bid, BigDecimal ask,
                            Long bidQuantity, Long askQuantity) {}

    public boolean analyticsEligible() { return false; }

    /** Inspect a single specialist generation. Per-side snapshots have independent expiry.
     * A frame/packet position is a broker transport observation, never an exchange sequence.
     * Empty and shrinking sides explicitly replace their predecessors.
     */
    public record Captured(DhanReference observation, Instant captured) {}
    public record Pair(Captured bid, Captured ask, boolean withinSkew) {
        public boolean analyticsEligible() { return false; }
    }

    public static Pair specialist(List<Captured> scope, UUID activeSource, int capacity, Instant cut,
                                  java.time.Duration maxSkew) {
        return specialist(scope,activeSource,capacity,cut,cut,maxSkew);
    }

    public static Pair specialist(List<Captured> scope, UUID activeSource, int capacity, Instant cut,
                                  Instant knowledge, java.time.Duration maxSkew) {
        require((capacity==20 || capacity==200) && !maxSkew.isNegative() && !knowledge.isBefore(cut));
        var day = cut.atZone(com.qfae.instrument.client.MarketDataCalendarClient.IST_ZONE).toLocalDate();
        DhanReference first = null;
        var byDelivery = new java.util.TreeMap<String,Captured>();
        var latest = new java.util.HashMap<String,Captured>();
        for (var item : scope) {
            DhanReference d = item.observation;
            if (knowledge.isBefore(item.captured) || knowledge.isBefore(d.known) || cut.isBefore(d.receipt)) continue;
            require(item.captured.compareTo(d.known)>=0 && activeSource.equals(d.source) && d.sides.size()==1);
            if (!day.equals(d.session)) continue;
            if (first==null) first=d;
            var side=d.sides.getFirst();
            require(side.requested==capacity && d.canonical.equals(first.canonical) && d.session.equals(first.session)
                    && d.master.equals(first.master) && d.mapping.equals(first.mapping) && d.segment.equals(first.segment)
                    && d.securityId.equals(first.securityId));
            // Keep all receipts in the ledger. Only reduce identical deliveries inside this knowledge prefix.
            byDelivery.merge(d.delivery,item,(a,b) -> {
                require(a.observation.equals(b.observation));
                return a.captured.isAfter(b.captured) ? b : a;
            });
        }
        for (var item : byDelivery.values()) {
            var d=item.observation;
            var side=d.sides.getFirst();
            var old=latest.get(side.side);
            if (old==null || comparePosition(d,old.observation)>0) latest.put(side.side,item);
        }
        latest.values().removeIf(x -> !cut.isBefore(x.observation.sides.getFirst().staleAt));
        var bid=latest.get("BID");
        var ask=latest.get("ASK");
        return new Pair(bid,ask,bid!=null && ask!=null && java.time.Duration
                .between(bid.observation.receipt,ask.observation.receipt).abs().compareTo(maxSkew)<=0);
    }

    public static List<DisplayedBook.Band> bands(Pair pair, BigDecimal tick, BigDecimal bandBps, long sweep) {
        if (!pair.withinSkew || pair.bid == null || pair.ask == null) return List.of();
        var bid = pair.bid.observation.sides.getFirst();
        var ask = pair.ask.observation.sides.getFirst();
        require("BID".equals(bid.side) && "ASK".equals(ask.side) && bid.requested == ask.requested);
        return DisplayedBook.bands(bid.requested,bid.levels,ask.levels,tick,bandBps,sweep);
    }

    static int comparePosition(DhanReference a,DhanReference b) {
        String[] x=a.delivery.split("/"), y=b.delivery.split("/");
        int order=Long.compare(Long.parseLong(x[1]),Long.parseLong(y[1]));
        if (order==0) order=Long.compare(Long.parseLong(x[2]),Long.parseLong(y[2]));
        require(order!=0 && order*a.receipt.compareTo(b.receipt)>=0);
        return order;
    }

    public static DhanReference decode(JsonNode doc, int expectedSchema, String key) {
        require(expectedSchema == 1 || expectedSchema == 2);
        require(integer(doc.path("schema")) == expectedSchema && "DHAN".equals(text(doc,"provider"))
                && doc.path("analyticsEligible").isBoolean() && !doc.path("analyticsEligible").booleanValue());
        String delivery = text(doc,"delivery");
        String product = text(doc,"product");
        Instant receipt = Instant.parse(text(doc,"receipt"));
        UUID source = UUID.fromString(text(doc,"sourceId"));
        UUID master = UUID.fromString(text(doc,"master"));
        JsonNode b = doc.path("binding");
        UUID canonical = b.isObject() ? UUID.fromString(text(b,"canonical")) : null;
        require((canonical == null ? delivery : canonical.toString()).equals(key));
        Long version = canonical == null ? null : integer(b.path("version"));
        String segment = canonical == null ? null : text(b.path("key"),"segment");
        Long security = canonical == null ? null : integer(b.at("/key/securityId"));
        JsonNode data = doc.path("data"), observations = doc.path("observations");
        boolean split = product.equals("REFERENCE") || product.equals("DEPTH");
        require(observations.isArray() && !data.isMissingNode()
                && (split ? observations.size() == 2 : observations.size() <= 1));
        var books = new ArrayList<BookSide>();
        BigDecimal price = null;
        Long oi = null, volume = null;
        Instant trade = null, known = receipt;
        VendorLeg vendor = null;
        for (int component=0; component<observations.size(); component++) {
            var member = observations.get(component);
            var scope = member.path("scope");
            if (split) {
                boolean previous = product.equals("REFERENCE");
                String kind = previous ? component == 0 ? "PREVIOUS_CLOSE" : "PREVIOUS_OI"
                        : component == 0 ? "DEPTH" : "LAST_PRICE";
                var keys = previous ? component == 0 ? List.of("PRIOR_CLOSE") : List.of("PRIOR_OI")
                        : component == 0 ? List.of("BIDS","ASKS") : List.of("PRICE");
                require(kind.equals(text(member,"kind")) && member.path("fields").size() == keys.size()
                        && keys.stream().allMatch(k -> member.path("fields").has(k))
                        && observations.get(0).path("scope").equals(scope)
                        && observations.get(0).path("clocks").equals(member.path("clocks")));
            } else if (member.hasNonNull("kind")) require(product.equals(text(member,"kind")));
            if (scope.hasNonNull("role")) require("LIVE".equals(text(scope,"role")));
            require(canonical != null && text(scope,"canonical").equals(key)
                    && text(scope,"master").equals(master.toString()) && text(scope,"segment").equals(segment)
                    && integer(scope.path("securityId")) == security);
            var clocks = member.path("clocks");
            known = Instant.parse(text(clocks,"knownAt"));
            require(!known.isBefore(receipt) && receipt.equals(Instant.parse(text(clocks,"receipt")))
                    && source.toString().equals(text(scope,"generation"))
                    && text(scope,"provider").equals("DHAN") && text(doc,"tradingDate").equals(text(scope,"session")));
            var pos = member.path("delivery");
            require(text(pos,"provider").equals("DHAN") && text(pos,"generation").equals(source.toString()));
            require(delivery.equals("v1:DHAN:" + source + ":" + integer(pos.path("frame"))
                    + ":" + integer(pos.path("packet")) + ":0") && integer(pos.path("component")) == component);
            if (!product.equals("REFERENCE") && clocks.hasNonNull("lastTrade")) trade = Instant.parse(text(clocks,"lastTrade"));
            var fields = member.path("fields");
            var p = fields.at("/PRICE/number");
            if (!p.isMissingNode() && !p.isNull()) price = decimal(p);
            if (fields.path("OI").hasNonNull("number")) oi = integer(fields.at("/OI/number"));
            if (fields.path("VOLUME").hasNonNull("number")) volume = integer(fields.at("/VOLUME/number"));
            for (String side : List.of("BID","ASK")) {
                var levels = fields.at("/" + side + "S/levels");
                if (levels.isArray()) books.add(book(levels, side, 5, receipt, null, expectedSchema == 2));
            }
        }
        if (observations.isEmpty() && product.equals("CHAIN")) {
            require(canonical != null && delivery.startsWith(source + "/"));
            JsonNode result = data.path("result"), leg = result.path("providerLeg");
            var instrument = b.path("instrument");
            String right = text(result,"side");
            var expiry = LocalDate.parse(text(data.path("request"),"Expiry"));
            BigDecimal strike = decimal(result.path("strike"));
            require((right.equals("CE") || right.equals("PE")) && right.equals(text(instrument,"optionType"))
                    && strike.compareTo(decimal(instrument.path("strikePrice"))) == 0
                    && expiry.equals(LocalDate.parse(text(instrument,"expiryDate")))
                    && leg.isObject() && (!leg.hasNonNull("security_id") || leg.path("security_id").asText().equals(security.toString())));
            var g = leg.path("greeks");
            vendor = new VendorLeg(expiry,strike,right,optional(result,"underlyingPrice"),optional(leg,"implied_volatility"),
                    optional(g,"delta"),optional(g,"gamma"),optional(g,"theta"),optional(g,"vega"),
                    count(leg,"oi"),count(leg,"previous_oi"),count(leg,"volume"),count(leg,"previous_volume"),
                    optional(leg,"top_bid_price"),optional(leg,"top_ask_price"),count(leg,"top_bid_quantity"),
                    count(leg,"top_ask_quantity"));
        } else if (product.startsWith("DEPTH_")) {
            String side = text(data,"side");
            int cap = Math.toIntExact(integer(data.path("capacity")));
            require(canonical != null && (cap == 20 || cap == 200) && ("BID".equals(side) || "ASK".equals(side))
                    && product.equals("DEPTH_" + cap + "_" + side) && delivery.startsWith(source + "/"));
            String[] position = delivery.split("/",-1);
            require(position.length==3 && Long.parseLong(position[1])>=0 && Long.parseLong(position[2])>=0);
            Instant stale = Instant.parse(text(data,"staleAt"));
            require(stale.isAfter(receipt));
            books.add(book(data.path("levels"), side, cap, receipt, stale, true));
        }
        return new DhanReference(delivery, product, master, source, LocalDate.parse(text(doc,"tradingDate")),
                canonical, segment, security, version, receipt, known, trade, price, oi, volume,
                List.copyOf(books), vendor, observations.deepCopy(), data.deepCopy());
    }

    static BookSide book(JsonNode values, String side, int capacity, Instant at, Instant stale, boolean wide) {
        require(values.isArray() && values.size() <= capacity);
        var levels = new ArrayList<DisplayedBook.Level>();
        for (var row : values) {
            int rank = levels.size()+1;
            if (capacity != 5) require(integer(row.path("rank")) == rank);
            long quantity = integer(row.path("quantity"));
            long orders = integer(row.path(capacity == 5 ? "orderCount" : "orders"));
            require(quantity <= (wide ? 0xffff_ffffL : Integer.MAX_VALUE) && orders <= 0xffff_ffffL);
            levels.add(new DisplayedBook.Level(rank,decimal(row.path("price")),quantity,orders));
        }
        return new BookSide(side,capacity,at,stale,List.copyOf(levels));
    }

    private static BigDecimal optional(JsonNode n,String name) {
        return n.hasNonNull(name) ? decimal(n.path(name)) : null;
    }

    private static Long count(JsonNode n,String name) {
        return n.hasNonNull(name) ? integer(n.path(name)) : null;
    }

    private static BigDecimal decimal(JsonNode n) {
        require(n.isNumber() && (!(n.isDouble() || n.isFloat()) || Double.isFinite(n.doubleValue())));
        return n.decimalValue();
    }

    static String text(JsonNode doc, String name) {
        var n = doc.path(name);
        require(n.isTextual() && !n.textValue().isBlank());
        return n.textValue();
    }

    static long integer(JsonNode value) {
        require(value.isIntegralNumber() && value.canConvertToLong() && value.longValue() >= 0);
        return value.longValue();
    }

    static void require(boolean valid) {
        if (!valid) throw new IllegalArgumentException("Incompatible upstream evidence");
    }
}
