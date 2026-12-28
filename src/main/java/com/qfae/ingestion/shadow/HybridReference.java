package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

import static com.qfae.ingestion.shadow.DhanReference.*;

/** A current-reference decision never satisfies an analytical source proof. */
public record HybridReference(long decisionId, boolean replay, String policy, String calendar,
                              long gateway, UUID canonical, long token, Instant acquired,
                              Map<String, Pick> groups, JsonNode upstream) {
    public record Pick(String source, String unit, String clock, UUID generation, UUID sourceCanonical, UUID master, String segment,
                       long securityId, Instant receipt, Instant available, Instant trade,
                       Instant expires, JsonNode delivery, JsonNode fields) {}

    public static HybridReference decode(JsonNode envelope, UUID canonical, long token, String policy, Instant acquired) {
        var d = envelope.path("decision");
        require(integer(d.path("schema"))==1 && text(d,"purpose").equals("CURRENT_REFERENCE")
                && text(d,"continuity").equals("UNPROVEN") && text(d,"policy").equals(policy)
                && integer(d.path("token"))==token && token>0 && envelope.path("replay").isBoolean());
        for (String flag : Set.of("analyticsEligible","candleEligible"))
            require(d.path(flag).isBoolean() && !d.get(flag).booleanValue());
        var nativeKite = d.at("/contract/instrument");
        require(canonical.toString().equals(text(nativeKite,"canonicalInstrumentId")));
        var selected = d.at("/selection/selected");
        boolean replay = envelope.get("replay").booleanValue();
        require(selected.isObject() && envelope.path("currentPriceEligible").isBoolean()
                && envelope.path("currentPriceEligible").booleanValue()==(!replay && selected.has("PRICE")));
        var result = new TreeMap<String,Pick>();
        selected.fields().forEachRemaining(entry -> {
            require(Set.of("PRICE","VOLUME","DAY","OI","BOOK").contains(entry.getKey()));
            var item = entry.getValue();
            JsonNode scope = item.path("scope"), delivery = item.path("delivery"), clocks = item.path("clocks");
            String provider = text(item,"source");
            require(Set.of("KITE","DHAN").contains(provider) && provider.equals(text(scope,"provider"))
                    && provider.equals(text(delivery,"provider")) && "LIVE".equals(text(scope,"role"))
                    && text(scope,"generation").equals(text(delivery,"generation"))
                    && text(d,"session").equals(text(scope,"session")));
            var sourceCanonical = UUID.fromString(text(scope,"canonical"));
            var master = UUID.fromString(text(scope,"master"));
            if ("KITE".equals(provider)) {
                require(canonical.equals(sourceCanonical) && integer(scope.path("securityId"))==token
                        && text(nativeKite,"segment").equals(text(scope,"segment"))
                        && java.util.stream.StreamSupport.stream(d.at("/contract/bindings").spliterator(),false)
                             .anyMatch(binding -> master.toString().equals(text(binding,"version"))));
            } else {
                // The provider canonical IDs are intentionally independent.
                var b = d.path("dhanBinding");
                var instrument = b.path("instrument");
                var session = d.path("dhanSession");
                require(sourceCanonical.toString().equals(text(b,"canonical"))
                        && text(scope,"generation").equals(text(session,"source"))
                        && master.toString().equals(text(session,"roster"))
                        && text(scope,"segment").equals(text(b.path("key"),"segment"))
                        && text(scope,"segment").equals(text(instrument,"segment"))
                        && integer(scope.path("securityId"))==integer(b.at("/key/securityId"))
                        && text(instrument,"instrumentClass").equals(text(nativeKite,"instrumentClass"))
                        && instrument.path("expiryDate").equals(nativeKite.path("expiryDate"))
                        && instrument.path("optionType").equals(nativeKite.path("optionType"))
                        && integer(instrument.path("lotSize"))==integer(nativeKite.path("lotSize")));
                for (String field : Set.of("tickSize","strikePrice")) {
                    var left=instrument.path(field);
                    var right=nativeKite.path(field);
                    require(left.isNumber() && right.isNumber() && left.decimalValue().compareTo(right.decimalValue())==0
                            || field.equals("strikePrice") && left.isNull() && right.isNull());
                }
                if ("NSE_FNO".equals(text(scope,"segment")))
                    require(text(instrument,"underlying").equals(text(nativeKite,"underlying")));
                if ("NSE_EQ".equals(text(scope,"segment")))
                    require(text(instrument,"tradingSymbol").equals(text(nativeKite,"tradingSymbol")));
            }
            Instant receipt=Instant.parse(text(clocks,"receipt"));
            Instant known=Instant.parse(text(clocks,"knownAt"));
            Instant trade=clocks.hasNonNull("lastTrade") ? Instant.parse(text(clocks,"lastTrade")) : null;
            Instant expires=Instant.parse(text(item,"expiresAt"));
            String clock=text(item,"clock");
            require(!known.isBefore(receipt) && !expires.isBefore(receipt));
            if ("LAST_TRADE".equals(clock)) require("PRICE".equals(entry.getKey()) && trade!=null && !trade.isAfter(receipt));
            result.put(entry.getKey(),new Pick(provider,text(item,"unit"),clock,UUID.fromString(text(scope,"generation")),
                    sourceCanonical,master,text(scope,"segment"),integer(scope.path("securityId")),receipt,known,trade,expires,
                    delivery.deepCopy(),item.path("fields").deepCopy()));
        });
        return new HybridReference(integer(envelope.path("decisionId")),replay,policy,text(d,"calendar"),
                integer(d.path("gateway")),canonical,token,acquired,Map.copyOf(result),envelope.deepCopy());
    }

    public boolean current(String group, Instant at) {
        var pick=groups.get(group);
        return !replay && pick!=null && !at.isBefore(acquired) && !at.isBefore(pick.available) && at.isBefore(pick.expires)
                && at.atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate()
                    .equals(LocalDate.parse(upstream.at("/decision/session").asText()));
    }

    public boolean analyticsEligible() { return false; }
}
