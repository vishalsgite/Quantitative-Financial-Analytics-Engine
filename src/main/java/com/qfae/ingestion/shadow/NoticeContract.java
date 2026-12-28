package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.util.*;

import static com.qfae.ingestion.shadow.DhanReference.*;

/** MBDC market_notice v1. A pin is evidence of an upstream decision, never an analytical lease. */
final class NoticeContract {
    private NoticeContract() {}
    private static final Set<String> ROOTS = Set.of("HALT","NO_TRADE","UNKNOWN");
    private static final Set<String> CHANGES = Set.of("CORRECT","RESUME","WITHDRAW");
    private static final ObjectMapper PROPOSAL = new ObjectMapper();

    static void authority(JsonNode doc, boolean review) {
        for (var flag : List.of("analyticsEligible","currentQuoteEligible")) {
            if (review || doc.has(flag)) require(doc.path(flag).isBoolean() && !doc.get(flag).booleanValue());
        }
    }

    static Instant instant(JsonNode node,String field) {
        return Instant.parse(text(node,field));
    }

    static void status(JsonNode n, boolean calendar, boolean first) {
        text(n,"source");
        text(n,"actor");
        if (calendar) {
            LocalDate.parse(text(n,"day"));
            var state = text(n,"state");
            require(Set.of("SCHEDULED","CLOSED","UNRESOLVED").contains(state));
            boolean open = state.equals("SCHEDULED");
            require(n.hasNonNull("opens")==open && n.hasNonNull("closes")==open);
            boolean auction = n.hasNonNull("auction_end");
            require(auction == n.hasNonNull("confirmation_end") && (!auction || open));
            if (open) {
                var close = LocalTime.parse(text(n,"closes"));
                require(LocalTime.parse(text(n,"opens")).isBefore(close));
                if (auction) {
                    var end = LocalTime.parse(text(n,"auction_end"));
                    require(close.isBefore(end) && !end.isAfter(LocalTime.parse(text(n,"confirmation_end"))));
                }
            }
            return;
        }
        var action = text(n,"action");
        var event = instant(n,"event_at");
        var received = instant(n,"received_at");
        var start = instant(n,"starts_at");
        var end = n.hasNonNull("ends_at") ? instant(n,"ends_at") : null;
        require(n.has("canonical") && n.has("ends_at") && n.has("predecessor")
                && Set.of("NSE_FNO","NSE_EQUITY").contains(text(n,"segment"))
                && (first ? ROOTS : CHANGES).contains(action)
                && !start.isAfter(event) && !event.isAfter(received) && !received.isAfter(instant(n,"known_at"))
                && (end == null || start.isBefore(end) && !end.isAfter(event))
                && (!action.equals("HALT") || end == null)
                && (!action.equals("NO_TRADE") || end != null && n.hasNonNull("canonical"))
                && (!action.equals("RESUME") || event.equals(end)));
    }

    static void successor(String kind,JsonNode prior,JsonNode next) {
        if (kind.equals("SESSION_STATUS")) {
            JsonNode a=prior.get("status"), b=next.get("status");
            for (String key : List.of("segment","source","canonical","incident"))
                require(a.path(key).equals(b.path(key)));
            require(!"WITHDRAW".equals(text(a,"action")));
            if ("RESUME".equals(text(b,"action")))
                require(Set.of("HALT","CORRECT").contains(text(a,"action")) && a.path("ends_at").isNull()
                        && instant(a,"starts_at").equals(instant(b,"starts_at")));
            if ("WITHDRAW".equals(text(b,"action")))
                require(a.path("starts_at").equals(b.path("starts_at")) && a.path("ends_at").equals(b.path("ends_at")));
        }
        if (kind.equals("HISTORY") || kind.equals("QUARANTINE")) {
            require(!("WITHDRAW".equals(text(prior,"action")) && "WITHDRAW".equals(text(next,"action"))));
            require(text(prior,"policy").equals(text(next,"policy")));
        }
    }

    static void review(JsonNode doc,String kind,boolean withdrawal) {
        var request = doc.get("request");
        var verdict = doc.get("review");
        require(text(verdict,"id").equals(text(doc,"id")) && !text(doc,"root").equals(text(doc,"id"))
                && !text(doc,"predecessor").equals(text(doc,"id"))
                && !instant(verdict,"detected_at").isAfter(instant(verdict,"decided_at"))
                && !instant(request,"published").isAfter(instant(request,"received"))
                && !instant(request,"bucket").isAfter(instant(request,"published")));
        text(request,"amendment");
        if (!withdrawal) text(doc,"calendar");
        if (kind.equals("HISTORY")) {
            require(integer(request.path("conflict"))>0 && !request.hasNonNull("price")
                    && !request.hasNonNull("cumulative") && !request.hasNonNull("oi"));
            // Fixed conflicts are hashed over rejected::text in the producer database.
            // Neither that byte string nor the original outbox bytes accompany this notice.
            return;
        }
        require("KITE".equals(text(request,"source")) && !request.hasNonNull("conflict")
                && request.path("price").isNumber() && request.get("price").decimalValue().signum()>0);
        integer(request.path("cumulative"));
        if (request.hasNonNull("oi")) integer(request.path("oi"));
        require(proposalHash(request,text(doc,"policy")).equals(text(verdict,"replacement_hash")));
        if (!withdrawal) {
            var start = instant(request,"bucket");
            var exchange = instant(doc,"exchangeTime");
            UUID.fromString(text(doc,"owner"));
            require(text(doc,"delivery").startsWith("v1:KITE:") && doc.path("reasons").isArray()
                    && !doc.path("reasons").isEmpty() && !exchange.isBefore(start)
                    && exchange.isBefore(start.plusSeconds(60)) && !exchange.isAfter(instant(doc,"receipt"))
                    && !instant(doc,"receipt").isAfter(instant(doc,"availableAt")));
        }
    }

    static String proposalHash(JsonNode request, String policy) {
        var body=PROPOSAL.createObjectNode();
        for (String k : List.of("id","purpose","root","predecessor","amendment","source","published",
                "received","canonical","token","bucket","conflict","price","cumulative","oi"))
            body.set(k,request.required(k));
        require(body.size()==request.size());
        try {
            String value = PROPOSAL.writeValueAsString(body);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(
                    (value + "|" + value + "|" + policy).getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException | com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("Could not validate notice digest",e);
        }
    }
}
