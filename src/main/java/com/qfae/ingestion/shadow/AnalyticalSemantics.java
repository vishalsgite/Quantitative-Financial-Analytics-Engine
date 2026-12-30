package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

import static com.qfae.ingestion.shadow.AnalyticalContract.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.ExchangeSessionCalendar.MARKET_ZONE;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;

/** Semantic checks supplement the immutable command, grant and Kafka/SQL checks in AnalyticalRead. */
final class AnalyticalSemantics {
    private AnalyticalSemantics() {}

    static void validate(Report report,JsonNode policy) {
        var wire=report.delivery();
        check(!report.featureIngestion() && !report.predictionInputs()
                && !report.market().isAfter(report.knowledge()) && !report.knowledge().isAfter(report.asOf())
                && !report.available().isBefore(Collections.max(List.of(report.knowledge(),wire.acknowledged(),
                    wire.calculated(),wire.projected()))) && wire.offset()>=0 && wire.partition()>=0,"REPORT_TIME");
        check(!report.disposition().equals("WITHDRAWN") || report.observations().isEmpty(),"WITHDRAWN_VALUES");
        var ids=new HashSet<String>();
        var observed=new HashMap<String,JsonNode>();
        for(var m:report.observations()) {
            check(!m.identity().isBlank() && ids.add(m.identity()),"DUPLICATE_SAMPLE");
            boolean eligible=m.usage()==Usage.OBSERVED || m.usage()==Usage.DERIVED || m.usage()==Usage.MODEL_ESTIMATE;
            check(m.financialEvidence()==eligible && (!eligible || "RECONSTRUCTED".equals(report.disposition())
                    && report.permissionJournal()!=null),"INELIGIBLE_REPORT");
            var e=m.evidence();
            if(!eligible) {
                for(String key:List.of("fields","greeks","inversion","parameters","bids","asks","close","oi","volume"))
                    check(!e.has(key),"UNAVAILABLE_VALUE");
            } else if(m.usage()==Usage.OBSERVED) {
                observed(report,e);
                observed.put(m.identity(),e);
            } else if(m.usage()==Usage.MODEL_ESTIMATE) {
                // Only preceding observed leaves can be dependencies. No self/cyclic or derived edges.
                inversion(report,e,observed,policy);
            } else {
                check(e.at("/contract/underlyingId").asText().equals(report.underlying().toString())
                        && e.required("expected").equals(e.required("present"))
                        && e.get("present").asLong()>0 && !time(e,"end").isAfter(report.market()),"BAR_SCOPE");
                number(e,"close");
            }
        }
    }

    private static Instant time(JsonNode n,String key) { return Instant.parse(n.required(key).asText()); }
    private static BigDecimal number(JsonNode n,String key) {
        var v=n.required(key);
        check(v.isNumber() && Double.isFinite(v.doubleValue()),"INVALID_NUMBER");
        return v.decimalValue();
    }

    static boolean validValue(String group,BigDecimal value,BigDecimal tick) {
        return switch(group) {
            case "OI","VOLUME" -> value.signum()>=0 && value.stripTrailingZeros().scale()<=0
                    && value.compareTo(BigDecimal.valueOf(Long.MAX_VALUE))<=0;
            case "PRICE","TRADE" -> value.signum()>0 && tick!=null && tick.signum()>0
                    && value.remainder(tick).signum()==0;
            default -> false;
        };
    }

    private static void observed(Report report,JsonNode e) {
        var target=e.required("target");
        var source=e.required("source");
        var at=time(e,"at");
        check(!at.isAfter(report.market()) && !at.isAfter(time(e,"receipt"))
                && !time(e,"receipt").isAfter(time(e,"known")) && !time(e,"known").isAfter(report.knowledge())
                && time(e,"marketCut").equals(report.market()) && time(e,"knowledgeCut").equals(report.knowledge())
                && source.required("session").asText().equals(at.atZone(MARKET_ZONE).toLocalDate().toString())
                && (!e.has("expires") || report.market().isBefore(time(e,"expires"))),"OBSERVATION_CLOCK");
        var group=e.required("group").asText();
        var product=target.required("product").asText();
        check(e.required("clock").asText().equals(group.equals("TRADE")?"LAST_TRADE":"EXCHANGE")
                && e.hasNonNull("permission") && source.required("nativeId").equals(target.required("canonicalId"))
                && target.required("underlyingId").asText().equals(report.underlying().toString())
                && !target.required("specVersion").asText().isBlank()
                && ("SPOT".equals(product)?target.required("canonicalId").equals(target.required("underlyingId"))
                    && group.equals("PRICE"):target.hasNonNull("expiry") && target.path("lotSize").asInt()>0)
                && number(target,"tickSize").signum()>0,"OBSERVATION_SCOPE");
        if(product.equals("OPTION")) check(number(target,"strike").signum()>0
                && Set.of("CE","PE").contains(target.required("side").asText()),"OPTION_TERMS");
        if(group.equals("BOOK")) {
            int depth=e.required("depth").asInt();
            check(Set.of(5,20,200).contains(depth) && e.required("fields").isEmpty()
                    && !e.required("bids").isEmpty() && !e.required("asks").isEmpty(),"BOOK_SCOPE");
        } else {
            var fields=e.required("fields");
            check(fields.size()==1 && validValue(group,number(fields,group),number(target,"tickSize")),"OBSERVATION_UNIT");
        }
    }

    private static JsonNode price(Map<String,JsonNode> leaves,JsonNode model,String name,String product) {
        var ref=leaves.get(model.required(name).asText());
        check(ref!=null && "PRICE".equals(ref.path("group").asText()) && "INR".equals(ref.path("unit").asText())
                && product.equals(ref.at("/target/product").asText()),"PRICE_DEPENDENCY");
        return ref;
    }

    private static void inversion(Report r,JsonNode e,Map<String,JsonNode> leaves,JsonNode policy) {
        var option=price(leaves,e,"option","OPTION");
        var spot=price(leaves,e,"spot","SPOT");
        var terms=option.required("target");
        var p=e.required("parameters");
        var input=parse(bytes(p),BlackScholesFormula.Input.class);
        boolean fixed=input.model()==BLACK_76;
        var coord=fixed?price(leaves,e,"future","FUTURE"):spot;
        var expiry=time(e,"expiry");
        check("exchange-last-private-v1".equals(e.path("method").asText())
                && (fixed || !e.hasNonNull("future")) && (!fixed || input.yield()==0
                    && coord.at("/target/expiry").equals(terms.required("expiry")))
                && expiry.atZone(MARKET_ZONE).toLocalDate().toString().equals(terms.path("expiry").asText())
                && terms.required("canonicalId").equals(e.required("instrument"))
                && input.call()==terms.path("side").asText().equals("CE")
                && input.strike()==terms.path("strike").asDouble()
                && input.underlying()==coord.at("/fields/PRICE").asDouble()
                && input.time()>0 && input.time()==HistoryPricing.years(r.market(),expiry),"VALUATION_COORDINATE");
        for(var d:List.of(spot,coord)) for(String k:List.of("/at","/policy","/mode","/target/exchange",
                "/source/reference","/source/session")) check(d.at(k).equals(option.at(k)),"PRICE_ALIGNMENT");
        var iv=e.required("inversion");
        double sigma=number(iv,"impliedVolatility").doubleValue();
        check(sigma==0?"ZERO_VOL_LIMIT".equals(iv.path("status").asText()):
                sigma>0 && "CONVERGED".equals(iv.path("status").asText()),"IV_DOMAIN");
        if(policy.hasNonNull("model")) check(p.required("model").equals(policy.get("model"))
                && "INR".equals(policy.path("currency").asText()) && sigma<=number(policy,"volMax").doubleValue()
                && (sigma==0 || sigma>=number(policy,"volMin").doubleValue()),"IV_POLICY");
        var mark=BlackScholesFormula.prepare(input).evaluate(sigma);
        double target=number(iv,"targetPremium").doubleValue();
        check(target==option.at("/fields/PRICE").asDouble() && target>0
                && Math.abs(mark.price()-number(iv,"repricedPremium").doubleValue())<=Math.ulp(target)+Math.ulp(mark.price())
                && Math.abs(mark.price()-target-number(iv,"finalPriceResidual").doubleValue())<=Math.ulp(target)+Math.ulp(mark.price()),
                "IV_REPRICE");
        if(mark.greeks()!=null) {
            var expected=JSON.valueToTree(mark.greeks());
            expected.fields().forEachRemaining(x->check(number(e.required("greeks"),x.getKey()).doubleValue()
                    ==x.getValue().doubleValue(),"GREEK_RECONCILIATION"));
        } else check(!e.has("greeks") || e.get("greeks").isEmpty(),"UNDEFINED_GREEKS");
    }
}
