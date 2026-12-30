package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** Private analytical inventory with an explicit allowlist for numeric evidence.
 * A block reference describes custody. It never grants access to arbitrary nested values. */
final class AnalyticalContract {
    private AnalyticalContract() {}
    enum Usage { OBSERVED, DERIVED, CONDITIONAL_RISK_NEUTRAL, MODEL_ESTIMATE, CALIBRATION_ONLY,
                 REFERENCE_ONLY, HYPOTHETICAL, EVALUATION_ONLY, UNAVAILABLE, WITHDRAWN }

    record Block(String domain,String pointer,String digest,Usage usage,String reason) {}
    record Metric(String identity,Usage usage,boolean financialEvidence,String status,JsonNode evidence) {}
    record Report(String schema,UUID series,String view,UUID underlying,String digest,String predecessor,
                  UUID revision,UUID cause,Instant market,Instant knowledge,Instant asOf,Instant available,
                  AnalyticalRead.Delivery delivery,String replay,String formula,String calculationPolicy,
                  String resultHash,String disposition,String manifest,String permissionJournal,
                  boolean featureIngestion,boolean predictionInputs,List<Metric> observations,List<Block> sections) {}

    // The supplied node can contain evaluation-only branches. Never forward the whole node.
    private static ObjectNode select(JsonNode n,String... keys) {
        var out=JSON.createObjectNode();
        for(var key:keys) if(n.hasNonNull(key)) out.set(key,n.get(key));
        return out;
    }

    private static void reference(List<Block> blocks,JsonNode data,String name,String pointer,Usage usage) {
        var node=data.at(pointer);
        if(!node.isMissingNode() && !node.isNull() && !node.isEmpty())
            blocks.add(new Block(name,"/reconstruction"+pointer,digest(bytes(node)),usage,"PRIVATE_REFERENCE_ONLY"));
    }

    static byte[] describe(AnalyticalRead.Head head,AnalyticalRead.Query query,JsonNode source) throws IOException {
        var input=JSON.readTree(head.input());
        var job=input.has("calculation")?input.required("calculation"):input;
        var limits=query.settings().limits();
        var market=Instant.parse(source.required("market").asText());
        var known=Instant.parse(source.required("knowledge").asText());
        var data=source.path("reconstruction");
        var authority=source.path("authority");
        var method=source.required("formula").asText();
        var state=source.required("disposition").asText();
        boolean withdrawn="WITHDRAWN".equals(state);
        check("private-history-v1".equals(method) && head.digest().equals(source.required("digest").asText())
                && limits.view().name().equals(source.path("view").asText())
                && query.series().toString().equals(source.path("series").asText())
                && !known.isAfter(query.knowledge()) && !market.isAfter(known)
                && withdrawn==job.required("withdraw").booleanValue()
                && withdrawn==!source.hasNonNull("reconstruction"),"REPORT_SCOPE");
        var samples=new ArrayList<Metric>();
        boolean approved=authority.hasNonNull("journal") && "RECONSTRUCTED".equals(state);
        if(!withdrawn) {
            for(var bar:data.path("bars")) {
                check(limits.root().toString().equals(bar.at("/contract/underlyingId").asText())
                        && !Instant.parse(bar.required("end").asText()).isAfter(market),"REPORT_BAR");
                boolean eligible=approved && !bar.hasNonNull("reason") && bar.path("present").asInt()>0
                        && bar.required("expected").equals(bar.required("present")) && bar.path("close").isNumber();
                var out=select(bar,"contract","expiry","source","frame","session","start","end","expected","present","origin");
                if(eligible) {
                    out.setAll(select(bar,"open","high","low","close"));
                    if(!"SPOT".equals(bar.at("/contract/product").asText())) out.setAll(select(bar,"oi","volume","volumeStatus"));
                }
                samples.add(new Metric(bar.required("id").asText(),eligible?Usage.DERIVED:Usage.UNAVAILABLE,eligible,
                        eligible?"APPROVED_BAR":bar.path("reason").asText("INCOMPLETE_OR_UNVERIFIED"),out));
            }
            var dependencies=new HashSet<String>();
            int lane=0;
            for(var d:authority.path("fields")) {
                var identity=d.required("id").asText();
                var fact=d.at("/selected/fact");
                var side=select(d,"target","group","mode","policy","transition","marketCut","knowledgeCut");
                var units=input.at("/fields/lanes/"+(lane++));
                check(d.at("/target/canonicalId").equals(units.path("instrument")) &&
                        d.required("group").equals(units.path("group")),"FIELD_LINEAGE");
                side.setAll(select(units,"unit","counter"));
                var status=d.required("reason").asText();
                var valid=approved && "PRIVATE_ANALYSIS".equals(d.path("use").asText())
                        && limits.root().toString().equals(d.at("/target/underlyingId").asText())
                        && d.at("/selected/grant").isTextual() && !fact.hasNonNull("issue")
                        && fact.path("continuous").asBoolean() && "MBDC_ANALYTICAL".equals(fact.at("/source/origin").asText())
                        && !Instant.parse(fact.required("at").asText()).isAfter(market)
                        && !Instant.parse(fact.required("known").asText()).isAfter(known);
                if(valid) {
                    dependencies.add(identity);
                    side.put("permission",d.at("/selected/grant").textValue());
                    side.setAll(select(fact,"position","delivery","clock","at","receipt","known","expires","fields","depth"));
                    if("BOOK".equals(d.required("group").asText())) {
                        side.setAll(select(fact,"bids","asks"));
                    }
                    side.set("source",select(fact.path("source"),"nativeId","token","provider","master","capability","generation","mapping","session","reference"));
                }
                samples.add(new Metric(identity,valid?Usage.OBSERVED:
                        status.contains("WITHDRAW")?Usage.WITHDRAWN:Usage.UNAVAILABLE,valid,status,side));
            }
            for(var price:authority.path("prices")) {
                var out=select(price,"method","instrument","expiry","option","spot","future","bookStatus");
                boolean complete="INVERTED".equals(price.path("status").asText()) && price.at("/mark/iv/success").asBoolean()
                        && "exchange-last-private-v1".equals(price.path("method").asText())
                        && dependencies.contains(price.path("option").asText()) && dependencies.contains(price.path("spot").asText())
                        && (!"BLACK_76".equals(price.at("/mark/input/model").asText())
                            || dependencies.contains(price.path("future").asText()));
                if(complete) {
                    out.set("parameters",select(price.at("/mark/input"),"model","call","underlying","strike","time","rate","yield"));
                    out.set("inversion",select(price.at("/mark/iv"),"impliedVolatility","status","iterations",
                            "finalPriceResidual","halfTickVolatilityUncertainty","targetPremium","repricedPremium"));
                    out.set("greeks",select(price.at("/mark/inversionCheck/greeks"),"delta","gamma","theta","vega","rho","vanna","volga","charm"));
                }
                samples.add(new Metric(digest(bytes(price)),complete?Usage.MODEL_ESTIMATE:Usage.UNAVAILABLE,complete,
                        complete?"OWN_PREMIUM_INVERSION":price.path("status").asText("MISSING_INPUT"),out));
            }
        }
        check(samples.size()<=limits.maxRows(),"REPORT_ROWS");
        var blocks=new ArrayList<Block>();
        for(var name:List.of("chains","windows","relative","positioning","liquidity","volatility","exposure",
                "exchange","analytics","portfolio","research")) {
            var node=data.path(name);
            boolean present=!node.isMissingNode() && !node.isNull() && !node.isEmpty();
            Usage usage=switch(name) {
                case "exposure","portfolio" -> Usage.HYPOTHETICAL;
                case "exchange" -> Usage.REFERENCE_ONLY;
                case "chains","research","volatility","analytics" -> Usage.EVALUATION_ONLY;
                default -> Usage.DERIVED;
            };
            blocks.add(new Block(name,"/reconstruction/"+name,present?digest(bytes(node)):null,
                    withdrawn?Usage.WITHDRAWN:present?usage:Usage.UNAVAILABLE,
                    withdrawn?"WITHDRAWN":present?"REFERENCE_ONLY_MIXED_CONTENT":"NOT_SUPPLIED"));
        }
        if(!withdrawn) {
            reference(blocks,data,"technical","/analytics/intervals",Usage.DERIVED);
            reference(blocks,data,"profile","/analytics/profiles",Usage.DERIVED);
            reference(blocks,data,"historical_outcomes","/analytics/evaluationOnly",Usage.EVALUATION_ONLY);
            reference(blocks,data,"smile","/volatility/surfaces",Usage.CALIBRATION_ONLY);
            reference(blocks,data,"variation","/volatility/path",Usage.DERIVED);
            reference(blocks,data,"alerts","/analytics/nativeAlerts",Usage.DERIVED);
            reference(blocks,data,"order_flow","/liquidity/series",Usage.DERIVED);
            reference(blocks,data,"model_policy","/research/settings",Usage.REFERENCE_ONLY);
            int i=0;
            for(var cut:data.path("research").path("cuts")) {
                check(!Instant.parse(cut.required("at").asText()).isAfter(market),"FUTURE_CUT");
                String path="/research/cuts/"+(i++);
                reference(blocks,data,"model_estimates",path+"/observations",Usage.MODEL_ESTIMATE);
                reference(blocks,data,"calibration",path+"/calibrations",Usage.CALIBRATION_ONLY);
                reference(blocks,data,"conditional_density",path+"/densities",Usage.CONDITIONAL_RISK_NEUTRAL);
                reference(blocks,data,"model_scenarios",path+"/packages",Usage.HYPOTHETICAL);
                reference(blocks,data,"event_and_jump_study",path+"/market",Usage.EVALUATION_ONLY);
            }
        }
        String projection=digest(head.result());
        var location=head.delivery();
        var available=Collections.max(List.of(location.calculated(),location.projected(),location.acknowledged(),known));
        var report=new Report("qfae.private.analytical.v1",query.series(),limits.view().name(),limits.root(),
                head.digest(),source.path("predecessor").asText(null),UUID.fromString(source.required("revision").asText()),
                UUID.fromString(source.required("cause").asText()),market,known,query.knowledge(),available,location,
                CutIdentity.hash("analytical-read-v1",head.digest(),projection,location),method,digest(bytes(job.path("policy"))),
                projection,state,authority.path("manifest").asText(null),authority.path("journal").asText(null),
                false,false,List.copyOf(samples),List.copyOf(blocks));
        AnalyticalSemantics.validate(report,job.path("policy"));
        return bytes(report);
    }
}
