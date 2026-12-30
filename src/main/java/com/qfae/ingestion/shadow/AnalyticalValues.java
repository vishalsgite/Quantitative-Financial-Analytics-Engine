package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.math.MathContext;
import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.AnalyticalContract.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** Private v2 is a closed projection of one verified v1 envelope and its committed calculation.
 * A pointer locates lineage in the retained result. It is never a caller-supplied field selector. */
final class AnalyticalValues {
    enum Name {
        LOG_RETURN("log ratio"), OI_CHANGE("source quantity"), BASIS("INR"), PCR_OI("ratio"),
        REALIZED("integrated log volatility"), HISTORICAL("sample log volatility"), ANNUAL("annual decimal"),
        SPREAD("INR"), TOP_IMBALANCE("ratio"), SMA("INR"), EMA("INR"), ATR("INR"), RSI("index"),
        CORRELATION("coefficient"), JUMP("log variance"), BIPOWER("log variance"), REGIME_DURATION("samples"),
        IV("annual decimal"), ERROR("INR"), DELTA("INR/X"), GAMMA("INR/X^2"), THETA("INR/year"),
        VEGA("INR/decimal vol"), RHO("INR/decimal rate"), VANNA("INR/X/decimal vol"),
        VOLGA("INR/decimal vol^2"), CHARM("INR/X/year"), SKEW("vol/log strike"),
        ATM_IV("annual decimal"), CURVATURE("vol/log strike^2"), RISK_REVERSAL("decimal vol"),
        TERM_IV_SPREAD("decimal vol"), FORWARD_VOL("annual decimal");
        final String unit;
        Name(String u) { unit=u; }
    }
    record Scalar(String id,Name name,BigDecimal value,String unit,int scale,Usage usage,
                  String instrument,String expiry,Instant start,Instant end,List<String> inputs,
                  String origin,String method,String quality) {}
    record Envelope(String schema,Report parent,List<Scalar> values,Map<Name,String> missing) {}

    private final Report parent;
    private final int max;
    private final List<Scalar> rows=new ArrayList<>();
    private final Map<String,JsonNode> bars=new HashMap<>(),observed=new HashMap<>();
    private final EnumMap<Name,String> missing=new EnumMap<>(Name.class);
    private final Set<String> ids=new HashSet<>();
    private long budget;
    private AnalyticalValues(Report parent,Limits limits) {
        this.parent=parent;
        max=limits.maxRows();
        budget=limits.maxBytes();
        for(var n:Name.values()) missing.put(n,"RECONSTRUCTED".equals(parent.disposition())
                ?"NO_QUALIFIED_INPUT_OR_WINDOW":parent.disposition());
    }

    static byte[] extract(Report parent,byte[] committed,JsonNode job,Limits limits) throws java.io.IOException {
        var source=JSON.readTree(committed);
        var out=new AnalyticalValues(parent,limits);
        check(parent.resultHash().equals(digest(committed)) && parent.digest().equals(source.required("digest").asText()),
                "UNVERIFIED_PARENT");
        if(parent.disposition().equals("RECONSTRUCTED") && parent.permissionJournal()!=null) {
            out.leaves();
            var data=source.required("reconstruction");
            out.history(data);
            if("CLOSE".equals(job.at("/advanced/premium").asText())) out.smile(data);
        }
        var result=bytes(new Envelope("qfae.private.analytical.v2",parent,out.rows,out.missing));
        check(result.length<=limits.maxBytes(),"CONTRACT_BUDGET");
        return result;
    }

    private void add(Name name,Object raw,Usage usage,String path,List<String> inputs,String method,String quality) {
        if(raw==null || inputs.isEmpty() || raw instanceof JsonNode j && !j.isNumber()) return;
        var number=raw instanceof JsonNode j?j.decimalValue():new BigDecimal(raw.toString());
        Instant start=null,end=null;
        String instrument=null,expiry=null;
        for(String id:inputs) {
            JsonNode e=bars.get(id);
            boolean bar=e!=null;
            if(!bar) e=observed.get(id);
            if(e==null) return;
            Instant a=Instant.parse(e.required(bar?"start":"at").asText());
            Instant b=Instant.parse(e.required(bar?"end":"at").asText());
            if(start==null || start.isAfter(a)) start=a;
            if(end==null || end.isBefore(b)) end=b;
            if(instrument==null) {
                var spec=e.required(bar?"contract":"target");
                instrument=spec.required("canonicalId").asText();
                expiry=spec.path("expiry").asText(null);
            }
        }
        check(!end.isAfter(parent.market()) && rows.size()<max,"METRIC_LIMIT");
        String id=CutIdentity.hash("scalar-v2",parent.digest(),parent.resultHash(),name,path,inputs);
        check(ids.add(id),"DUPLICATE_METRIC");
        var value=new Scalar(id,name,number,name.unit,number.scale(),usage,instrument,expiry,start,end,
                List.copyOf(inputs),path,method,quality);
        budget-=bytes(value).length;
        check(budget>=0,"CONTRACT_BUDGET");
        rows.add(value);
        missing.remove(name);
    }

    private void leaves() {
        for(var m:parent.observations()) {
            if(!m.financialEvidence()) continue;
            var e=m.evidence();
            if(m.usage()==Usage.DERIVED) bars.put(m.identity(),e);
            if(m.usage()==Usage.OBSERVED) observed.put(m.identity(),e);
        }
        int i=0;
        for(var m:parent.observations()) {
            var e=m.evidence();
            String path="/parent/observations/"+(i++);
            if(!m.financialEvidence()) continue;
            if(m.usage()==Usage.MODEL_ESTIMATE) {
                var refs=new ArrayList<>(List.of(e.get("option").textValue(),e.get("spot").textValue()));
                if(e.hasNonNull("future")) refs.add(e.get("future").textValue());
                priced(e.path("inversion"),e.path("greeks"),path,refs,e.at("/parameters/model").asText());
            }
            if(m.usage()!=Usage.OBSERVED || !"BOOK".equals(e.path("group").asText())) continue;
            // Book values describe displayed depth on this exact packet. No implied fills or order flow.
            var b=e.at("/bids/0"); var a=e.at("/asks/0");
            var bid=b.path("units").decimalValue(); var ask=a.path("units").decimalValue();
            add(Name.SPREAD,a.get("price").decimalValue().subtract(b.get("price").decimalValue()),
                    Usage.DERIVED,path,List.of(m.identity()),"ASK_MINUS_BID","DISPLAYED");
            if(bid.add(ask).signum()>0) add(Name.TOP_IMBALANCE,bid.subtract(ask).divide(bid.add(ask),MathContext.DECIMAL128),
                    Usage.DERIVED,path,List.of(m.identity()),"TOP_SIZE_DIFFERENCE_OVER_SUM","DISPLAYED");
        }
    }

    private void priced(JsonNode iv,JsonNode greeks,String path,List<String> refs,String model) {
        add(Name.IV,iv.path("impliedVolatility"),Usage.MODEL_ESTIMATE,path,refs,model,"OWN_PREMIUM");
        add(Name.ERROR,iv.path("finalPriceResidual"),Usage.MODEL_ESTIMATE,path,refs,model,"INVERSION_RESIDUAL");
        for(var g:List.of(Name.DELTA,Name.GAMMA,Name.THETA,Name.VEGA,Name.RHO,Name.VANNA,Name.VOLGA,Name.CHARM))
            add(g,greeks.path(g.name().toLowerCase(Locale.ROOT)),Usage.MODEL_ESTIMATE,path,refs,model,"RAW_DERIVATIVE");
    }

    private static List<String> members(JsonNode n) {
        var ids=new ArrayList<String>();
        for(var v:n) ids.add(v.asText());
        return ids;
    }

    private void history(JsonNode data) {
        var logical=new HashMap<String,String>();
        for(var bar:data.path("bars")) logical.put(bar.at("/origin/logical").asText(),bar.path("id").asText());
        int i=0;
        for(var bar:data.path("bars")) {
            var path="/reconstruction/bars/"+(i++);
            var previous=logical.get(bar.at("/origin/previous").asText());
            var id=bar.path("id").asText();
            if(previous==null || !bars.containsKey(id) || !bars.containsKey(previous)
                    || !bar.hasNonNull("previousClose")) continue;
            var older=bars.get(previous);
            if(!older.path("contract").equals(bar.path("contract")) || !older.path("frame").equals(bar.path("frame"))
                    || !older.path("source").equals(bar.path("source"))
                    || older.path("close").decimalValue().compareTo(bar.get("previousClose").decimalValue())!=0) continue;
            var refs=List.of(id,previous);
            if(bar.get("close").asDouble()>0 && older.get("close").asDouble()>0)
                add(Name.LOG_RETURN,Math.log(bar.get("close").asDouble()/older.get("close").asDouble()),
                        Usage.DERIVED,path,refs,"CLOSE_LOG_RATIO","ADJACENT");
            if(older.hasNonNull("oi") && bar.hasNonNull("oi"))
                add(Name.OI_CHANGE,bar.path("oiChange"),Usage.DERIVED,path,refs,"OI_DIFFERENCE","ADJACENT");
        }
        i=0;
        for(var window:data.path("windows")) {
            var path="/reconstruction/windows/"+(i++);
            if(!"COMPLETE".equals(window.path("status").asText())) continue;
            var refs=members(window.path("members"));
            add(Name.REALIZED,window.path("realizedVolatility"),Usage.DERIVED,path,refs,"SQRT_SUM_LOG_SQUARES","COMPLETE");
            add(Name.HISTORICAL,window.at("/closeToClose/volatility"),Usage.DERIVED,path,refs,"CLOSE_TO_CLOSE","COMPLETE");
            add(Name.ANNUAL,window.at("/closeToClose/annualVolatility"),Usage.DERIVED,path,refs,"CLOSE_TO_CLOSE","COMPLETE");
        }
        i=0;
        for(var chain:data.path("chains")) {
            var path="/reconstruction/chains/"+(i++);
            String spot=chain.path("spot").asText(),future=chain.path("future").asText();
            if(!"CLOSE_DIAGNOSTIC".equals(chain.path("status").asText())) continue;
            add(Name.BASIS,chain.path("basis"),Usage.DERIVED,path,List.of(future,spot),"EXACT_FUTURE_MINUS_SPOT","ALIGNED_CLOSE");
            int j=0;
            for(var leg:chain.path("options")) {
                String point=path+"/options/"+(j++);
                if(!leg.at("/iv/success").asBoolean()) continue;
                var model=leg.at("/input/model").asText();
                var refs=new ArrayList<>(List.of(leg.required("bar").asText(),spot));
                if("BLACK_76".equals(model)) refs.add(future);
                priced(leg.path("iv"),leg.at("/inversionCheck/greeks"),point,refs,model);
            }
        }
        optional(data);
    }

    // Latest completed values only. Nested alerts, held-out outcomes, forward labels and
    // vendor fields are deliberately outside this list. The source hash retains the full lineage.
    private void optional(JsonNode data) {
        int i=0;
        for(var cut:data.at("/positioning/cuts")) {
            var path="/reconstruction/positioning/cuts/"+(i++);
            int j=0;
            for(var chain:cut.path("chains")) {
                String ref=path+"/chains/"+(j++);
                if("COMPLETE".equals(chain.at("/coverage/status").asText()))
                    add(Name.PCR_OI,chain.at("/pcr/oi"),Usage.DERIVED,ref,members(chain.path("members")),
                            "PUT_CALL_DATED_UNITS","COMPLETE");
            }
        }
        var bySeries=new HashMap<List<String>,List<String>>();
        for(var b:data.path("bars")) {
            var e=bars.get(b.path("id").asText());
            if(e!=null) bySeries.computeIfAbsent(series(e),k->new ArrayList<>()).add(b.required("id").asText());
        }
        String cut=parent.market().toString();
        var vol=data.path("volatility");
        i=0;
        for(var p:vol.path("path")) {
            var path="/reconstruction/volatility/path/"+(i++);
            String id=p.path("bar").asText();
            var e=bars.get(id);
            if(e==null || !cut.equals(p.path("at").asText()) || !p.hasNonNull("sample")) continue;
            var refs=bySeries.get(series(e));
            if(!id.equals(refs.getLast())) continue;
            String method=vol.required("formula").asText();
            add(Name.JUMP,p.at("/sample/jumpVariation"),Usage.DERIVED,path,refs,method,"VARIATION_PROXY");
            add(Name.BIPOWER,p.at("/sample/bipower"),Usage.DERIVED,path,refs,method,"VARIATION_PROXY");
            String state=p.at("/regime/regime").asText("UNKNOWN");
            if(!"UNKNOWN".equals(state)) add(Name.REGIME_DURATION,p.at("/regime/persistence"),Usage.DERIVED,
                    path,refs,method,state);
        }
        var tech=data.path("analytics");
        i=0;
        for(var p:tech.path("intervals")) {
            var path="/reconstruction/analytics/intervals/"+(i++);
            String id=p.path("bar").asText();
            var e=bars.get(id);
            if(e==null || !"MEASURED".equals(p.path("status").asText()) || !cut.equals(e.path("end").asText())) continue;
            var refs=bySeries.get(series(e));
            int first=refs.indexOf(p.path("start").asText());
            if(first<0 || !id.equals(refs.getLast())) continue;
            for(var name:List.of(Name.SMA,Name.EMA,Name.RSI,Name.ATR))
                add(name,p.at("/technical/values/"+name.name().toLowerCase(Locale.ROOT)),Usage.DERIVED,
                        path,refs.subList(first,refs.size()),tech.required("formula").asText(),"MEASURED");
        }
        i=0;
        for(var rel:tech.path("relationships")) {
            var path="/reconstruction/analytics/relationships/"+(i++);
            if(!cut.equals(rel.path("end").asText()) || !"MEASURED".equals(rel.path("status").asText())) continue;
            var pair=tech.at("/request/pairs/"+rel.required("pair").intValue());
            if(pair.hasNonNull("control")) continue;
            var refs=new ArrayList<String>();
            for(String leg:List.of("x","y")) {
                String field=pair.path(leg).path("field").asText();
                if(!Set.of("RETURN","CLOSE").contains(field)) break;
                var series=bySeries.get(List.of(pair.path(leg).path("instrument").asText(),rel.path("frame").asText()));
                int n=rel.at("/rolling/n").asInt()+("RETURN".equals(field)?1:0);
                if(n<=0 || series==null || n>series.size()) break;
                refs.addAll(series.subList(series.size()-n,series.size()));
                if("y".equals(leg)) add(Name.CORRELATION,rel.at("/rolling/pearson"),Usage.DERIVED,path,
                        refs,"ROLLING_PEARSON_"+pair.at("/x/field").asText()+"_"+field,"MEASURED");
            }
        }
    }

    private void smile(JsonNode data) {
        int i=0;
        for(var fit:data.at("/volatility/surfaces")) {
            String path="/reconstruction/volatility/surfaces/"+(i++);
            if(!"FITTED".equals(fit.path("status").asText()) || !parent.market().toString().equals(fit.path("at").asText())) continue;
            var all=new ArrayList<String>();
            for(var c:data.path("chains")) if(c.path("end").equals(fit.path("at"))) {
                if(c.hasNonNull("spot")) all.add(c.get("spot").asText());
                if(c.hasNonNull("future")) all.add(c.get("future").asText());
                for(var leg:c.path("options")) all.add(leg.required("bar").asText());
            }
            if(all.isEmpty() || !bars.keySet().containsAll(all)) continue;
            // Shape and forward variance use the joint SSVI law. A successful raw SVI
            // fit cannot qualify an unidentified joint model.
            boolean qualified=!fit.at("/fit/curves").isEmpty();
            for(var curve:fit.at("/fit/curves"))
                qualified&=curve.at("/ssvi/identified").asBoolean()
                        && "FITTED".equals(curve.at("/ssvi/status").asText());
            if(!qualified) continue;
            int j=0;
            for(var term:fit.at("/fit/terms")) {
                String origin=path+"/fit/terms/"+(j++);
                var refs=new LinkedHashSet<String>();
                for(var id:all) if(term.required("until").equals(bars.get(id).path("expiry"))) refs.add(id);
                if(refs.isEmpty()) continue;
                refs.addAll(all);
                var inputs=List.copyOf(refs);
                add(Name.TERM_IV_SPREAD,term.path("ivSpread"),Usage.MODEL_ESTIMATE,origin,inputs,"CLOSE_SSVI","FITTED");
                add(Name.FORWARD_VOL,term.path("forwardVolatility"),Usage.MODEL_ESTIMATE,origin,inputs,"CLOSE_SSVI","FITTED");
            }
            j=0;
            for(var curve:fit.at("/fit/curves")) {
                String origin=path+"/fit/curves/"+(j++);
                var expiry=curve.at("/data/expiry");
                var refs=new LinkedHashSet<String>();
                for(var id:all) if(expiry.equals(bars.get(id).path("expiry"))) refs.add(id);
                if(refs.isEmpty()) continue;
                refs.addAll(all);
                var shape=curve.path("shape");
                var inputs=List.copyOf(refs);
                for(var field:Map.of(Name.SKEW,"slope",Name.CURVATURE,"curvature",
                        Name.ATM_IV,"atm",Name.RISK_REVERSAL,"riskReversal").entrySet().stream()
                        .sorted(Map.Entry.comparingByKey()).toList())
                    add(field.getKey(),shape.path(field.getValue()),Usage.MODEL_ESTIMATE,origin,inputs,
                            "CLOSE_SMILE","FITTED");
            }
        }
    }

    private static List<String> series(JsonNode bar) {
        return List.of(bar.at("/contract/canonicalId").asText(),bar.required("frame").asText());
    }
}
