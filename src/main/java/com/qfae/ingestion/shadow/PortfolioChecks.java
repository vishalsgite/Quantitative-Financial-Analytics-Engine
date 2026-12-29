package com.qfae.ingestion.shadow;

import java.time.Instant;
import java.math.*;
import java.util.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.ingestion.shadow.PortfolioScenarios.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import static com.qfae.pricing.blackscholes.Sensitivities.Risk.*;
import static java.lang.Math.*;

/** Close-based comparisons. A signed discrepancy does not establish executable arbitrage. */
final class PortfolioChecks {
    record Test(String method,String first,String last,double actual,double reference,double residual) {}
    record Report(String premiumConvention,Double packagePoints,Double fractionOfSpot,Double boxRate,
                  Double premiumChange,Double deltaChange,Double gammaChange,Double vegaChange,String gammaSign,
                  List<Test> comparisons) {}
    private static String id(Active r) { return r.leg().order().id(); }
    private static double price(Active r) { return r.bar().close().doubleValue(); }
    private static double strike(Active r) { return r.leg().terms().strike().doubleValue(); }
    private static double slope(Active a,Active b) { return (price(b)-price(a))/(strike(b)-strike(a)); }
    private static void add(List<Test> result,String name,Active a,Active b,double x,double y) {
        if(Double.isFinite(x-y)) result.add(new Test(name,id(a),id(b),x,y,x-y));
    }
    private static void expiry(List<Active> rows,List<Test> out) {
        Active future=null;
        var calls=new TreeMap<BigDecimal,Active>();
        var puts=new TreeMap<BigDecimal,Active>();
        for(var a:rows) {
            if(a.leg().future()) future=a;
            else if(a.model()!=null) (a.leg().call()?calls:puts).put(a.leg().terms().strike(),a);
        }
        for(var side:List.of(calls,puts)) {
            Active left=null,mid=null;
            for(var a:side.values()) {
                if(mid!=null) {
                    double slope=slope(mid,a);
                    var i=a.model().input();
                    double df=exp(-i.rate()*i.time());
                    double ratio=a.leg().call()?-slope:slope;
                    add(out,"VERTICAL_SLOPE_BOUNDS",mid,a,ratio,max(0,min(df,ratio)));
                    if(left!=null) {
                        double butterfly=slope-slope(left,mid);
                        add(out,"CONVEXITY",left,a,butterfly,max(0,butterfly));
                    }
                }
                left=mid; mid=a;
            }
        }
        for(var c:calls.values()) {
            var put=puts.get(c.leg().terms().strike());
            if(put==null) continue;
            var i=c.model().input();
            double df=exp(-i.rate()*i.time());
            double forward=i.model()==BLACK_76?i.underlying():i.underlying()*exp((i.rate()-i.yield())*i.time());
            double premium=price(c)-price(put);
            add(out,"PARITY",c,put,premium,df*(forward-i.strike()));
            if(future!=null) {
                add(out,"SYNTHETIC_MINUS_FUTURE",c,put,i.strike()+premium/df,price(future));
                if(i.model()!=BLACK_76) add(out,"BASIS_RESIDUAL",c,future,price(future),forward);
            }
        }
    }
    static Report compute(Definition d,List<Active> rows,HistoryAnalytics.Bucket spot,PortfolioStudy.Cut previous,
                          PortfolioStudy.Ledger ledger,PortfolioRisk.Summary summary) {
        var tests=new ArrayList<Test>();
        var groups=new TreeMap<Instant,List<Active>>();
        for(var row:rows) groups.computeIfAbsent(row.leg().expiry(),k->new ArrayList<>()).add(row);
        for(var group:groups.values()) expiry(group,tests);
        var first=rows.getFirst();
        boolean all=rows.size()==d.orders().size();
        double units=abs(first.leg().units()/(double)(d.template()==Template.CUSTOM?1:d.template().ratio(0)));
        Double premium=all && d.template()!=Template.CUSTOM?ledger.signedOpenPremium().doubleValue()/units:null;
        Double implied=null;
        if(premium!=null && d.template()==Template.BOX && first.model()!=null) {
            var i=first.model().input();
            double width=strike(rows.getLast())-strike(first);
            double df=signum(first.leg().units())*premium/width;
            add(tests,"BOX_DISCOUNT",first,rows.getLast(),df,exp(-i.rate()*i.time()));
            if(df>0) implied=-log(df)/i.time();
        }
        if(d.template().timed() && all) for(int j=0;j<rows.size();j+=2) {
            var a=rows.get(j); var b=rows.get(j+1);
            if(a.model()==null || b.model()==null) continue;
            var x=a.model().input(); var y=b.model().input();
            double k1=log(x.strike()/x.underlying())-(x.model()==BLACK_76?0:x.rate()-x.yield())*x.time();
            double k2=log(y.strike()/y.underlying())-(y.model()==BLACK_76?0:y.rate()-y.yield())*y.time();
            if(abs(k1-k2)<1e-12) {
                double diff=pow(b.model().volatility(),2)*y.time()-pow(a.model().volatility(),2)*x.time();
                add(tests,"MATCHED_K_VARIANCE",a,b,diff,max(0,diff));
            }
        }
        boolean linked=previous!=null && previous.ledger()!=null && all && previous.positions().size()==rows.size();
        for(int j=0;linked && j<rows.size();j++) {
            var a=previous.positions().get(j);
            var b=rows.get(j).bar();
            linked=a.bar()!=null && a.leg().equals(rows.get(j).leg()) && a.evidence().equals(b.source())
                    && b.start().equals(previous.at()) && b.start().isAfter(b.session()) && b.origin().previous()!=null;
        }
        var now=summary.status().equals("RAW_PER_COORDINATE") && summary.coordinates().size()==1?summary.coordinates().getFirst():null;
        var old=linked && previous.exposure().status().equals("RAW_PER_COORDINATE") && previous.exposure().coordinates().size()==1?previous.exposure().coordinates().getFirst():null;
        boolean aligned=now!=null && old!=null && now.coordinate().equals(old.coordinate());
        return new Report("SIGNED_OPTION_CLOSE_EX_FUTURES",premium,premium==null?null:premium/spot.close().doubleValue(),
                implied,linked?ledger.signedOpenPremium().subtract(previous.ledger().signedOpenPremium()).doubleValue():null,
                aligned?now.net().get(DELTA)-old.net().get(DELTA):null,aligned?now.net().get(GAMMA)-old.net().get(GAMMA):null,
                aligned?now.net().get(VEGA)-old.net().get(VEGA):null,now==null?"NO_SINGLE_AXIS":
                now.net().get(GAMMA)>0?"POSITIVE":now.net().get(GAMMA)<0?"NEGATIVE":"ZERO",List.copyOf(tests));
    }
}
