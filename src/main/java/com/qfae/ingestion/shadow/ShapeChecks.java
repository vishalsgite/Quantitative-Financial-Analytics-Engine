package com.qfae.ingestion.shadow;

import java.time.Instant;
import java.util.*;
import static com.qfae.pricing.research.Models.forward;
import static java.lang.Math.*;

/** Conditional static checks. Sampling noise and unsupported interpolations remain visible. */
final class ShapeChecks {
    private ShapeChecks() {}
    record Diagnostic(String family,int prices,int bounds,int pairs,Double worstParity,
                      int verticals,int invalidVerticals,int butterflies,int invalidButterflies,
                      int matchedCalendar,int decreasingVariance) {}
    private record Knot(double price,double k,Double variance) {}
    private record Slice(TreeMap<Double,Knot> calls,TreeMap<Double,Knot> puts,double df,double f) {}
    private static final class Group {
        final Map<Instant,Slice> grid=new TreeMap<>();
        int n,invalid;
    }
    static List<Diagnostic> of(List<ResearchStudy.Row> rows,double tolerance) {
        var groups=new TreeMap<String,Group>();
        for(var row:rows) {
            var i=row.input();
            double f=forward(i),discount=exp(-i.rate()*i.time());
            for(var c:row.estimates()) if(c.price()!=null && !c.model().equals("CASH_GBM_MC")) {
                var g=groups.computeIfAbsent(c.model(),k->new Group());
                var slice=g.grid.computeIfAbsent(row.expiry(),k->new Slice(new TreeMap<>(),new TreeMap<>(),discount,f));
                double low=discount*max(0,i.call()?f-i.strike():i.strike()-f),high=discount*(i.call()?f:i.strike());
                if(c.price()<low-tolerance || c.price()>high+tolerance) g.invalid++;
                g.n++;
                Double w=c.volResidual()==null?null:i.time()*pow(row.iv()+c.volResidual(),2);
                (i.call()?slice.calls:slice.puts).put(i.strike(),new Knot(c.price(),log(i.strike()/f),w));
            }
        }
        var out=new ArrayList<Diagnostic>();
        groups.forEach((family,g)->{
            int pairs=0,verticals=0,bad=0,butterflies=0,concave=0,calendar=0,decreasing=0;
            double maximum=0;
            var earlier=new HashMap<Double,Double>();
            for(var slice:g.grid.values()) {
                var next=new HashMap<Double,Double>();
                for(var e:slice.calls.entrySet()) {
                    var put=slice.puts.get(e.getKey());
                    if(put!=null) {
                        pairs++;
                        maximum=max(maximum,abs(e.getValue().price-put.price-slice.df*(slice.f-e.getKey())));
                    }
                    var k=e.getValue();
                    if(k.variance!=null) {
                        var prior=earlier.get(k.k);
                        if(prior!=null) { calendar++; if(k.variance<prior) decreasing++; }
                        next.put(k.k,k.variance);
                    }
                }
                earlier=next;
                for(var side:List.of(slice.calls,slice.puts)) {
                    boolean call=side==slice.calls;
                    double x=0,y=0,slope=0;
                    int count=0;
                    for(var e:side.entrySet()) {
                        double strike=e.getKey(),price=e.getValue().price;
                        if(count>0) {
                            double dx=strike-x,diff=price-y,change=call?-diff:diff;
                            verticals++;
                            if(change< -tolerance || change>slice.df*dx+tolerance) bad++;
                            if(count>1) {
                                butterflies++;
                                if(diff<dx*slope-tolerance) concave++;
                            }
                            slope=diff/dx;
                        }
                        x=strike; y=price; count++;
                    }
                }
            }
            out.add(new Diagnostic(family,g.n,g.invalid,pairs,pairs==0?null:maximum,verticals,bad,butterflies,concave,calendar,decreasing));
        });
        return List.copyOf(out);
    }
}
