package com.qfae.ingestion.shadow;

import java.util.*;
import static com.qfae.ingestion.shadow.DelayedPriceTest.*;
import static com.qfae.ingestion.shadow.ProviderPolicyTest.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.volatility.implied.SmileCalibration.*;
import static com.qfae.ingestion.shadow.ReplayAudit.sample;

/** Matched positive domains on both revisions. A measured operation is a single complete call. */
public class BranchCost {
    public static void main(String[] args) {
        var settings=policy(Mode.HYBRID);
        var cut=CUT.plusSeconds(1);
        var quotes=List.of(INITIAL,NEXT);
        var delayed=List.of(INITIAL,LATE,NEXT);
        var normal=settings.select(B,PRICE,Use.PRIVATE_ANALYSIS,cut,cut,quotes,GRANTS,null);
        var late=settings.select(B,PRICE,Use.PRIVATE_ANALYSIS,cut,cut,delayed,GRANTS,null);
        var grid=AdvancedTest.surface(-.25,1,.20);
        var fit=calibrate(grid,AdvancedTest.FIT,null);
        var p=new Extremes.Policy(1024,48,24,1024,.05,.001,.00125,20,0,200,7,.01,.6);
        var values=new Random(91234).doubles(1024).map(v->-.001*Math.log1p(-v)).toArray();
        var tail=Extremes.tail(values,1,p);
        System.out.println("R1 normal="+normal.reason()+" late="+late.reason()+" fit="+fit.status()+" ES="+tail.es());
        assert normal.selected().fact().equals(NEXT) && "FITTED".equals(fit.status()) && "DESCRIPTIVE".equals(tail.status());
        assert args.length==0 ? late.selected()==null : late.selected().fact().equals(NEXT);
        for (int i=0;i<1000;i++)
            ReplayAudit.sink=settings.select(B,PRICE,Use.PRIVATE_ANALYSIS,cut,cut,quotes,GRANTS,null);
        sample("select",4000,()->settings.select(B,PRICE,Use.PRIVATE_ANALYSIS,cut,cut,quotes,GRANTS,null));
        sample("late",4000,()->settings.select(B,PRICE,Use.PRIVATE_ANALYSIS,cut,cut,delayed,GRANTS,null));
        sample("grid",100,()->calibrate(grid,AdvancedTest.FIT,null));
        sample("tail",100,()->Extremes.tail(values,1,p));
    }
}
