package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.util.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.volatility.implied.SmileCalibration;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;

public class Horizons {
    public static void main(String[] args) throws Exception {
        var policy=new SmileCalibration.Policy(6,2,120,4,64,1e-10,.04,.002,.00001,30d/365,.4,true,true);
        var vix=replay(AdvancedTest.combined(0,null,3,policy)).volatility();
        var history=example(6,7,2,0,null,0,true);
        var c=new AdvancedVolatility.Request("daily","ONE_DAY",AdvancedTest.RULES,AdvancedTest.FIT,
                AdvancedVolatility.Premium.CLOSE,10000,.001,12,2000,1000,null,List.of(),.01);
        var population=change(history,x->{
            x.set("advanced",JSON.valueToTree(c));
            for(int i=0;i<history.slices().size();i++) {
                var slice=history.slices().get(i);
                var pin=slice.pin();
                var b=pin.contract();
                if(b.product()!=Product.OPTION) continue;
                var end=pin.closing();
                var expiry=history.references().entries().get(i/6).expiresAt();
                if(!expiry.isAfter(end)) continue;
                double t=HistoryPricing.years(end,expiry),f=(25008+i%6*5)*Math.exp(.047*t);
                double k=Math.log(b.strike().doubleValue()/f);
                double theta=.05*t,z=k/Math.sqrt(theta);
                double w=.5*theta*(1-.3*z+Math.sqrt(1-.6*z+z*z));
                var input=new BlackScholesFormula.Input(BLACK_76,b.side()==Side.CE,f,b.strike().doubleValue(),t,.061,0);
                long premium=Math.round(BlackScholesFormula.prepare(input).price(Math.sqrt(w/t)));
                for(var field:List.of("open","high","low","close")) ContinuityTest.field(x,i,4,field,premium);
            }
        });
        var daily=replay(population);
        Files.write(Path.of(args[0],"horizons.json"),bytes(Map.of("vix",vix.context(),
                "surface",vix.surfaces(),"spreads",daily.volatility().spreads(),
                "path",daily.volatility().path(),"chains",daily.chains())));
    }
}
