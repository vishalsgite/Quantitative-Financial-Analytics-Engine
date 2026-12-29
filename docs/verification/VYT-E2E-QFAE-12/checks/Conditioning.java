package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.util.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.research.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_76;
import static com.qfae.pricing.research.Models.*;
import static com.qfae.pricing.research.Calibration.Weight;
import static com.qfae.ingestion.shadow.Workload.*;

/** Separate cost and robustness probe. Adjacent synthetic perturbations are fixed before fitting. */
public class Conditioning {
    static final Parameters start=new Parameters(.2,new Heston(.045,1.35,.045,.35,-.5),null,null,null);
    static Calibration.Fit fit(List<Calibration.Datum> train,Weight weight) {
        return Calibration.fit(true,start,ModelTest.B,new Calibration.Policy(3,45,2,1e-11,1e-9,
                weight,false,5,2),train,List.of());
    }
    public static void main(String[] args) throws Exception {
        var initial=new ArrayList<Calibration.Datum>();
        var shifted=new ArrayList<Calibration.Datum>();
        for(var line:Files.readAllLines(Path.of(args[0],"inputs.csv"))) {
            var row=line.split(",");
            if(!row[0].equals("H")) continue;
            int k=Integer.parseInt(row[2]);
            double p=Double.parseDouble(row[3]),t=Double.parseDouble(row[1])/365;
            var i=new Input(BLACK_76,true,100,k,t,.05,0);
            initial.add(new Calibration.Datum(i,p,.01,1,p-.005,p+.005));
            double tick=k==100 && t==1?.01:0;
            shifted.add(new Calibration.Datum(i,p+tick,.01,1,p+tick-.005,p+tick+.005));
        }
        if(initial.size()!=44) throw new AssertionError();
        for(int j=0;j<2;j++) sink=fit(initial,Weight.PRICE);
        long[] wall=new long[10];
        long a=thread.getCurrentThreadAllocatedBytes(),c=os.getProcessCpuTime(),g=gc();
        int solved=0;
        for(int i=0;i<wall.length;i++) {
            long begin=System.nanoTime();
            var result=fit(initial,Weight.PRICE);
            wall[i]=System.nanoTime()-begin;
            if(result.status().equals("LOCAL_FIT")) solved++;
        }
        long allocated=thread.getCurrentThreadAllocatedBytes()-a,cpu=os.getProcessCpuTime()-c;
        Arrays.sort(wall);
        System.out.printf(Locale.ROOT,"Heston n=%d identified=%d ms p50=%.4f max=%.4f perSecond=%.3f alloc/op=%d cpu_ms/op=%.3f gc=%d%n",
                wall.length,solved,wall[4]/1e6,wall[9]/1e6,1e10/Arrays.stream(wall).sum(),allocated/10,cpu/1e7,gc()-g);
        if(solved!=wall.length) throw new AssertionError();
        for(var w:List.of(Weight.PRICE,Weight.TICK,Weight.INTERVAL)) {
            var res=fit(shifted,w);
            System.out.println("one tick "+w+" "+res.status()+" rawRMSE="+res.rmse()+" parameters="+res.parameters()+
                    " localSE="+res.localErrors()+" pivot="+res.minPivot());
        }
        var tied=initial.stream().map(d->new Calibration.Datum(d.input(),d.close(),.01,1,0.,150.)).toList();
        var res=fit(tied,Weight.INTERVAL);
        System.out.println("uninformative bands "+res.status()+" pivot="+res.minPivot());
        if("LOCAL_FIT".equals(res.status())) throw new AssertionError();
    }
}
