package com.qfae.ingestion.shadow;

import java.util.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;

public class Reproduce {
    static HistoryBatch opening(int gap) {
        return change(StudyTest.enable(example(1,0,0,0,null,0)),x->{
            nodeAt(x,"/analytics").put("cadence",1).putArray("frames").add("ONE_MINUTE");
            for(int i=0;i<5;i++) {
                int p=new int[]{100,101,102,203,204}[i];
                String b="/slices/0/pages/"+i/3+"/", proof=b+"proofs/"+i%3+"/";
                for(String path:List.of(b+"response/page/items/"+i%3,proof+"archive",proof+"decision/eligibleCandle"))
                    nodeAt(x,path).put("high",p+1).put("low",p-1).put("close",p).put("open",p);
                if(i==gap) nodeAt(x,proof+"decision").remove("eligibleCandle");
            }
        });
    }
    public static void main(String[] args) {
        for(int gap:new int[]{-1,2,0,1}) {
            var r=replay(opening(gap)).analytics().intervals();
            var last=r.getLast().technical().values();
            System.out.println("gap="+gap+" high="+last.get("openingHigh")+" low="+last.get("openingLow"));
        }
        var x=new double[100];
        Arrays.fill(x,0,7,-.02); x[7]=-.001;
        for(double t:new double[]{.05,.07,.071}) {
            var d=SampleStats.describe(x,null,t);
            System.out.println("tail="+t+" product="+(t*100)+" VaR="+d.historicalVar()+" ES="+d.expectedShortfall());
        }
    }
}
