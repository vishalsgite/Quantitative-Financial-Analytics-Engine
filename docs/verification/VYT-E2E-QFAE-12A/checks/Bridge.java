package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.LocalDate;
import java.util.*;
import java.nio.file.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static org.junit.jupiter.api.Assertions.*;

public class Bridge {
    static MbdcImport.Trust trust(Path directory) {
        return new MbdcImport.Trust(directory,Set.of("fixture"),4000000,"source");
    }
    static byte[] submit(String[] hashes,int stage,String previous,Mode mode) {
        var seed=example(1,3,2,0,null,0);
        var calc=(ObjectNode)JSON.valueToTree(seed);
        calc.remove(List.of("revision","quality","slices","constituents"));
        calc.put("cause",id(900+stage).toString()).put("predecessor",previous)
                .put("knowledge",seed.knowledge().plusSeconds(stage*3L).toString())
                .put("approved",seed.knowledge().plusSeconds(stage*3L-1).toString())
                .put("received",seed.knowledge().plusSeconds(stage*3L).toString())
                .put("withdraw",stage==2);
        var priority=new ArrayList<Choice>();
        if(mode!=Mode.KITE_ONLY) priority.add(new Choice(Provider.DHAN,"standard",Duration.ofSeconds(3),0));
        if(mode!=Mode.DHAN_ONLY) priority.add(new Choice(Provider.KITE,"standard",Duration.ofSeconds(3),0));
        var policy=new ProviderPolicy("offline",mode,"references",LocalDate.parse("2026-12-01"),16,
                List.of(new Rule(CanonicalObservation.Product.FUTURE,id(1),Group.PRICE,priority),
                        new Rule(CanonicalObservation.Product.FUTURE,id(1),Group.OI,priority)));
        var fields=new MbdcFields.Request(hashes[2],policy,List.of(new MbdcFields.Lane(id(1),Group.PRICE,"CONTRACTS","INTERVAL"),
                new MbdcFields.Lane(id(1),Group.OI,"CONTRACTS","INTERVAL")));
        return bytes(new MbdcImport.Submission(hashes[0],stage==0?hashes[1]:hashes[3],stage==2?null:fields,calc));
    }
    public static void main(String[] args) throws Exception {
        var directory=Path.of(args[0]);
        var hashes=Arrays.copyOfRange(args,1,5);
        for(var mode:List.of(Mode.KITE_ONLY,Mode.DHAN_ONLY,Mode.HYBRID)) {
            String previous=null;
            for(int stage=0;stage<3;stage++) {
                var bytes=submit(hashes,stage,previous,mode);
                var r=new MbdcImport(trust(directory),10000).read(bytes);
                var job=r.job();
                job.validate(id(0),10000);
                previous=digest(bytes);
                if(stage==2) { assertTrue(job.withdraw()); continue; }
                var fields=r.evidence().fields();
                var result=replay(job);
                System.out.println(mode+" stage="+stage+" price="+fields.getFirst().reason()+" oi="+
                        fields.getLast().reason()+" withheld="+result.withheld()+" usable="+result.bars().stream()
                        .filter(HistoryAnalytics.Bucket::usable).count()+" chains="+result.chains().size());
                assertEquals(stage,result.withheld().size());
                assertEquals(mode!=Mode.DHAN_ONLY || stage==0,fields.getFirst().qualified());
                assertTrue(fields.getLast().qualified());
                if(stage==1 && mode==Mode.HYBRID) assertEquals("FALLBACK",fields.getFirst().reason());
            }
        }
        var stale=hashes.clone();
        stale[3]=hashes[1];
        assertThrows(IllegalArgumentException.class,()->new MbdcImport(trust(directory),10000)
                .read(submit(stale,1,"0".repeat(64),Mode.HYBRID)));
    }
}
