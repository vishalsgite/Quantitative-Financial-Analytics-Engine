package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryTest.id;
import static org.junit.jupiter.api.Assertions.*;

/** Read both sides of a review cutoff through SQL-backed producer objects. */
public class Review {
    public static void main(String[] args) throws Exception {
        var directory=Path.of(args[0]);
        String prior=null;
        for(int i=0;i<2;i++) {
            var pins=Arrays.copyOfRange(args,3,7);
            pins[0]=args[i+1];
            var command=Bridge.submit(pins,0,prior,ProviderPolicy.Mode.HYBRID);
            var imported=new MbdcImport(Bridge.trust(directory),10000).read(command);
            var job=imported.job();
            job.validate(id(0),10000);
            var answer=HistoryTest.replay(job);
            System.out.println("as-of "+imported.evidence().cutoff()+" withheld "+answer.withheld());
            if(i==0) assertTrue(answer.withheld().isEmpty());
            else {
                assertEquals(args[1],imported.evidence().previous());
                assertTrue(answer.withheld().containsValue("ARCHIVE_WITHDRAWN"));
            }
            prior=digest(command);
        }
    }
}
