package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.datasource.*;
import static com.qfae.ingestion.shadow.HistoryBoundary.*;
import static com.qfae.ingestion.shadow.HistoryRehearsal.*;
import static org.junit.jupiter.api.Assertions.*;

/** Separate PostgreSQL sessions read on both sides of each transaction boundary. */
public class ConcurrentRead {
    static void verifyFromOtherSessions(int expected)throws Exception {
        try(var readers=Executors.newFixedThreadPool(2)) {
            var responses=List.of(1,2).stream().map(i->readers.submit(()->{
                captured(k,0);
                captured(k.plusSeconds(1).plusNanos(1000),expected);
            })).toList();
            for(var r:responses)r.get(15,TimeUnit.SECONDS);
        }
    }
    public static void main(String[] args) throws Exception {
        String schema="hist_"+UUID.randomUUID().toString().replace("-","");
        assertTrue(args[0].matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"));
        url=args[0]+"?currentSchema="+schema;
        connect(new DriverManagerDataSource(url,"postgres",""));
        work=Files.createTempDirectory(Path.of("."),"readers");
        server="no-kafka";
        db.execute("create schema "+schema);
        try {
            migration("V28__private_history.sql");
            upgrade();
            prepare();
            var initial=worker().process(command(0,0),LIMITS.maxRows());
            worker().project(new ConsumerRecord<>(OUTPUT,0,0,input[0],initial));
            // Opposite checkpoint order. The correction at the later microsecond wins.
            for(int index:List.of(2,1))assertNull(worker().process(command(index,index),1));
            System.out.println("READERS preFinalization");
            verifyFromOtherSessions(-1);
            byte[] result=tx.execute(s->{
                try {
                    byte[] value=worker().process(command(2,2),LIMITS.maxRows());
                    System.out.println("READERS uncommittedWinner");
                    assertEquals("SUPERSEDED",state(1));
                    verifyFromOtherSessions(-1);
                    return value;
                } catch(Exception e){throw new RuntimeException(e);}
            });
            captured(k.plusSeconds(1),0);
            System.out.println("READERS beforeProjection");
            verifyFromOtherSessions(-1);
            tx.executeWithoutResult(s->{
                worker().project(new ConsumerRecord<>(OUTPUT,0,1,input[2],result));
                System.out.println("READERS uncommittedProjection");
                try {verifyFromOtherSessions(-1);}catch(Exception e){throw new RuntimeException(e);}
            });
            System.out.println("READERS projected");
            verifyFromOtherSessions(2);
            var late=assertThrows(IllegalArgumentException.class,()->worker().process(command(3,3),1));
            assertEquals("WRONG_PREDECESSOR",late.getCause().getMessage());
            assertEquals(3,count("history_capture"));
            verifyFromOtherSessions(2);
            System.out.println("SUCCESS reverseWinner=2 pendingHeads=8 visibleHeads=4 staleArrival=WRONG_PREDECESSOR");
        } finally {db.execute("drop schema if exists "+schema+" cascade");}
    }
}
