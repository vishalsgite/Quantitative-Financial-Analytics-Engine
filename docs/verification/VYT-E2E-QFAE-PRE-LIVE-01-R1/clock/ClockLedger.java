package com.qfae.ingestion.shadow;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import static com.qfae.ingestion.shadow.ClockNative.*;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;
import java.util.*;
import java.math.*;
import java.nio.charset.StandardCharsets;

/** Only the disposable loopback database created expressly for this test. */
public class ClockLedger {
    public static void main(String[] args)throws Exception {
        int port=Integer.parseInt(args[1]);
        if(!ClockLedger.class.desiredAssertionStatus()||port<57410||port>57419)throw new IllegalArgumentException();
        ClockNative.main(args);
        var ds=new SingleConnectionDataSource("jdbc:postgresql://127.0.0.1:"+port+"/clock_test","postgres","",true);
        try(var migration=ClockLedger.class.getResourceAsStream("/db/migration/V22__private_input_evidence.sql")){
            var jdbc=new JdbcTemplate(ds);
            String schema="q32_"+UUID.randomUUID().toString().replace("-","");
            jdbc.execute("create schema "+schema);
            jdbc.execute("set search_path to "+schema);
            jdbc.execute(new String(migration.readAllBytes(),StandardCharsets.UTF_8));
            var policy=new ProviderPolicy("offline",ProviderPolicy.Mode.DHAN_ONLY,"references",
                java.time.LocalDate.parse("2026-12-01"),64,List.of(new ProviderPolicy.Rule(
                    b.product(),null,ProviderFields.Group.PRICE,List.of(new ProviderPolicy.Choice(
                        ProviderFields.Provider.DHAN,"FULL",java.time.Duration.ofSeconds(3),0)))));
            var link=new ProviderFields.Link(b.canonicalId(),MASTER,2,GEN,"NSE","NFO",912,"ROOT",b,CUT.minusSeconds(120),CUT.plusSeconds(120),CUT.minusSeconds(120));
            var plan=new SourceLedger.Plan(policy,new ChainCutAnalytics.Display(BigDecimal.TEN,1),List.of(link));
            var tx=new TransactionTemplate(new DataSourceTransactionManager(ds));
            var full=base("FULL",12,2).toString();
            var oi=base("OI_ONLY",13,1).toString();
            var records=List.of(full,oi,full);
            for(int k=0;k<3;k++){
                var ledger=new SourceLedger(jdbc,JSON,"reference",plan);
                var input=new ConsumerRecord<String,String>("test-reference",0,k,KEY,records.get(k));
                tx.executeWithoutResult(x->ledger.accept(1,input));
            }
            assert jdbc.queryForObject("select count(*) from shadow_input_evidence",Long.class)==2L;
            var rows=jdbc.queryForList("select wire,evidence #>> '{decisions,status}' kind from shadow_input_position join shadow_input_evidence using(event_key) order by physical_offset");
            assert rows.stream().map(x->x.get("wire")).toList().equals(records);
            assert rows.stream().allMatch(x->"REFERENCE_ONLY".equals(x.get("kind")));
            System.out.println("R1 SourceLedger reference effects=2 positions=3 byteEqual=true allReference=true");
        }finally{ds.destroy();}
    }
}
