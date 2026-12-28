package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.qfae.volatility.realized.PointInTimeVolatility;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import static com.qfae.ingestion.shadow.HistoricalReplay.*;
import static com.qfae.ingestion.shadow.RevisionQueueTest.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.SPOT;

/** Synthetic exchange-aligned daily input to the actual SQL registry and revision worker. */
public class DailyWitness {
    static final ObjectMapper M=ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules());

    static void require(boolean value) {
        if (!value) throw new AssertionError();
    }

    static void observe(JdbcTemplate db,UUID id,Instant cut,String label) throws Exception {
        var data=read(db,id,cut);
        if (data==null) throw new AssertionError(state(db,id));
        var result=data.at("/run/result");
        require(result.get("status").asText().equals("COMPLETE")&&result.path("bars").asInt()==4&&result.path("returns").asInt()==3);
        System.out.println("WINDOW "+label+" "+result);
    }

    public static void main(String[] args) throws Exception {
        require(args[0].matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"));
        require(args[1].matches("daily[a-z0-9]+"));
        String reader=args[1]+"_review";
        String url=args[0]+"?currentSchema="+args[1];
        var admin=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        admin.execute("create role "+reader+" nologin");
        admin.execute("grant usage on schema "+args[1]+" to "+reader);
        admin.execute("grant select on all tables in schema "+args[1]+" to "+reader);
        admin.execute("grant insert on shadow_research_review to "+reader);
        admin.execute("insert into shadow_review_authority values('postgres','research','PLAN'),('"+reader+"','research','REVIEW')");
        try {
            var source=(ObjectNode)M.readTree(sample("history").getFirst());
            var root=UUID.fromString(source.get("root").textValue());
            var b=plan(root.toString(),-1).originals().getFirst().binding();
            var seen=Instant.parse("2026-11-16T04:00:00Z");
            var first=Instant.parse("2026-11-06T03:45:00Z");
            var pins=new ArrayList<Pin>();
            var slots=new ArrayList<PointInTimeVolatility.Slot>();
            var rows=new ArrayList<Row>();
            var days=new ArrayList<ContractDay>();
            int[][] prices={{98,103,97,100},{100,110,90,102},{104,108,101,107},{106,109,100,101}};
            for(int i=0;i<4;i++) {
                var day=LocalDate.of(2026,11,10+i);
                var open=day.atTime(3,45).toInstant(ZoneOffset.UTC);
                var end=open.plusSeconds(22500);
                String version="simulated-session/"+day;
                days.add(new ContractDay(first,first,new ContractDay.Schedule(ID,50001L,b.expiry(),"OPTION",
                        version,new ContractDay.Hours(day,true),open,end,null,null,"NOT_APPLICABLE",null,null,null,List.of())));
                var v=prices[i];
                var bar=new OhlcBarObservation(50001L,"1d",open,end,BigDecimal.valueOf(v[0]),BigDecimal.valueOf(v[1]),
                        BigDecimal.valueOf(v[2]),BigDecimal.valueOf(v[3]),5000,true,false);
                var row=new Row(new UUID(61,i),null,Action.ORIGINAL,new UUID(1,2),"day-series",b,open,end,
                        version,"ONE_DAY",end.plusSeconds(30),end.plusSeconds(31),bar,0L);
                rows.add(row);
                pins.add(HistoricalReplayTest.grant(row));
                slots.add(new PointInTimeVolatility.Slot(open,end,day.toString()));
                if(i==1) {
                    source.put("calendar",version);
                    source.withObject("/request").put("bucket",open.toString());
                    source.withObject("/bar").put("interval","DAY").put("bucketStartTime",open.toString())
                            .put("bucketEndTime",end.toString());
                }
            }
            var manifest=new ReferenceSnapshot.Manifest("dated",List.of(
                    new ReferenceSnapshot.Entry(ContractDayTest.contract(SPOT,CanonicalObservation.Product.SPOT,null),first,null,first,null),
                    new ReferenceSnapshot.Entry(b,first,null,first,Instant.parse("2027-01-05T10:00:00Z"))),List.of(),days);
            var request=new PointInTimeVolatility.Request(ID,"kite","dated","day-series","four-sessions","ONE_DAY",
                    PointInTimeVolatility.Basis.SUCCESSIVE_TRADING_SESSIONS,seen.minusSeconds(60),seen,250,slots);
            var plan=new RevisionQueue.Plan(manifest,request,rows,pins,"NSE_FNO",Map.of(slots.get(1).start(),root));
            UUID id=UUID.randomUUID();
            admin.update("insert into shadow_research_plan(id,policy,evidence,plan) values (?,'research','daily fixture',?)",
                    id,encode(plan));
            materialize(admin,1);
            Instant cutoff=Instant.now();
            observe(admin,id,cutoff,"original");
            var ledger=new SourceLedger(admin,M,POLICY);
            transactions(admin).executeWithoutResult(s->ledger.accept(0,new ConsumerRecord<>("day",0,0,"review/"+root,source.toString())));
            require(read(admin,id,Instant.now())==null);
            materialize(admin,1);
            require(state(admin,id).equals("WITHHELD"));
            approve(admin,reader,id,source.required("id").textValue());
            materialize(admin,1);
            var cold=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
            observe(cold,id,Instant.now(),"revised");
            observe(cold,id,cutoff,"original-cold");
        } finally {
            admin.execute("revoke all on all tables in schema "+args[1]+" from "+reader);
            admin.execute("revoke usage on schema "+args[1]+" from "+reader);
            admin.execute("drop role "+reader);
        }
    }
}
