"""Derive producer and driver from frozen v14 witness. No direct injection of selected fields."""
from pathlib import Path
import sys
dst=Path(sys.argv[1])
base=Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-14/checks'
n=(base/'NativeBook.java').read_text().replace('NativeBook','BoundarySource')
n=n.replace('"STALE","DISJOINT"', '"STALE","DISJOINT","SAME","AFTER"').replace('CLOCK.minusSeconds(10):CLOCK;', 'CLOCK.minusSeconds(10):kind.equals("SAME")?CLOCK.plusSeconds(1):kind.equals("AFTER")?CLOCK.plusSeconds(1).plusNanos(1):CLOCK;')
n=n.replace('for(var field:List.of(Field.PRICE,Field.OI)) for(var action:List.of(Action.REVOKE,Action.RESTORE)) {','''var field=Field.PRICE;
        for(var cause:List.of(Action.REVOKE,Action.DENY,Action.DENIED_806,Action.OUTAGE,Action.EXPIRED))
        for(int ns:List.of(-1,0,1)) for(var action:List.of(cause,Action.RESTORE)) {''')
n=n.replace('OPEN,prior.until()', 'action==Action.RESTORE?OPEN:CLOCK.plusSeconds(1).plusNanos(ns),prior.until()')
n=n.replace('field+"_"+action', 'cause+"_"+ns+(action==Action.RESTORE?"_RESTORED":"")')
(dst/'BoundarySource.java').write_text(n)
b=(base/'BookDriver.java').read_text()
b=b.replace('"PRICE_REVOKE","PRICE_RESTORE","OI_REVOKE","OI_RESTORE"',','.join('"'+action+'_'+str(ns)+suffix+'"' for action in ('REVOKE','DENY','DENIED_806','OUTAGE','EXPIRED') for ns in (-1,0,1) for suffix in ('','_RESTORED')))
b=b.replace('var broker=new','''jobs.put("same",command(pins,"SAME",820,Mode.HYBRID,"REVOKE_0",4,null));
        jobs.put("later",command(pins,"AFTER",821,Mode.HYBRID,"REVOKE_0",4,null));
        var broker=new''')
b=b.replace('List.of("HYBRID-L5","HYBRID-L20","authority-HEAD","authority-PRICE_REVOKE","authority-OI_RESTORE")','jobs.keySet()')
b=b.replace('var data=command(pins,"DELAYED",810,','if(delay%8==0) prev=null; var data=command(pins,"DELAYED",810+delay/8,')
(dst/'BookDriver.java').write_text(b)

if 'delivery' in sys.argv:
    b=b.replace('ShadowFoundationTest.startIsolatedBroker(broker);','''try(var in=HistoryWorker.class.getResourceAsStream("/db/migration/V29__private_analytical_receipt.sql")) {
                sql.execute(new String(Objects.requireNonNull(in).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
            }
            ShadowFoundationTest.startIsolatedBroker(broker);''')
    b=b.replace('sql.execute("drop schema ',Path(__file__).with_name('delivery.inc').read_text()+'            sql.execute("drop schema ')
    # Start the stream before sending any commands, then feed distinct approved snapshots.
    a=b.index('            try(var producer=new KafkaProducer')
    z=b.index('            var pb=',a)
    batch=b[a:z]
    b=b[:a]+b[z:]
    b=b.replace('            assertTrue(child.waitFor',batch+'            assertTrue(child.waitFor')
    b=b.replace('--private-history=', '--private-provider-stream=')
    (dst/'BookDriver.java').write_text(b)

    kinds='"OI_ONLY","PRIOR","OFF_TICK","DESYNC","CROSSED","REORDER","SHOCK","FRACTIONAL_OI"'
    n=n.replace('"SAME","AFTER"', '"SAME","AFTER",'+kinds)
    n=n.replace('var initial=event', '''if(kind.equals("OFF_TICK")) quote.put(MarketObservation.Field.PRICE,new Scalar(new BigDecimal("150.001")));
            if(kind.equals("FRACTIONAL_OI")) quote.put(MarketObservation.Field.OI,new Scalar(new BigDecimal("1.5")));
            if(kind.equals("DESYNC")) at=at.plusMillis(300);
            if(kind.equals("CROSSED")) quote.put(asks,side(true,5,false));
            if(kind.equals("SHOCK")) {
                quote.put(MarketObservation.Field.PRICE,new Scalar(new BigDecimal("450")));
                quote.remove(bids); quote.remove(asks);
            }
            var initial=event''')
    n=n.replace('System.out.println(kind+" "', '''if(kind.equals("OI_ONLY") || kind.equals("REORDER")) {
                var oi=event(book,14,Kind.OI_ONLY,Map.of(MarketObservation.Field.OI,new Scalar(BigDecimal.valueOf(900))),null,CLOCK,CLOCK);
                if(kind.equals("REORDER")) items.add(0,oi); else items.add(oi);
            }
            if(kind.equals("PRIOR")) items.add(event(book,14,Kind.PREVIOUS_CLOSE,Map.of(
                    MarketObservation.Field.PRIOR_CLOSE,new Scalar(BigDecimal.valueOf(999))),null,CLOCK,CLOCK));
            System.out.println(kind+" "''')
    b=b.replace('"STALE","DISJOINT"', '"STALE","DISJOINT",'+kinds)
    b=b.replace('var knowledge=Instant.parse', '''if(label.equals("L20")) {
            try {
                var more=JSON.readTree(Path.of("docs/verification/VYT-E2E-QFAE-15/checks/synthetic.json").toFile());
                calc.set("analytics",more.get("analytics"));
                calc.set("advanced",more.get("advanced"));
                ((com.fasterxml.jackson.databind.node.ObjectNode)calc.get("policy")).set("positioning",more.get("positioning"));
            } catch(java.io.IOException ex) { throw new java.io.UncheckedIOException(ex); }
        }
        var knowledge=Instant.parse''')
    (dst/'BoundarySource.java').write_text(n)
    (dst/'BookDriver.java').write_text(b)

    b=b.replace('||label.endsWith("ONLY")','')
    # Second approved synthetic session after the frozen archive. Four advancing
    # live-shaped cuts across an LTP shock, loss of primary and recovery.
    flow='"FLOW0","FLOW1","FLOW2","FLOW3"'
    b=b.replace('"REORDER","SHOCK"',flow+',"REORDER","SHOCK"')
    n=n.replace('"REORDER","SHOCK"',flow+',"REORDER","SHOCK"')
    n=n.replace('System.out.println(kind+" "', '''if(kind.startsWith("FLOW")) {
                int step=kind.charAt(4)-'0';
                var fresh=CLOCK.plusSeconds(602+step);
                var shifted=new ArrayList<Observation>();
                for(var original:items) {
                    var packetSource=original.source();
                    var m=packetSource.scope();
                    boolean primary=m.provider().equals("DHAN");
                    if(primary && step==2) continue;
                    var fieldsCopy=new EnumMap<MarketObservation.Field,Value>(packetSource.fields());
                    if(m.equals(book)) {
                        fieldsCopy.put(MarketObservation.Field.PRICE,new Scalar(BigDecimal.valueOf(step==1?450:150)));
                        if(step==1) { fieldsCopy.remove(bids); fieldsCopy.remove(asks); }
                    }
                    shifted.add(event(m,(int)packetSource.delivery().frame()+100*(step+1),Kind.FULL,fieldsCopy,null,fresh,fresh));
                }
                items=shifted;
            }
            System.out.println(kind+" "''')
    b=b.replace('var knowledge=Instant.parse', '''if(label.startsWith("FLOW")) {
            var at=Instant.parse(calc.get("market").asText());
            var open=at.plusSeconds(600);
            int second=label.charAt(4)-'0';
            calc.put("market",open.plusSeconds(2+second).toString());
            var times=(com.fasterxml.jackson.databind.node.ArrayNode)calc.at("/references/sessions");
            for(var old:times.deepCopy()) {
                ((com.fasterxml.jackson.databind.node.ObjectNode)old).put("from",open.toString()).put("to",open.plusSeconds(600).toString());
                times.add(old);
            }
        }
        var knowledge=Instant.parse''')
    b=b.replace('var broker=new','''var baseCommand=parse(jobs.get("HYBRID-L5"),MbdcImport.Submission.class);
        var withdrawal=baseCommand.calculation();
        var known=Instant.parse(withdrawal.get("knowledge").asText()).plusNanos(1000);
        withdrawal.put("withdraw",true).put("cause",id(88888).toString())
                .put("predecessor",digest(jobs.get("HYBRID-L5"))).put("knowledge",known.toString());
        jobs.put("closed",bytes(new MbdcImport.Submission(baseCommand.manifest(),baseCommand.journal(),null,withdrawal)));
        var broker=new''')
    b=b.replace('"HYBRID-L20","HYBRID-WITHDRAWAL"', '"HYBRID-L20","HYBRID-WITHDRAWAL","HYBRID-L5","closed"')
    (dst/'BoundarySource.java').write_text(n)
    (dst/'BookDriver.java').write_text(b)
