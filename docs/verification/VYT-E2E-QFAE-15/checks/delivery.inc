            // PostgreSQL stores capture knowledge at exact micros. Never round a query up.
            var opts=new ArrayList<AnalyticalRead.Query>();
            for(String key:List.of("authority-HEAD","authority-REVOKE_-1","authority-REVOKE_-1_RESTORED",
                    "authority-REVOKE_0","authority-REVOKE_0_RESTORED","authority-REVOKE_1",
                    "authority-REVOKE_1_RESTORED","authority-DENY_-1","HYBRID-L20","HYBRID-WITHDRAWAL")) {
                var cmd=JSON.readTree(jobs.get(key)).required("calculation");
                var knot=Instant.parse(cmd.get("knowledge").asText());
                var v2=new AnalyticalRead.Query(settings,UUID.fromString(cmd.get("series").asText()),knot,
                        root.resolve("v2-"+key+".json"));
                if(opts.size()>0 && opts.size()<8) {
                    var prevQuery=opts.getLast();
                    assertEquals(AnalyticalRead.head(sql,prevQuery).digest(),AnalyticalRead.head(sql,
                            new AnalyticalRead.Query(settings,v2.series(),knot.minusNanos(1),v2.output())).digest());
                    assertEquals(digest(jobs.get(key)),AnalyticalRead.head(sql,
                            new AnalyticalRead.Query(settings,v2.series(),knot.plusNanos(1),v2.output())).digest());
                }
                assertEquals(digest(jobs.get(key)),AnalyticalRead.head(sql,v2).digest());
                opts.add(v2);
                AnalyticalDelivery.process(sql,new AnalyticalDelivery.Command(v2,AnalyticalDelivery.Action.EXPORT,"isolated",Instant.now()));
            }
            var firstQuery=opts.getFirst();
            assertThrows(IllegalArgumentException.class,()->AnalyticalDelivery.process(sql,new AnalyticalDelivery.Command(
                    firstQuery,AnalyticalDelivery.Action.ACKNOWLEDGE,"isolated",firstQuery.knowledge())));
            assertThrows(IllegalArgumentException.class,()->AnalyticalDelivery.process(sql,new AnalyticalDelivery.Command(
                    opts.get(1),AnalyticalDelivery.Action.ACKNOWLEDGE,"isolated",Instant.now())));
            var before=Files.readAllBytes(firstQuery.output());
            var bad=JSON.readTree(before);
            ((com.fasterxml.jackson.databind.node.ObjectNode)bad.at("/values/0")).put("value",777);
            Files.write(firstQuery.output(),bytes(bad));
            assertThrows(IllegalArgumentException.class,()->AnalyticalDelivery.process(sql,new AnalyticalDelivery.Command(
                    firstQuery,AnalyticalDelivery.Action.ACKNOWLEDGE,"isolated",Instant.now())));
            Files.write(firstQuery.output(),before);
            for(var v2:opts) {
                var receipt=new AnalyticalDelivery.Command(v2,AnalyticalDelivery.Action.ACKNOWLEDGE,"isolated",Instant.now());
                AnalyticalDelivery.process(sql,receipt);
                if(v2==firstQuery) {
                    var file=root.resolve("ack.json");
                    Files.write(file,bytes(receipt));
                    var args=new ArrayList<>(pb.command());
                    args.set(args.size()-1,"--private-analytical-delivery="+file);
                    var report=pb.command(args).redirectOutput(root.resolve("ack.log").toFile()).start();
                    assertTrue(report.waitFor(60,java.util.concurrent.TimeUnit.SECONDS));
                    assertEquals(0,report.exitValue());
                }
            }
            assertEquals(opts.size(),sql.queryForObject("select count(*) from history_analytical_receipt",Integer.class));
            System.out.println("ACKNOWLEDGED "+opts.size()+" replay=1 changed=denied skipped=denied early=denied");
