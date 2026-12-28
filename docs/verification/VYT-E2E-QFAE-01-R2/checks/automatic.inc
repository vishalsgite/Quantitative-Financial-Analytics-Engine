            // A separate subscription-driven run. No producer for requests,
            // admissions, certificates or work exists in this observer.
            var required=Set.of(expiry(day).toString(),expiry(day.plusDays(7)).toString());
            var matched=new HashSet<String>();
            long deadline=System.nanoTime()+Duration.ofSeconds(38).toNanos();
            int checked=0;
            while (System.nanoTime()<deadline && checked<2) {
                Thread.sleep(500);
                checked=db.queryForObject("""
                        SELECT count(distinct payload#>>'{payload,expiry}') FROM shadow_chain_observation
                        WHERE payload->>'eligibleForPointInTime'='true'
                        AND (payload->>'eventAt')::timestamptz>=?
                        """,Integer.class,java.sql.Timestamp.from(stamp));
            }
            Thread.sleep(2000);
            var sourceRows=scan(INPUT.getFirst());
            var accepted=scan(OWN.journal());
            expect(sourceRows.size()==17&&accepted.size()==16&&scan(OWN.rejected()).size()==1,"input inventory");
            var receipts=scan(CUT.admissions());
            var proofs=scan(CUT.certified());
            var chains=scan(CUT.observations());
            var contracts=scan(CUT.contracts());
            scan(CUT.lifecycle());
            var seen=new HashSet<String>();
            var ids=new HashSet<String>();
            int legs=0;
            for (var row:chains) {
                var chainKey=row.required("eventId").asText();
                expect(seen.add(chainKey),"duplicate cadence result");
                var at=Instant.parse(row.required("eventAt").asText());
                expect(at.getEpochSecond()%2==0 && at.getNano()==0,"cadence clock");
                expect(db.queryForObject("select count(*) from shadow_chain_observation where event_id=?::uuid and payload=?::jsonb",
                        Integer.class,chainKey,row.toString())==1,"SQL chain");
                if (at.isBefore(stamp)||!row.required("eligibleForPointInTime").booleanValue()) continue;
                var series=row.at("/payload/expiry").asText();
                expect(required.contains(series),"expiry");
                int n=series.equals(expiry(day).toString())?6:2;
                var selected=row.at("/payload/legs");
                if(selected.size()!=n) continue;
                expect(row.at("/payload/coverage/sourcePrefixVerified").asBoolean(),"prefix");
                for(var leg:selected) {
                    expect(leg.path("rawOpenInterest").asLong()==5000000L &&
                            leg.path("rawCumulativeVolume").asLong()==1000000L,"option OI or volume");
                    expect(leg.at("/input/eventAt").asText().equals(stamp.toString()),"wrong option generation");
                    var contract=leg.required("contract").asText();
                    var packet=contracts.stream().filter(v->v.required("chainEventId").asText().equals(chainKey)
                            &&v.required("contractId").asText().equals(contract)).toList();
                    expect(packet.size()==1&&leg.equals(packet.getFirst().required("contract")),"contract multiplicity");
                    expect(db.queryForObject("select count(*) from shadow_contract_observation where event_id=?::uuid and payload=?::jsonb",
                            Integer.class,packet.getFirst().get("eventId").asText(),packet.getFirst().toString())==1,"SQL contract");
                    legs++;
                }
                matched.add(series);
            }
            for(var p:proofs) expect(p.hasNonNull("prefix"),"missing automatic proof");
            expect(!receipts.isEmpty()&&proofs.size()>=2&&matched.equals(required),"automatic coverage "+matched);
            System.out.println("R2 AUTOCUTS admissions="+receipts.size()+" proofs="+proofs.size()+" chains="+chains.size()
                    +" contracts="+contracts.size()+" current legs="+legs);
