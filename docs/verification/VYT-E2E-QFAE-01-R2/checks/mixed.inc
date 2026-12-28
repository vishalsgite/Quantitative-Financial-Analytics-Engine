            var roster=List.of(257,513,1026,1282,1538,1794,2050,2306,2562,2818,3074);
            check(roster.equals(new ArrayList<>(inputs.keySet())),"roster");
            // India VIX is its own context with no option placement. Both NIFTY
            // spot and its future replicate to the two configured expiries.
            var vix=UUID.fromString(inputs.get(513).at("/metadata/canonicalInstrumentId").textValue());
            check(!vix.equals(spot) && manifest.placements().stream().noneMatch(p->p.shard().underlyingId().equals(vix)),"VIX placement");
            int total=60_000, rate=1000;
            var acks=new java.util.concurrent.atomic.AtomicInteger();
            var sent=new java.util.concurrent.atomic.AtomicInteger();
            var submits=new long[total];
            var done=new long[total];
            var mask=new int[total];
            var keys=manifest.placements().stream().map(p->"0|"+plan.epoch()+"|"+p.shard().key()).toList();
            owners(bootstrap,group,1,ticks);
            long base=System.currentTimeMillis()+1500;
            long initial=System.nanoTime()+(base-System.currentTimeMillis())*1_000_000;
            Files.writeString(scratch.resolve("origin.pending"),Long.toString(base));
            Files.move(scratch.resolve("origin.pending"),scratch.resolve("origin"));
            var sender=java.util.concurrent.CompletableFuture.runAsync(()->{
                try (var feed=new KafkaProducer<>(Map.of("bootstrap.servers",bootstrap,"acks","all"),
                        Serdes.String().serializer(),Serdes.ByteArray().serializer())) {
                    for(int n=0;n<total;n++) {
                        int token=roster.get(n%11);
                        var event=inputs.get(token);
                        var t=start.plusSeconds(n/rate);
                        var at=t.plusMillis(n%rate);
                        var p=event.withObject("/payload");
                        var wire=p.withObject("/wireObservation");
                        event.withObject("/metadata").put("eventId",new UUID(token,n+1).toString()).put("timestamp",at.toString());
                        p.put("exchangeTimestamp",t.toString()).put("systemIngressTimestamp",at.toString());
                        wire.withObject("/delivery").put("frame",n*4096+token);
                        var fields=wire.withObject("/fields");
                        fields.put("exchangeSeconds",t.getEpochSecond());
                        if(token>769) {
                            fields.put("lastTradeSeconds",t.getEpochSecond());
                            p.put("lastTradedTimestamp",t.toString()).put("openInterest",token*100L+n).put("totalVolume",1000000+n%5000);
                            ((ObjectNode)p.at("/marketDepth/bids/0")).put("quantity",50+n%53);
                        }
                        var value=json.writeValueAsBytes(event);
                        long due=initial+1_000_000L*n;
                        for(long left; (left=due-System.nanoTime())>0;)java.util.concurrent.locks.LockSupport.parkNanos(left);
                        final int seq=n;
                        feed.send(new ProducerRecord<>(ticks,0,t.toEpochMilli(),event.at("/metadata/canonicalInstrumentId").textValue(),value),
                                (md,ex)->{if(ex==null&&md.offset()==seq)acks.incrementAndGet();});
                        submits[n]=System.nanoTime()-initial;
                        sent.incrementAndGet();
                    }
                    feed.flush();
                } catch(Exception ex){throw new IllegalStateException(ex);}
            });
            var assigned=List.of(new TopicPartition(topics.journal(),0),new TopicPartition(topics.progress(),0));
            int stages=0,complete=0,dueCut=0,journals=0,high=0;
            var expected=new HashMap<Instant,Set<Instant>>();
            long maxAge=0;
            try(var c=new KafkaConsumer<>(Map.of("bootstrap.servers",bootstrap,"enable.auto.commit",false,
                        "isolation.level","read_committed"),Serdes.String().deserializer(),Serdes.ByteArray().deserializer())) {
                c.assign(assigned);
                c.seekToBeginning(assigned);
                int frontier=0;
                while(complete<total && System.nanoTime()<initial+150_000_000_000L) {
                    if(sender.isCompletedExceptionally())sender.join();
                    for(var record:c.poll(Duration.ofMillis(75))) {
                        int n,bit;
                        if(record.topic().equals(topics.journal())) {
                            var o=json.readValue(record.value(),ShadowTopology.JournalEntry.class).observation();
                            n=Math.toIntExact(o.source().offset());
                            int token=roster.get(n%11);
                            bit=1;
                            check(o.source().eventId().equals(new UUID(token,n+1)) && o.instrument().providerToken()==token
                                    && o.quality().eligible(),"journal identity or quality "+n+" "+o.quality());
                            var t=start.plusSeconds(n/rate);
                            check(o.clocks().marketAt().equals(t) && o.clocks().upstreamPublishedAt().equals(t.plusMillis(n%rate)),"source time");
                            maxAge=Math.max(maxAge,Duration.between(t,o.clocks().knownAt()).toMillis());
                            var quote=(CanonicalObservation.Quote)o.body();
                            if(token>769)check(quote.openInterest()==token*100L+n && quote.totalVolume()==1000000L+n%5000
                                      && quote.marketDepth().bids().getFirst().quantity()==50+n%53,"journal quantities");
                            journals++;
                        } else {
                            var p=json.readValue(record.value(),ShadowTopology.Progress.class);
                            n=Math.toIntExact(p.source().offset());
                            check(p.source().topic().equals(ticks)&&p.source().partition()==0&&p.disposition().name().equals("ACCEPTED"),
                                    "source disposition "+n+" "+p.stage()+" "+p.disposition());
                            bit=switch(p.stage()) {
                                case "ingress" -> 2;
                                case "router" -> 4;
                                case "context" -> 8;
                                case "shard" -> {
                                    check(keys.contains(p.route()),"shard identity");
                                    yield keys.getFirst().equals(p.route())?16:32;
                                }
                                default -> throw new AssertionError(p.stage());
                            };
                            stages++;
                        }
                        check((mask[n]&bit)==0,"duplicate stage");
                        mask[n]|=bit;
                        int required=7+(n%11==1?8:n%11<3?8+16+32:n%11>=9?32:16);
                        check((mask[n]&~required)==0,"unexpected route "+n+" "+bit);
                        if(mask[n]==required) {
                            complete++;
                            done[n]=System.nanoTime()-initial;
                        }
                        high=Math.max(high,sent.get()-complete);
                    }
                    while(frontier<total&&done[frontier]>0)frontier++;
                    // Dispatch once all independently expected paths up to the market cut arrived.
                    while(dueCut<count && frontier>=(dueCut+1)*rate) {
                        var t=start.plusSeconds(dueCut);
                        var knowledge=start.plusMillis(System.currentTimeMillis()-base);
                        check(knowledge.isBefore(t.plusSeconds(58)),"expired before dispatch "+dueCut+" "+knowledge+" "+t);
                        for(var placement:manifest.placements()) {
                            var req=new ChainCut(plan.epoch(),spot,"NFO","NFO-OPT",placement.shard().expiresAt(),t,knowledge,t.plusSeconds(58),
                                    "qualified-fixture",new ChainCut.Carry(0,0,"mbdc:"+CutIdentity.hash("zero-fixture"),
                                    "synthetic",start.minusSeconds(60),placement.shard().expiresAt(),start.minusSeconds(60)));
                            check(offered.put(t+"|"+placement.shard().expiresAt(),System.nanoTime())==null,"repeat request");
                            for(int attempt=0;attempt<2;attempt++)
                                out.send(new ProducerRecord<>(cuts.requests(),0,knowledge.toEpochMilli(),req.scope(),json.writeValueAsBytes(req))).get();
                            expected.computeIfAbsent(t,key->new HashSet<>()).add(placement.shard().expiresAt());
                            check(submitted.put(req.id().toString(),req)==null,"duplicate");
                        }
                        dueCut++;
                        if(dueCut%12==0)System.out.println("MIXED economicSeconds="+dueCut+" completed="+complete+" submitted="+sent.get());
                    }
                }
                check(c.poll(Duration.ofMillis(300)).isEmpty(),"extra journal or route");
            }
            sender.join();
            int contexts=total/11*3+Math.min(3,total%11);
            int vixContexts=total/11+(total%11>=2?1:0);
            System.out.println("MIXED inventory "+journals+" journals "+stages+" stages "+complete+" complete "+acks.get());
            check(journals==total && acks.get()==total && stages==total*3+2*(contexts-vixContexts) && complete==total && offered.size()==96,"progress");
            var elapsed=new long[total];
            try(var f=Files.newBufferedWriter(scratch.resolve("mixed.tsv"))) {
                f.write("offset\ttoken\toffer_ns\tvalidated_ns\tmask\n");
                for(int i=0;i<total;i++) {
                    elapsed[i]=done[i]-submits[i];
                    check(done[i]<=150_000_000_000L&&elapsed[i]>0,"late progress");
                    f.write(i+"\t"+roster.get(i%11)+"\t"+submits[i]+"\t"+done[i]+"\t"+mask[i]+"\n");
                }
            }
            Arrays.sort(elapsed);
            System.out.println("MIXED 60000 journals progress="+stages+" at60="+Arrays.stream(done).filter(v->v<=60_000_000_000L).count()
                    +" peak="+high+" ingressMaxAgeMs="+maxAge+" lastSubmitNs="+submits[total-1]+" finalNs="+Arrays.stream(done).max().getAsLong()
                    +" latencyNs="+elapsed[29999]+","+elapsed[56999]+","+elapsed[59399]+","+elapsed[59939]+","+elapsed[59999]);
