    static String brokers;
    static String topic;

    public static void main(String[] args) throws Exception {
        brokers=args[0];
        topic=args[1];
        assertTrue(brokers.matches("(localhost|127[.]0[.]0[.]1):[0-9]+"));
        assertEquals("mbdc.market.notice.v1",topic);
        var review=new FreshMarketReviewTest();
        review.fixedNextDayCandidateRequiresScopedIndependentApprovalAndKeepsOriginal();
        review.authorizedReplacementSurvivesRollbackAndRepeatedAcknowledgement();
        System.out.println("FRESH upstream committed reviews and rollback controls complete");
    }

    // Coordinate only by identity. QFAE gets the actual bars, clocks, proofs and decisions from Kafka.
    static void handoff(Rig f,String phase,UUID root,UUID event,boolean leavePending) throws Exception {
        var id=Path.of(phase+".binding");
        Files.writeString(id,root+" "+event,StandardOpenOption.CREATE_NEW);
        Files.createFile(Path.of(phase+".ready"));
        long limit=System.nanoTime()+Duration.ofMinutes(4).toNanos();
        while (!Files.exists(Path.of(phase+".allow"))) {
            if (System.nanoTime()>limit || Files.exists(Path.of("cancel"))) throw new AssertionError("timeout "+phase);
            Thread.sleep(100);
        }
        var props=new KafkaProperties();
        props.setBootstrapServers(List.of(brokers));
        var factory=new KafkaProducerConfig(JSON,props).durableProducerFactory();
        try {
            var sender=new MarketNoticePublisher(f.db,JSON,new KafkaTemplate<>(factory),topic,30000);
            for (int n=0;n<2;n++) {
                boolean rollback=n==0 || leavePending;
                f.tx.executeWithoutResult(tx->{
                    try { sender.dispatch(); }
                    catch(Exception e) { throw new AssertionError(e); }
                    if (rollback) tx.setRollbackOnly();
                });
                assertEquals(!rollback,f.db.queryForObject("SELECT sent_at IS NOT NULL FROM market_notice WHERE id=?",
                        Boolean.class,event));
            }
            System.out.println("FRESH "+phase+" two acknowledgements, local pending="+leavePending);
        } finally { ((DefaultKafkaProducerFactory<?,?>)factory).destroy(); }
    }
