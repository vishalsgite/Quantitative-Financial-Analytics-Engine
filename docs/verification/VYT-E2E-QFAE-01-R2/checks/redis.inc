        var isolatedRedis=(org.testcontainers.containers.GenericContainer<?>)
            org.springframework.test.util.ReflectionTestUtils.getField(MarketDataServiceApplicationTests.class,"REDIS");
        assertNotNull(isolatedRedis);
        assertFalse(isolatedRedis.isRunning());
        try (var unused=new java.net.ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"))) {
            isolatedRedis.setPortBindings(java.util.List.of("127.0.0.1:"+unused.getLocalPort()+":6379"));
        }
---restart---
        // Only the redis:7 fixture created by this exact S1 test context.
        var cache=(org.testcontainers.containers.GenericContainer<?>)
            org.springframework.test.util.ReflectionTestUtils.getField(MarketDataServiceApplicationTests.class,"REDIS");
        assertNotNull(cache);
        assertTrue(cache.isRunning() && cache.getDockerImageName().endsWith("redis:7-alpine"));
        var cacheId=cache.getContainerId();
        int mapped=cache.getFirstMappedPort();
        var cacheRun=cache.execInContainer("redis-cli","INFO","server").getStdout().lines()
                .filter(x->x.startsWith("run_id:")).findFirst().orElseThrow();
        String newKey="mds:quote:"+mappings.live(3074,false).orElseThrow().canonical();
        assertEquals("0",cache.execInContainer("redis-cli","EXISTS",newKey,"mds:quote:token:3074").getStdout().trim());
        cache.getDockerClient().restartContainerCmd(cacheId).withTimeout(5).exec();
        await().atMost(Duration.ofSeconds(12)).ignoreExceptions().until(()->{
            var live=cache.execInContainer("redis-cli","INFO","server").getStdout().lines()
                    .filter(x->x.startsWith("run_id:")).findFirst().orElseThrow();
            return cache.getContainerId().equals(cacheId)&&!cacheRun.equals(live);
        });
        var bindings=cache.getDockerClient().inspectContainerCmd(cacheId).exec().getNetworkSettings()
                .getPorts().getBindings().get(com.github.dockerjava.api.model.ExposedPort.tcp(6379));
        assertEquals(1,bindings.length);
        assertEquals("127.0.0.1",bindings[0].getHostIp());
        assertEquals(mapped,Integer.parseInt(bindings[0].getHostPortSpec()));
        System.out.println("R2 same loopback port retained after Redis restart");
        System.out.println("R2 disposable Redis process replaced, extra PE absent before injection");
---after---
        await().atMost(Duration.ofSeconds(15)).ignoreExceptions().untilAsserted(()->{
            var quote=quotes.getLatestQuote(3074).orElseThrow();
            assertEquals(0,quote.lastPrice().compareTo(java.math.BigDecimal.valueOf(150)));
            assertTrue(Integer.parseInt(cache.execInContainer("redis-cli","EXISTS",newKey,"mds:quote:token:3074")
                    .getStdout().trim())>=1);
        });
        System.out.println("R2 Redis new PE key exists, gateway pinned price 150");
