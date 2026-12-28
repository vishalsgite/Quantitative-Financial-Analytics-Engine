    // A real isolated network hop in front of the existing MBDC broker callback fixtures.
    // Keep MBDC socket-identity/control mocks. No configuration can redirect this relay.
    static final class Peer implements WebSocket.Listener,AutoCloseable {
        final com.marketdata.fixture.LoopbackWs peer=new com.marketdata.fixture.LoopbackWs();
        final java.io.ByteArrayOutputStream bytes=new java.io.ByteArrayOutputStream();
        final WebSocket consumer;
        volatile CompletableFuture<byte[]> next;
        int frames;
        Peer() throws Exception {
            consumer=HttpClient.newBuilder().proxy(java.net.ProxySelector.of(null)).build()
                .newWebSocketBuilder().buildAsync(peer.uri(),this).get(10,java.util.concurrent.TimeUnit.SECONDS);
        }
        public CompletableFuture<Void> onBinary(WebSocket ws,ByteBuffer data,boolean last) {
            byte[] b=new byte[data.remaining()];
            data.get(b);
            bytes.writeBytes(b);
            if(last) {
                var record=bytes.toByteArray();
                bytes.reset();
                next.complete(record);
            }
            ws.request(1);
            return null;
        }
        public void onError(WebSocket ws,Throwable why) {
            if (next!=null) next.completeExceptionally(why);
        }
        synchronized byte[] roundTrip(byte[] input) {
            try {
                next=new CompletableFuture<>();
                peer.binary(input);
                var received=next.get(10,java.util.concurrent.TimeUnit.SECONDS);
                assertArrayEquals(input,received);
                frames++;
                return received;
            } catch(Exception e) { throw new AssertionError(e); }
        }
        ByteBuffer packet(ByteBuffer payload) {
            byte[] wire=new byte[payload.remaining()];
            payload.get(wire);
            return ByteBuffer.wrap(roundTrip(wire));
        }
        public void close() throws Exception {
            consumer.abort();
            peer.close();
        }
    }
    static Peer networkDhan;
