import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;

/** Synthetic internal quote codec only. This layout is an experiment, not a wire contract. */
public final class WireProbe {
    private static final int BYTES = 69;
    private static volatile long sink;

    public record Quote(UUID instrument, int partition, long offset, long eventSeconds, int eventNanos,
                        long knowledgeSeconds, int knowledgeNanos, long bidTicks, long askTicks) {}

    public static void main(String[] args) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        Quote[] quotes = new Quote[1024];
        for (int i = 0; i < quotes.length; i++) {
            quotes[i] = new Quote(new UUID(7, i), i % 4, i, 1_800_000_000L, i * 17,
                    1_800_000_000L, i * 19, 1000 + i, 1002 + i);
        }
        for (boolean binary : new boolean[]{false, true, true, false}) {
            var bean = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
            long[] samples = new long[2_000];
            long countBytes = 0;
            long countAllocated = 0;
            for (int i = -2_000; i < samples.length; i++) {
                long groupBytes = 0;
                long checksum = 0;
                long before = bean.getCurrentThreadAllocatedBytes();
                long start = System.nanoTime();
                for (int j = 0; j < 32; j++) {
                    Quote input = quotes[(i + j) & (quotes.length - 1)];
                    byte[] bytes = binary ? encode(input) : mapper.writeValueAsBytes(input);
                    Quote output = binary ? decode(bytes) : mapper.readValue(bytes, Quote.class);
                    if (!input.equals(output)) throw new AssertionError("quote round trip");
                    groupBytes += bytes.length;
                    checksum += output.offset() + output.bidTicks();
                }
                long elapsed = System.nanoTime() - start;
                if (i >= 0) {
                    samples[i] = elapsed;
                    countBytes += groupBytes;
                    countAllocated += bean.getCurrentThreadAllocatedBytes() - before;
                }
                sink = checksum;
            }
            double operations = samples.length * 32.0;
            double rate = operations * 1e9 / Arrays.stream(samples).sum();
            Arrays.sort(samples);
            System.out.printf(Locale.ROOT,
                    "wire %s roundtrips_per_s=%.0f bytes_per_event=%.1f allocated_per_event=%.1f group_ns=%d/%d/%d/%d%n",
                    binary ? "fixed-le" : "json", rate, countBytes / operations, countAllocated / operations,
                    samples[999], samples[1899], samples[1979], samples[1997]);
        }
        byte[] malformed = encode(quotes[0]);
        malformed[0] = 2;
        requireRejected(malformed);
        requireRejected(new byte[BYTES - 1]);
    }

    private static byte[] encode(Quote q) {
        return ByteBuffer.allocate(BYTES).order(ByteOrder.LITTLE_ENDIAN).put((byte) 1)
                .putLong(q.instrument.getMostSignificantBits()).putLong(q.instrument.getLeastSignificantBits())
                .putInt(q.partition).putLong(q.offset).putLong(q.eventSeconds).putInt(q.eventNanos)
                .putLong(q.knowledgeSeconds).putInt(q.knowledgeNanos).putLong(q.bidTicks).putLong(q.askTicks).array();
    }

    private static Quote decode(byte[] bytes) {
        if (bytes.length != BYTES || bytes[0] != 1) throw new IllegalArgumentException("unsupported quote record");
        var buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).position(1);
        return new Quote(new UUID(buffer.getLong(), buffer.getLong()), buffer.getInt(), buffer.getLong(),
                buffer.getLong(), buffer.getInt(), buffer.getLong(), buffer.getInt(), buffer.getLong(), buffer.getLong());
    }

    private static void requireRejected(byte[] bytes) {
        try {
            decode(bytes);
            throw new AssertionError("invalid schema must be rejected");
        } catch (IllegalArgumentException expected) {
            // The prototype verifies only version and envelope length.
        }
    }
}
