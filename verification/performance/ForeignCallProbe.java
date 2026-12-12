import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import static java.lang.foreign.ValueLayout.JAVA_DOUBLE;

/** Measures scalar ABI plus kernel on a bounded prepared input set. No serving dependencies. */
public final class ForeignCallProbe {
    private static volatile double sink;

    public static void main(String[] args) throws Throwable {
        try (var arena = Arena.ofConfined()) {
            var address = SymbolLookup.libraryLookup(Path.of(args[0]), arena)
                    .find("prepared_price").orElseThrow();
            var call = Linker.nativeLinker().downcallHandle(address,
                    FunctionDescriptor.of(JAVA_DOUBLE, JAVA_DOUBLE, JAVA_DOUBLE, JAVA_DOUBLE, JAVA_DOUBLE, JAVA_DOUBLE));
            double value = (double) call.invokeExact(100.0, 100.0, 0.0, .2, 1.0);
            if (Math.abs(value - 7.965567455405796) > 1e-12) throw new AssertionError("unexpected ABI result");
            for (int i = 0; i < 12_000; i++) sink = sum(call, i);
            long[] samples = new long[8_000];
            double sum = 0;
            for (int i = 0; i < samples.length; i++) {
                long start = System.nanoTime();
                sum += sum(call, i);
                samples[i] = System.nanoTime() - start;
            }
            sink = sum;
            double rate = samples.length * 64.0 * 1e9 / Arrays.stream(samples).sum();
            Arrays.sort(samples);
            System.out.printf(Locale.ROOT, "ffm %s prices_per_s=%.0f group_ns=%d/%d/%d/%d checksum=%.6f%n",
                    args[1], rate, samples[3999], samples[7599], samples[7919], samples[7991], sink);
        }
    }

    private static double sum(MethodHandle call, int offset) throws Throwable {
        double total = 0;
        for (int j = 0; j < 64; j++) {
            double center = ((offset + j) & 63) * .001;
            total += (double) call.invokeExact(100.0, 100.0, center, .2, 1.0);
        }
        return total;
    }
}
