import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.model.PricingModelType;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;

/** Isolated, single-thread production price probe. The driver supplies the shared fixture. */
public final class KernelProbe {
    private static volatile double sink;

    private record Case(BlackScholesFormula.Prepared prepared, double vol) {}

    public static void main(String[] args) throws IOException {
        Case[] cases;
        try (var lines = Files.lines(Path.of(args[0]))) {
            cases = lines.map(KernelProbe::parse).toArray(Case[]::new);
        }
        if (args[1].equals("values")) {
            for (var c : cases) {
                var v = c.prepared.evaluate(c.vol);
                System.out.printf(Locale.ROOT, "%.17g,%s%n", v.price(), v.status());
            }
            return;
        }
        int group = Integer.parseInt(args[1]);
        for (int i = 0; i < 12_000; i++) sink = run(cases, group, i);
        long[] samples = new long[8_000];
        double sum = 0;
        for (int i = 0; i < samples.length; i++) {
            long start = System.nanoTime();
            sum += run(cases, group, i);
            samples[i] = System.nanoTime() - start;
        }
        sink = sum;
        Arrays.sort(samples);
        double rate = (double) samples.length * group * 1e9 / Arrays.stream(samples).sum();
        System.out.printf(Locale.ROOT, "java group=%d prices_per_s=%.0f group_ns=%d/%d/%d/%d checksum=%.6f%n",
                group, rate, samples[3999], samples[7599], samples[7919], samples[7991], sink);
    }

    private static Case parse(String line) {
        String[] f = line.split(",");
        var type = f[0].equals("76") ? PricingModelType.BLACK_76 : PricingModelType.BLACK_SCHOLES_MERTON;
        var input = new BlackScholesFormula.Input(type, f[1].equals("1"), Double.parseDouble(f[2]),
                Double.parseDouble(f[3]), Double.parseDouble(f[4]), Double.parseDouble(f[5]), Double.parseDouble(f[6]));
        return new Case(BlackScholesFormula.prepare(input), Double.parseDouble(f[7]));
    }

    private static double run(Case[] cases, int group, int offset) {
        double total = 0;
        int index = offset % cases.length;
        for (int j = 0; j < group; j++) {
            Case c = cases[index];
            total += c.prepared.price(c.vol);
            if (++index == cases.length) index = 0;
        }
        return total;
    }
}
