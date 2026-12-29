# Reproduction on disposable resources

Use the repository root, a fresh scratch directory outside Git inputs and a JDK 21 test environment. No credentials for broker services, licensed history or account positions. No outbound data publication. Keep generated captures, class files, Maven and Kafka logs and database volumes private. The checked-in probes contain only synthetic recipes. The source of the [fixture gates and full Maven flags](../VYT-E2E-QFAE-10/run.md) remains applicable.

1. On the clean 106adad979940f9065c1f6ace54ca53aca321371 baseline, build a separate package with its own target/test-classes. Compile just checks/Reproduce.java against that package using the classpath below. Run Reproduce. Preserve its output. Repeat using the new package. Use independent directories for the two runs.
2. For the clean verification use loopback PostgreSQL 17 disposable trigger/outbox data and PostgreSQL 16 with TimescaleDB for disposable chain/application schemas. Use the QFAE-06 and QFAE-10 fixture prerequisites. The history driver insists on a localhost IPv4 JDBC URL ending in /qfae_chain_test and a disposable local trust role. The scripts use embedded KRaft. Clear inherited service secrets, live candle variables and service endpoints. Use a warmed Maven dependency cache.
3. Run the [QFAE-10 commands through clean verify](../VYT-E2E-QFAE-10/run.md), including the explicit test, JDBC and benchmark flags. Substitute the current checks directory for regression.py. That script reads the staged or committed build-input population and the Surefire reports. It recursively checks older occurrence identities and outcomes. Check every exit code.
4. Use an argument file as described by [QFAE-07](../VYT-E2E-QFAE-07/run.md). Its -cp value is a quoted platform-separated classpath consisting of an empty probe output directory, target/test-classes, extracted BOOT-INF/classes from the new package and Maven test dependencies. Exclude ordinary target/classes to make the class origin unambiguous. Set the variables below to the corresponding absolute paths. Use the packaged JAR from that same verify. Set both BLAS and OpenMP to one thread. Each rehearsal target directory must be new.

```powershell
$base = 'docs/verification'
$here = "$base/VYT-E2E-QFAE-11/checks"
$prior = "$base/VYT-E2E-QFAE-10/checks"
$risk = "$base/VYT-E2E-QFAE-08/checks"
$package = 'com.qfae.ingestion.shadow'
$flags = @('-Xmx550m','-XX:ActiveProcessorCount=2',"@$argsFile")
$probe = @('-Xmx480m','-XX:ActiveProcessorCount=2',"@$argsFile")
$env:OPENBLAS_NUM_THREADS = '1'
$env:OMP_NUM_THREADS = '1'
python -B "$here/regression.py"
python -B "$here/identity.py" $probeDir
java @flags "$package.HistoryRehearsal" "$scratch/verified" $jar $isolatedChainJdbc portfolio
java @flags "$package.HistoryRehearsal" "$scratch/baseline" $jar $isolatedChainJdbc analytics
javac -proc:none "@$argsFile" -d $probeDir "$here/Reproduce.java" "$here/StrategyProbe.java" "$here/CombinedBench.java" "$here/BoundaryProbe.java" "$prior/StudyProbe.java" "$prior/Findings.java" "$prior/Causality.java" "$risk/GreekProbe.java"
java @probe "$package.CombinedBench"
java @probe "$package.Reproduce"
java @probe "$package.Findings" | Set-Content -Encoding ascii "$scratch/testcandidate.log"
java @probe "$package.Causality"
java @probe "$package.StudyProbe" $scratch
java @probe "$package.StrategyProbe" $scratch
java @probe "$package.BoundaryProbe"
python -B "$here/reference.py" $scratch --worker
python -B "$prior/reference.py" $scratch "$scratch/baseline" $exchangeControl
```

The last command uses the QFAE-10 exchange-only control folder, which can be regenerated with HistoryRehearsal mode exchange and its own output directory. Omit both folder arguments for kernel checks only. Python 3.12, mpmath 1.3 and the QFAE-10 reference environment with NumPy, SciPy, statsmodels, pandas, arch and TA-Lib were used. Keep assertions enabled. The new reference requires mpmath and the standard library.

## Interpreting evidence

* The build ledger sorts every relative file path in src, .mvn and pom.xml with forward slashes. Convert CRLF to LF, compute SHA-256 per file, then hash the UTF-8 concatenation of lowercase hashes, two spaces, path and LF. Check the pre-clean ledger, Git implementation tree and checked-out files. Compare all non-directory BOOT-INF/classes entries with extracted classes and target/classes. JAR timestamps can differ across rebuilds.
* StudyProbe produces numerics.json and StrategyProbe produces strategy.json. BoundaryProbe checks 33 recipes in both directions and two custom package instances, delayed openings, truncated coverage, native cohorts, hedge systems and a transport/time matrix. Reproduce and Causality use precisely the same compiled production classes. No Python path imports Java calculation code.
* The reference compares exact Fractions at knots, interiors and a remote tail price against direct exercise and checks analytic slopes using central differences inside each segment. It checks masses at p=0.001 through 0.499, just above and below 0.07 and 1e−80 at 14 sizes. It uses arithmetic-progression tail sums, 55-digit normal integrals and mixed numerical differentiation. It checks reflected SAR, direct historical Wilder weights, classified shapes, execution and inferred TPO populations, dates, charges, cash flows, gradients, shocks and surface prices. Compare only admissible quantities. The original market and corrected market are different distributions of evidence.
* Predetermined tolerances in reference.py are absolute plus relative. Examples include exact contractual coefficients and rank, ES 2e−12 plus 1e−15 relative, SAR and Supertrend 1e−10, price 3e−10 for initial valuation or 5e−10 for scenarios, aggregated raw Greek 5e−6 plus 2e−10 relative, INR scenario total 5e−7. A 1e−8 attribution check tests reconciliation, never closeness of a truncated Taylor approximation to the true price.
* The packaged control and treatment share synthetic inputs and the same original worker limits. Inspect committed0 through committed6 for portfolio and committed0 through committed3 for the control. CombinedBench rotates job ordering for 12 warm-ups and 100 measured jobs per case in one JVM. The local probe timings use the existing GreekProbe harness. No sustained deployment claim follows from them.
