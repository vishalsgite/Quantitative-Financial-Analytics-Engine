# Reproduce QFAE-12

Run from QFAE only in a disposable offline environment. Keep generated captures, databases, caches, Kafka state and logs outside tracked inputs. Use Java 21, UTC, Maven with populated offline cache, the [QFAE-10 clean verify flags and explicit disposable gates](../VYT-E2E-QFAE-10/run.md) and [QFAE-11 test environment](../VYT-E2E-QFAE-11/run.md). Strip broker, live and service variables. Bind only to loopback. Use independent PostgreSQL 17 trigger/outbox fixtures and PostgreSQL 16 with TimescaleDB test databases, including the disposable qfae_chain_test. Embedded KRaft is started by the tests. Check exit status at every step. No service credentials or outside broker endpoints are required.

1. In an isolated copy of dad409247a93852320a44453e6ac7ef5e4dba0bf build the unmodified QFAE-11 package and its test classes. Use the [argument file procedure](../VYT-E2E-QFAE-07/run.md) with that package, a fresh probe directory, target/test-classes, extracted BOOT-INF/classes and Maven test dependencies. Omit target/classes. Compile only this phase's ConversionProbe.java against it. Run com.qfae.ingestion.shadow.ConversionProbe and write plain ASCII output to before.log in the new scratch directory. Do this before any edits. No test source edits are needed in the baseline.
2. At the QFAE-12 revision run the linked QFAE-10 full clean verify command with the same gates. Create a fresh argument file and class directory for the resulting JAR. Keep extracted BOOT-INF/classes under the probe directory. Set the PowerShell variables below to those absolute paths, the new scratch directory, the verified JAR and the disposable chain JDBC URL. Use an empty target for each rehearsal. The QFAE-10 exchange-only comparison can be retained from the original baseline or generated separately using its exchange mode.
3. Use the QFAE-10 and QFAE-11 Python dependencies including NumPy, SciPy, statsmodels, pandas, mpmath, arch and TA-Lib, plus QuantLib 1.44.1. Python assertions must remain enabled. The new oracle uses QuantLib, NumPy and SciPy. Fresh clocks and identifiers change timing and Kafka resources. Compare financial results and the fixture's asserted deterministic fields.

```powershell
$base = 'docs/verification'
$c = "$base/VYT-E2E-QFAE-12/checks"
$p = "$base/VYT-E2E-QFAE-11/checks"
$d = "$base/VYT-E2E-QFAE-10/checks"
$pkg = 'com.qfae.ingestion.shadow'
$probe = @('-Xmx480m','-XX:ActiveProcessorCount=2',"@$argsFile")
$driver = @('-Xmx550m','-XX:ActiveProcessorCount=2',"@$argsFile")
$env:OPENBLAS_NUM_THREADS = '1'
$env:OMP_NUM_THREADS = '1'
java @driver "$pkg.HistoryRehearsal" "$scratch/research" $jar $isolatedChainJdbc research
java @driver "$pkg.HistoryRehearsal" "$scratch/verified" $jar $isolatedChainJdbc portfolio
java @driver "$pkg.HistoryRehearsal" "$scratch/baseline" $jar $isolatedChainJdbc analytics
python -B "$c/regression.py"
javac -proc:none "@$argsFile" -d $probeDir "$base/VYT-E2E-QFAE-08/checks/GreekProbe.java" "$d/StudyProbe.java" "$d/Findings.java" "$d/Causality.java" "$p/StrategyProbe.java" "$p/BoundaryProbe.java" "$p/Reproduce.java" "$c/ModelProbe.java" "$c/ConversionProbe.java" "$c/Workload.java" "$c/Replication.java"
java @probe "$pkg.Findings" | Set-Content -Encoding ascii "$scratch/testcandidate.log"
java @probe "$pkg.Causality"
java @probe "$pkg.Reproduce"
java @probe "$pkg.StudyProbe" $scratch
java @probe "$pkg.StrategyProbe" $scratch
java @probe "$pkg.BoundaryProbe"
java @probe "$pkg.ConversionProbe" | Set-Content -Encoding ascii "$scratch/converted.log"
python -B "$p/reference.py" $scratch --worker
python -B "$d/reference.py" $scratch "$scratch/baseline" $exchangeControl
python -B "$c/reference.py" $scratch --prepare
java @probe "$pkg.ModelProbe" $scratch
python -B "$c/reference.py" $scratch --worker
java @probe "$pkg.Workload"
python -B "$c/identity.py" $probeDir
java @probe "$pkg.Replication"
python -B "$c/controls.py" $scratch
python -B "$c/overlay.py" $scratch
```

## Reading the checks

* [identity.py](checks/identity.py) sorts relative paths with forward slashes under src, .mvn and pom.xml. Hash each CRLF-to-LF normalized file. Hash the concatenation of lowercase SHA-256, two spaces, relative path and LF for each. Compare the clean source, committed tree and pre-run ledger. Compare each packaged class/resource to target/classes and the probe classpath. A rebuilt JAR timestamp can change its archive hash.
* [regression.py](checks/regression.py) reuses prior reconciliation and the 15 QFAE-11 additions. Review Surefire XML, including effective outcomes and the single live skip. Nothing is skipped on detection of a missing numeric dependency.
* [ConversionProbe](checks/ConversionProbe.java) uses tick-rounded prices, separate inversions and the same compiled method against both artifacts. [controls.py](checks/controls.py) checks the artifact with decimal arithmetic, one-tick sensitivity by an independent quadratic solve and independent held-out tail samples.
* [ModelProbe](checks/ModelProbe.java) emits the Java vectors. [reference.py](checks/reference.py) generates independent fit targets before fitting. It uses QuantLib Black, SABR and adaptive Heston, a direct binomial distribution, a SciPy Poisson expectation, share- and cash-measure digital integrals for Bates and Kou, lognormal and mixture laws, continuous integration across ex dates, and scipy.stats survival functions. Predetermined absolute budgets include 3e−7 for transform prices, 2e−6 at extreme Heston parameters, 1e−10 for standard Merton, 0.015 for 1024-step CRR versus the continuous limit and 3e−10 against the discrete law. Monte Carlo tests use four pooled SE plus a separate 0.04 Euler allowance on 100 for Heston and Bates, five SE for martingale, dividend and joint controls. One random seed within a nominal interval is insufficient.
* [overlay.py](checks/overlay.py) reprices surviving committed Heston and Merton option legs using a one-year change of variance clock and direct Poisson-weighted QuantLib Black prices. Compare delta and gamma with independent half-point bumps. Absolute budgets are 2e−4 points, 2e−5 delta, 5e−6 gamma and 0.1 INR on the whole signed scenario. [Replication](checks/Replication.java) checks zero-carry discrete hedge error on nested grids.
* [Workload](checks/Workload.java) rotates ordering with 12 warm-ups and 100 measured jobs per case. Time excludes the final serialization-size probe. Allocation uses the executing thread and CPU uses the entire JVM. JIT, Windows timing granularity and interleaved GC affect short jobs. Separate the HistoryRehearsal cold-process and DB observations from calculation latency.

## Correction focused replay

The following uses the identical packaged worker and history driver with three research cuts instead of just the last one. [threeCuts.py](checks/threeCuts.py) writes an additional test driver only in scratch and omits the redundant benchmark. All checkpoint, transactional and readback assertions are retained. Run on fresh private resources as above. [window.py](checks/window.py) checks the contemporaneous correction as well as both neighboring slices.

```powershell
python -B "$c/threeCuts.py" $scratch
javac -proc:none "@$argsFile" -d $probeDir "$scratch/ThreeCutDriver.java"
java @driver "$pkg.ThreeCutDriver" "$scratch/triple" $jar $isolatedChainJdbc research
python -B "$c/window.py" $scratch
```

## Fit stability and cost

Run [Conditioning](checks/Conditioning.java) after Workload, using the same prepared independent inputs. This small timing panel runs two warm-ups and ten measured Heston calibrations on the same 44-price grid. Only median and maximum are distinguished because nearest-rank p95 and p99 equal the maximum at n=10. Perturb one 365-day ATM price and its band by one tick, compare alternative objectives and check that a completely uninformative interval cannot identify a local fit.

```powershell
javac -proc:none "@$argsFile" -d $probeDir "$c/Conditioning.java"
java @probe "$pkg.Conditioning" $scratch
```
