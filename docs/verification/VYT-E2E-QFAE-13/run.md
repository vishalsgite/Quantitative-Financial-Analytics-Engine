# Reproduce the combined offline controls

Use the canonical sibling checkouts, Java 21, UTC test JVMs, Python 3.12 with assertions, populated offline Maven caches and clean, loopback-only infrastructure. Run from QFAE unless indicated. Start in a clean shell without broker credentials, external services, provider or production database overrides. Do not copy live .env files. All referenced data here are synthetic. Create fresh scratch directories separate from the sources. Enable sufficient disk for multiple KRaft, RocksDB and JFR recordings. Never point these tests at a shared database.

## Baseline, candidate and regression

1. Follow [QFAE-12](../VYT-E2E-QFAE-12/run.md) for clean verify, dependencies and isolated test infrastructure, including the full QFAE-10 gates with local PostgreSQL 17 at 57281 and the PostgreSQL 16 TimescaleDB test fixture at 57282. Use the gated Kafka load of 2,000 records at 1,000/s for the clean Maven regression. The full load below is separate. Retain the actual live skip. Follow the [upstream verification](https://github.com/vishalsgite/Market-Broker-Data-Cluster/tree/main/docs/verification/VYT-E2E-QFAE-12A) for MBDC and the packaged BSS test binary. Retain target/test-classes and Surefire reports from both builds.
2. Use the [QFAE-07 probe classpath procedure](../VYT-E2E-QFAE-07/run.md) for an unmodified build of fef47121219166b942b98cb9678d56df3ec060b5. The probe directory goes first, followed by test-classes, the extracted BOOT-INF/classes and the test dependencies. Compile only [Defects.java](../VYT-E2E-QFAE-12A/checks/Defects.java) against this version. Save stdout and stderr of com.qfae.ingestion.shadow.Defects to defects2.log in a separate analysis directory. The exceptions are expected. Run the fixed and advancing clocks, the explicit mixed fixture and Workload below using this version for the baseline.
3. Build the candidate separately. Run the following with an empty external scratch parent. The cross path must be absent. The script creates the candidate and publisher argument files from the packaged applications, runs the SQL witness on a dedicated fixture, tests rights and mutations, and exercises the actual packaged worker with an isolated broker. It deliberately terminates its own child during projection. Never run concurrent jobs against the same test schema. Inspect all exit codes. A missing result or a failed assertion is a failed trial.

```powershell
$dir = 'docs/verification'
$c = "$dir/VYT-E2E-QFAE-13/checks"
$a = "$dir/VYT-E2E-QFAE-12A/checks"
$r = "$dir/VYT-E2E-QFAE-01-R2/checks"
$pkg = 'com.qfae.ingestion.shadow'
python -B "$c/regression.py"
python -B "$c/rehearse.py" "$scratch/cross"
$probe = "$scratch/cross/candidate"
$cp = "$probe/args"
python -B "$c/identity.py" $probe
Copy-Item -LiteralPath "$scratch/cross/after.log" -Destination "$scratch/after.log"
python -B "$a/isolation.py" $scratch
```

4. Repeat the prior [numerical and cold replay commands](../VYT-E2E-QFAE-12/run.md) with the new package, preserving the original QFAE-11 conversion reproduction as before.log. Use the prior analytics, portfolio and research jobs for the QFAE-10, 11 and 12 worker references. For three research cuts change the synthetic request's cut count from one to three within the approved limit. Use the same correction and withdrawal sequence. Workload uses 12 warmups, 100 measurements in rotating order and nearest-rank quantiles. Use two active processors and 480 MiB heap for Workload. Also compile and run the depth control.

```powershell
javac -proc:none "@$cp" -d $probe "$c/DepthWitness.java" "$r/Profile.java"
java -Xmx480m -XX:ActiveProcessorCount=2 "@$cp" "$pkg.DepthWitness" 5000
```

## Routing and financial obligations

* Use the same R1 advancing-clock generator, R2 [driver extensions](../VYT-E2E-QFAE-01-R2/checks/extensions.py) and [QFAE-02 reference population](../VYT-E2E-QFAE-02/). The latter uses the MBDC synthetic review exports fixture.json and marketdata.ticks.normalized.json with eleven tokens, including two option expiries. Supply that external review directory as $fixture. Retain the original scope, time offsets and calendar. Use redate.py on synthetic data only if the execution day has changed. Avoid crossing the approved session or midnight. No live captures are distributed.
* Route creates a fresh KRaft harness and compiles against the supplied classpath. Set TEST_RATE and TEST_SECONDS separately for each unique output directory. For the standard case use 1000 and 60. Also use 48, 96, 240 and 480 for 60 s, 48 for 900 s, and 2000 and 5000 for 15 s. Each output parent must already exist. Keep the baseline separate. For mixed tests the wrapper creates the output and driver folders. Preserve the log in the scratch parent named after the trial. Use default proof wait unless explicitly comparing the WITNESS_FETCH_MS=5 trials. Set WITNESS_INSTANCES to 1 or 2 for automatic work.

```powershell
$url = 'jdbc:postgresql://127.0.0.1:57282/qfae_chain_test'
python -B "$r/extensions.py" "$scratch/more"
$env:TEST_SECONDS = '60'
$env:TEST_RATE = '1000'
New-Item -ItemType Directory -Path "$scratch/quiet"
python -B "$c/route.py" "$scratch/quiet" $cp fixed moving
java -Xmx300m -cp $probe Profile "$scratch/quiet/moving/profile.jfr"
python -B "$c/mixed.py" "$scratch/explicit" $fixture $cp "$scratch/more" $url overload
python -B "$r/marks.py" "$scratch/explicit" $fixture
python -B "$c/mixed.py" "$scratch/long48" $fixture $cp "$scratch/more" $url auto48
python -B "$c/auto_marks.py" "$scratch/long48" $fixture 48 20
python -B "$c/mixed.py" "$scratch/repeat" $fixture $cp "$scratch/more" $url auto1000
python -B "$c/auto_marks.py" "$scratch/repeat" $fixture 1000 2
python -B "$c/routing.py" $scratch
python -B "$c/mixed_report.py" $scratch
```

The long48 basename selects 960 s with 20 s cadence. This only extends harness observation for the longer test. Auto480 and auto1000 use 96 s at 2 s cadence. Spell modes in lowercase. Additional mixed modes are burst, overlap and restart. Collect the trial logs separately, including failures. The end-offset witness must read through the committed boundary. Individual eligible marks can still be checked on a failed trial. Financial acceptance requires all planned pairs of cutoff and exact expiry, source prefix, independent marks, linked children, SQL and the applicable deadline. The generator also flags unplanned slots separately. No missing deadline can be converted to a pass by a late drain.

## Queued controls

From the same fresh probe directory and disposable database setup, generate the additional drivers. Queued submits all seven records before launch. ThreeCutDriver uses the three observation times in PortfolioTest and retains the worker's ordinary budget. Use unique scratch paths. The supervised expiry driver records an empty takeover, if encountered, in unprojected.log and rechecks the projection after the second launch.

```powershell
python -B "$c/queued.py" $probe
javac -proc:none "@$cp" -d $probe "$probe/Queued.java" "$probe/ThreeCutDriver.java"
$jar = (Get-ChildItem target -Filter '*.jar').FullName
java -Xmx550m -XX:ActiveProcessorCount=2 "@$cp" "$pkg.Queued" "$scratch/queued" $jar $url research
java -Xmx550m -XX:ActiveProcessorCount=2 "@$cp" "$pkg.ThreeCutDriver" "$scratch/three" $jar $url research
```
