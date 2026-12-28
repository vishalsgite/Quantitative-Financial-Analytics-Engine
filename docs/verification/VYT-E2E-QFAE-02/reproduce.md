# Reproduce the offline controls

Use Java 21, the offline Maven cache, Python 3.12 with mpmath, SciPy and NumPy, UTF-8 logging and a separate new scratch path for every attempt. Keep secrets, captures, logs and test infrastructure outside the checkout. Do not use operator configurations or existing market services. All fixture paths and JDBC endpoints below are local.

1. Follow the [R1 clean verification command](../VYT-E2E-QFAE-01-R1/17-18-REPRODUCTION.md) with the same UTC, memory, CPU, Maven profiles and opt-in test properties. Use a disposable TimescaleDB PostgreSQL 16 instance for qfae_chain_test and qfae_application_test and a separate loopback PostgreSQL 17 instance for analytics_trigger_test. Start with `python -B docs/verification/VYT-E2E-QFAE-02/checks/regression.py --source` and repeat without the last flag after clean verify. The fingerprint covers the Git index paths for src, .mvn and pom.xml with normalized LF. Check no unstaged build inputs remain.
2. Set `$z` to this directory's checks, `$x` to R2 checks, `$d` to R1 checks, `$v` to QFAE-01 checks, `$tmp` to an empty absolute external path and `$jar` to the absolute target JAR. Use the [R2 setup](../VYT-E2E-QFAE-01-R2/22-REPRODUCTION-INSTRUCTIONS.md) for the broker-free upstream day package, BSS JAR, sanitized environment, JDBC URLs and Python dependencies. The automatic harness uses the original read-only synthetic MBDC and BSS fixtures and disposable test containers. It opens no real provider session.
3. Run the original numerical driver. For packaged probes, extract BOOT-INF/classes from the JAR, compare every entry to target/classes and replace target/classes in the resulting args file with that absolute extracted directory. Keep target/test-classes and the Maven test dependencies. This matches the classpath preparation in the five-argument variant of verify.py. Use an absolute path for `$cp`.

```powershell
python -B "$v/verify.py" "$tmp/controls"
$cp = "$tmp/controls/args"
# Apply the BOOT-INF/classes substitution above before continuing.
python -B "$z/attribution.py" $cp "$tmp/attr"
python -B "$d/projection.py" "$tmp/irregular" $cp
javac -proc:none -encoding UTF-8 "@$cp" -d "$tmp/controls" "$d/RequestFixture.java" "$z/CalendarProbe.java"
java "@$cp" com.qfae.ingestion.shadow.CalendarProbe
java "@$cp" com.qfae.ingestion.shadow.RequestFixture "$tmp/term.json" 6
python -B "$d/coordinates.py" "$tmp/term.json" $jar "$tmp/coordinates"
python -B "$d/structures.py" "$tmp/term.json" $jar "$tmp/structures"
python -B "$z/automatic.py" $mbdc $day $bssJar "$tmp/auto" $app
```

Take the unique schema printed in auto/observer.log and set search_path to that schema in a fresh psql session against qfae_application_test. Save the first query as UTF-8 JSON lines using -X -qAt and ON_ERROR_STOP.

```sql
SELECT payload::text FROM shadow_chain_observation
UNION ALL SELECT payload::text FROM shadow_contract_observation;

SELECT max(materialized_at - (payload->>'calculatedAt')::timestamptz)
FROM shadow_chain_observation;
```

```powershell
$records = "$tmp/auto/review"
python -B "$z/financial.py" $records "$tmp/sql.jsonl"
python -B "$z/cold.py" $records $cp "$tmp/cold"
```

The automatic watcher is passive on the admission and work topics. The cold checker extends the R2 reader to reconstruct withheld payloads and missing legs and repeats the captured input in reverse order. Only execution time may differ. The oracle keys every contract by chain and canonical ID. Scaled error is absolute error divided by max(1, absolute reference).

## Capacity controls

Follow the [R2 route and worker commands](../VYT-E2E-QFAE-01-R2/22-REPRODUCTION-INSTRUCTIONS.md). Run trials.py with fresh directories for fix1000fixed1 and fix1000moving1, then Profile.java and reconcile.py. Generate the extension directory with extensions.py. Run projected.py overload and certified.py overload with separate empty work directories and the same-day synthetic normalized input and effective reference manifest. Those workers submit explicit fixture commands independently of automatic schedules. Check mixed_report.py certified, marks.py, process.py ColdSeries and series.py contracts. Retain logs outside the work directories. The 58-second explicit allowance is separate from the automatic 25-second deadline.

For matched economic measurements compile ClockCost.java alone against the retained R2 classpath and compile it with DatedCost.java against the candidate. Prepend each output directory to its own args classpath. Run from QFAE root with `java -Xmx480m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.ClockCost`. The first order runs R2 followed by the candidate with `extra` for the candidate only. Repeat in reverse launch order with no argument for either JVM. Use independent JVMs, report medians of three measured rounds after warmup and preserve per-round values. IV uses a market tick and both coordinates have identical strike, tenor and solver policy. Time includes the probe clock and boxed return where applicable. Allocations are calling-thread bytes, CPU is process CPU seconds per elapsed second, and heap usage is sampled at process end. A microbenchmark is not a sustained Kafka completion rate.
