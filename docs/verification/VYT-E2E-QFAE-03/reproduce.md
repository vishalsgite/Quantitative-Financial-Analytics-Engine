# Reproduce QFAE-03 offline

Use the isolated Java 21, PostgreSQL 17, PostgreSQL 16 with TimescaleDB, Kafka, Redis, broker-free BSS/MBDC test peers and Python 3.12 numerical environment in [QFAE-02 reproduction](../VYT-E2E-QFAE-02/reproduce.md). Retain the sanitized local environment, UTC test processes, isolated role bindings and disposable-only database checks. Run from the QFAE root. Store every log, scratch directory and capture outside any repository. These steps do not contact either broker.

1. Follow the [R1 clean verify](../VYT-E2E-QFAE-01-R1/17-18-REPRODUCTION.md) command including the opt-in repository, shadow Kafka, projection, load and benchmark properties. The additional synthetic projection test uses those same opt-ins. Check both the initial and final source digest using checks/regression.py --source. Without --source it requires the original 292 outcomes, the ten QFAE-02 method identities and all new successes. Run the QFAE-02 attribution, grid, projection, CalendarProbe, matched coordinate and signed structure controls unchanged. Verify JAR class contents against target/classes and use BOOT-INF/classes from that JAR before dependencies in the argument file.
2. Use the QFAE-02 reproduction variables, with $u3 pointing at this directory's checks and $cp at the candidate packaged classpath. Keep the same read-only MBDC synthetic day, BSS test JAR and upstream revisions. The wrapper extends the existing observer. It does not manufacture analytical work, certificates, entitlement or approved mappings.

```powershell
python -B "$u3/automatic.py" $mbdc $day $bssJar "$tmp/auto" $app
$review = "$tmp/auto/review"
```

3. In psql with -X -qAt and ON_ERROR_STOP against the isolated qfae_application_test database set search_path to the exact bridge schema from auto/observer.log. Export the first and second statements separately as UTF-8 JSON Lines to sql.jsonl and refs.jsonl. Run checks/resources.sql in the same schema. Payload comparisons preserve array order, native numeric values, explicit nulls, IDs and original delivery clocks.

```sql
SELECT payload::text FROM shadow_chain_observation
UNION ALL SELECT payload::text FROM shadow_contract_observation;

SELECT json_build_object('id',event_key,'body',body,'evidence',evidence,'wire',wire)::text
FROM shadow_input_evidence WHERE kind LIKE 'DHAN/%';
```

```powershell
python -B "$u3/financial.py" $review "$tmp/sql.jsonl"
python -B "$u3/references.py" "$tmp/auto" "$tmp/refs.jsonl"
python -B "$z/cold.py" $review $cp "$tmp/cold"
```

4. Use [R2 route and worker controls](../VYT-E2E-QFAE-01-R2/22-REPRODUCTION-INSTRUCTIONS.md) with the candidate argument file. Run trials.py for fix1000fixed1 and fix1000moving1, Profile.java and reconcile.py. Use extensions.py then projected.py overload and certified.py overload with the same-day synthetic manifest and normalized quotes. Require the full broker, SQL, identity, mixed_report, marks, ColdSeries and series controls. Save the summary.py output independently. These explicit requests use their own allowance. The 25-second automatic checks remain in financial.py.
5. Keep independent extracted application and matching test classpaths for implementations 7086e3b and f0f3bc2. Compile QFAE-02 ClockCost and DatedCost against each respective application. For each run prepend its own output directory to the args classpath. Run ClockCost extra with -Xmx480m -XX:ActiveProcessorCount=2 in order before, after, after2, before2. Each JVM measures three warmed rounds. Save logs in the scratch directory with those stems. Test classes required by these two controls are unchanged between phases.
6. For the scalar-only follow-up compile checks/Warm.java against each corresponding ClockCost output and run com.qfae.ingestion.shadow.Warm with its respective classpath, preserving launch order and JVM settings. Save logs as warmbefore.log, warmafter.log, warmafter2.log and warmbefore2.log. Four initial rounds precede six measured rounds per JVM.
7. Compile checks/Matched.java into each of the two first ClockCost output directories with its corresponding classpath. Launch com.qfae.ingestion.shadow.Matched with -Xbatch -Xmx560m -XX:ActiveProcessorCount=2 on the before classpath and pass the two argument file paths (one quoted -cp value in each). This uses independent class loaders, eight warmup pairs and 16 measured pairs with alternating order. Save pair.log.
8. Compile checks/ProviderProbe.java with javac -proc:none -encoding UTF-8 against the candidate argument file including test classes. Prepend the output directory to the classpath as above. Run com.qfae.ingestion.shadow.ProviderProbe with the two paths "$tmp/auto" and a separate scratch output directory. Use -Xmx370m -XX:ActiveProcessorCount=2 -XX:NativeMemoryTracking=summary -XX:+UnlockDiagnosticVMOptions -XX:+PrintNMTStatistics -Duser.timezone=UTC. Save as provider.log. Run checks/tables.py with the scratch directory and a fresh output directory. Use one JVM at a time for performance controls.

The probe uses explicit synthetic token pairs belonging only to this upstream peer. A separate mapper reads committed data, verifies the four example configurations, independent Dhan and hybrid identity, clock and permission restrictions, then measures isolated operations. Its short mode accepts a third argument to skip timings. Never point these scripts at an operational archive or account.
