# Testing and operational acceptance

## VYT-E2E-QFAE-01-R2

See the [R2 reproduction instructions](../verification/VYT-E2E-QFAE-01-R2/22-REPRODUCTION-INSTRUCTIONS.md). Keep the full integration gates and independent packaged exercises separate from the two-partition routing benchmark. Use qfae.shadow.moving=true on the new ShadowLoadTest for advancing time. Check each validated route against the planned end plus 90 s. The older R1 moving-clock source overlay belongs to the R1 checkout only. In the separate mixed workload require the full instrument-dependent mask, positive prefix proof, one result per due identity and timely calculation. Preserve partial traces of failed financial runs as failed even if every route arrived.


## VYT-E2E-QFAE-01-R1

Use [the isolated verification driver](../verification/VYT-E2E-QFAE-01-R1/17-18-REPRODUCTION.md). RevisionQueueTest exercises child exits on either side of SQL commit and after Kafka acknowledgement. ProjectionProofTest uses its own disposable topic for retention tests. Preserve the separate 60000-input deadline result alongside the short opt-in smoke run. Never exercise prefix deletion on shared infrastructure.

## 10.2B.2B.3 NIFTY-first verification

For F.3, run Java 21 UTC `mvn verify` with the isolated Kafka fixtures, `qfae.chain.projection-test=true` and the loopback `qfae_chain_test` database. The Kafka volatility fixture exercises V20 checkpoint restoration and verifies retained-start continuation. The checkpoint PostgreSQL fixture tests authentication and competing writers. In the diagnostic launcher, use two expiries, seven strikes, one underlying, `--exact-domains` and `--vix-every 32` for the 32-instrument synthetic scope. Use `--volatility-certification` with the disposable SQL projector to exercise the actual certifier beside quote calculations. `--projector-restart-after` interrupts only the launcher-owned projector. Keep before and after parameters identical, and compare during-offer eligibility and final event-ID reconciliation separately.

Run `ScopedLiveUniverseTest`, `ExactDomainRoutingTest`, `ShadowFoundationTest`, `BrokerCutAttestorTest`, `CandleEvidenceTopologyTest`, `LiveIvHistoryTest` and `ShadowReferenceRefreshTest` with `-Duser.timezone=UTC`. The profile test exercises Spring's actual profile group expansion. The manifest test checks the smaller and default cohort, rejects a disabled underlying and requires India VIX. The Kafka fixtures exercise original retained source and scoped shard fences.

Use the standard Java test classpath and a disposable PostgreSQL `qfae_chain_test` database. Run each case in a new directory. One worker with two partitions, two exact option expiries and eleven strikes yields 44 options, two futures, one NIFTY spot and one VIX. The W03 mix sets the total offered rate from the instrument-count target. Its individual arrivals are weighted by option, spot, futures and candle mix.

```text
python verification/performance/run_pipeline.py --classpath-file <test-classpath> --output <fresh-directory> --jdbc <loopback-jdbc-url> --exact-domains --underlyings 1 --workers 1 --threads 1 --partitions 2 --expiries 2 --strikes 11 --bucket-width 400 --workload W03 --rate 240 --warm 5 --steady 60 --drain 35 --skew 50 --vix-every 48
```

Use `--steady 24` for the 48, 96 and 480/s diagnostics. The bounded restart uses the same cohort at 48/s with `--prepare-replicas --workload W04 --steady 80 --drain 40 --restart-after 7 --runtime-recovery --correction-every 211`. Validate committed Kafka coverage and SQL heads separately and report the uncovered share. These tests do not connect to brokers or certify live-market capacity.

## 10.2B.2B.2C equivalent-work diagnostics

Run the focused codec and fixed-cut checks with the optional test-only profile. Use a fresh output directory and the same classpath for both codec runs. The observer reads existing JSON progress and analytical results throughout.

```text
mvn -o -Pequivalent-work-codecs -Dbench.smile-test=true -Dtest=ExactDomainRoutingTest,PerformanceAccountingTest -Dmdep.includeScope=test -Dmdep.outputFile=<codec-classpath> dependency:build-classpath verify
python verification/performance/run_pipeline.py --classpath-file <codec-classpath> --output <new-run-directory> --workload W03 --exact-domains --workers 1 --threads 1 --partitions 4 --expiries 3 --strikes 12 --bucket-width 400 --skew 50 --vix-every 97 --duplicate-every 53 --rate 150 --warm 4 --steady 20 --drain 38 --audit-state --observation-codec json
python verification/performance/summarize_data_plane.py <json-run-directory> <smile-run-directory>
```

Repeat the launch with `--observation-codec smile` and then at 1,000/s for both codecs. The Smile recovery diagnostic used the same layout at 55/s with `--prepare-replicas --workload W04 --warm 5 --steady 90 --drain 40 --restart-after 7 --runtime-recovery --correction-every 211`. The launcher creates distinct loopback Kafka topics, groups and state directories. It never applies the codec to a serving profile.

The practical 31-instrument pair used `--workload W01 --partitions 2 --expiries 2 --strikes 3 --rate 55 --warm 4 --steady 26 --drain 30`, retaining one worker and thread and exact domains. It ran without the optional state audit. Keep generator misses, eligible offer coverage, drain coverage and projection eligibility separate.

For the 31-instrument hard-restart check, keep that layout and enable `--prepare-replicas --workload W04 --warm 5 --steady 90 --drain 40 --restart-after 7 --runtime-recovery --correction-every 211 --observation-codec smile --jdbc <disposable-loopback-qfae_chain_test-url>`. Record eligible coverage during offer and after restored readiness separately. Compare each settled SQL prefix head to market and knowledge cut order within its committed Kafka prefix, including a child that arrives late and closes an otherwise newer prefix.

For the timeline probes, use the same QFAE test classpath and a Flink test classpath built offline from the pinned MBDC `flink-datalake/pom.xml` via Maven `dependency:build-classpath` with `-Dmdep.includeScope=test`. The runner exports canonical input objects and Java reference query results, then executes the Rust and Flink probes.

```text
python verification/performance/run_timeline_probes.py --qfae-classpath <codec-classpath> --flink-classpath <flink-test-classpath> --output <new-probe-directory>
```

Keep the generated canonical corpus and process logs local. Publish aggregate results, provenance and tested assertions. Flink operator state restoration and Rust file replay are component checks with a different durability boundary from the Kafka pipeline.

## 10.2B.2B.2B distributed verification

Use `verification/performance/run_pipeline.py` with the isolated classpath and `--prepare-replicas`. Add `--exact-domains` to select the new private route shape. Keep the same source partitions, threads, cohort, rate, skew, seed and drain when changing worker count. The prepared profile checks disjoint real Kafka task assignments and commits zero positions only for stopped empty inputs. Both setup and worker processes use the production topology and runtime. Keep benchmark ports, scratch files and process logs local.

For a cohort of about 150 instruments use `--partitions 4 --threads 1 --expiries 3 --strikes 12`. It has 144 options, six futures, two spots and one VIX. Increase W03 `--skew` for a hot domain. Use W04 and a bounded `--restart-after` interval for hard-worker replacement and authoritative candle correction. Explicitly enable a disposable PostgreSQL projector when measuring SQL eligibility and persist its separate coverage. Use the offer window counters when making a sustained throughput claim.

The matched W03 profile used these arguments. The legacy comparison uses one worker and omits `--exact-domains`. For each exact trial add that switch and set `--workers` to one, two or four. Use a fresh output directory for each run.

```text
python verification/performance/run_pipeline.py --classpath-file <maven-test-classpath> --output <new-directory> --prepare-replicas --workers 1 --threads 1 --partitions 4 --expiries 3 --strikes 12 --bucket-width 400 --workload W03 --rate 1000 --warm 4 --steady 20 --drain 38 --skew 50 --vix-every 97 --duplicate-every 53
```

Run `ExactDomainRoutingTest`, the opt-in `BrokerCutAttestorTest` and `ShadowKafkaRuntimeTest`, and the real PostgreSQL projection and reference tests with the disposable fixture. The exact tests cover same-date expiries, placement-independent identities, missing shard proofs, deterministic legacy/exact financial equivalence and predecessor-anchored withdrawal. The broker test also verifies that an unapplied source partition still blocks a scoped proof.

The admission ownership fixture explicitly verifies that the old consumer has left its Kafka group before opening the replacement consumer. It still requires rejection of the stale transactional generation, replay from the original uncommitted offset, and exactly one read-committed result from the replacement.

## 10.2B.2B.2A MBDC ingress capacity

Run from the QFAE checkout with Python 3, JDK 21, Maven and the pinned MBDC repository available. Maven runs offline, so populate its local dependency cache through the normal build first if needed. The script builds an archive of the pinned MBDC revision in a fresh temporary directory. It compiles the diagnostic, creates a disposable local KRaft broker and prints per-phase accounting. No market endpoint or shared Kafka cluster is used.

```text
python verification/performance/run_mbdc_capacity.py --mbdc-repository <path-to-mbdc-checkout>
python verification/performance/run_mbdc_capacity.py --mbdc-repository <path-to-mbdc-checkout> --record-jfr
```

The [capacity boundaries and distributed acceptance plan](LIVE_DOMAIN_SCALING.md#synthetic-capacity-diagnostic) identify which results require full application, separate processes, owner-authenticated live sampling and multi-worker recovery. Local profiling and logs may contain machine details. Publish aggregate rows and scrubbed summaries only.

## 10.2B.2B.1 diagnostic reproduction

Reuse the [matched control-plane workloads](#102b2a-matched-control-plane-tests) on the published starting and remediated revisions. Match offer and drain boundaries on the unprofiled pair. For separate W03 data-plane attribution, add `--audit-state --jfr` to the launcher. Audit reads changelogs only after the observer reports timed results. Run the W04 continuing control with the same restart time, a 100-second offer and a 45-second drain to exercise quotes after readiness. It remains a bounded diagnostic.

For the identical-reporter cross-check, extract `581e2ae0d6784f9263b603d185716bf67a6268e4` with `git archive` into a disposable directory. Copy only the current `PerformanceDriver.java` and `run_pipeline.py` into the corresponding test paths. Test-compile there, using the same scoped dependency classpath and disposable SQL endpoint. Leave all serving classes at the starting revision. Run the normal unprofiled case from each source tree.

```powershell
python -B verification/performance/summarize_data_plane.py "$bench/opt-w03" "$bench/w03-audit"
mvn -o '-Duser.timezone=UTC' '-Dtest=BrokerCutAttestorTest,ShadowFoundationTest,PerformanceAccountingTest' test
foreach ($batch in 2..4) { python -B "verification/batch${batch}_oracle.py" }
```

Enable the existing isolated Kafka and PostgreSQL opt-ins for full regression. Check that a lagging or timed-out operation cannot certify without fresh metadata. A JFR recording is an aggregate sample over the profiled JVM lifetime. Use the existing summary tools and avoid comparing a profiled run as though it were the unprofiled control.

## 10.2B.2A matched control-plane tests

Use the [isolated benchmark launcher](#102b1-end-to-end-benchmark) with the same seed, cohort, worker/thread count, logging and heap profile in both builds. For W01 at 55/s use `--warm 22 --steady 20 --drain 30` with the disposable SQL projector. W01 at 150/s uses 5/10/25 seconds. W03 at L1 uses 5/10/35 seconds with SQL off for the matched ingress comparison. The two-second cadence control changes only `--cadence 2`. Report eligible quotes in the offer and after drain separately from route dispositions.

For W04 use `--workload W04 --rate 80 --warm 18 --steady 16 --drain 110 --restart-after 24 --restore-timeout 85 --duplicate-every 31 --correction-every 70` with SQL. Add `--runtime-recovery` on the optimized build to call the production startup path directly. The baseline uses the previous harness owner wait. Match corrected successor timing by the exact input source coordinate. Record the remaining quote obligations even when the fixture emits no eligible results after an interruption.

Run `ShadowFoundationTest` for restored slot state and deduplication, `BrokerCutAttestorTest` for missing metadata, expired proofs and recreated topic pins, and the isolated Kafka test `admissionPollCommitsOutputsWithItsOffsetAndRejectsStaleOwnership` for transaction abort visibility and offset safety. Retain the existing isolated Kafka, SQL, reference/calendar, authorization and numerical regressions.

## 10.2B.1 end-to-end benchmark

Use JDK 21, Maven and Python 3. The runner starts a fresh single-node loopback KRaft broker, provisions an isolated topic namespace, starts an independent QFAE Streams worker and optionally starts a PostgreSQL projector. The driver uses separate sender and read-committed observer threads. Use a disposable PostgreSQL database named `qfae_chain_test` at a loopback address. The projector creates a fresh schema for every run and retains it for inspection. Never point the harness at a shared database or broker.

```powershell
$bench = Join-Path $env:TEMP 'qfae-102b1-local'
New-Item -ItemType Directory -Force -Path $bench | Out-Null
mvn -o test-compile dependency:build-classpath "-Dmdep.outputFile=$bench/classpath.txt"
$cp = "$bench/classpath.txt"
$db = 'jdbc:postgresql://127.0.0.1:64651/qfae_chain_test'
python -B verification/performance/run_pipeline.py --classpath-file $cp --output "$bench/w01" --workload W01 --rate 150 --warm 5 --steady 10 --drain 25 --jdbc $db
python -B verification/performance/run_pipeline.py --classpath-file $cp --output "$bench/w03" --workload W03 --rate 1000 --warm 5 --steady 10 --drain 35
python -B verification/performance/run_pipeline.py --classpath-file $cp --output "$bench/w04" --workload W04 --rate 80 --warm 18 --steady 16 --drain 110 --jdbc $db --restart-after 24 --restore-timeout 85 --duplicate-every 31 --correction-every 70
```

The output directory must be new. Save the `B1_` summaries and resource CSV, with private filesystem paths omitted. Repeat W03 with `--logging default` and with the original WARN settings. Keep partition count, threads, workload, seed and time windows fixed when changing logging. Use `--partitions`, `--threads` and `--hot-shard` for separately labelled resource and skew experiments. Use `--expiries` and `--strikes` to change cohort size. The launcher caps its JVMs, expires an abandoned child after 45 minutes and bounds the in-memory accounting ledger to 50,000 planned records. A long qualification run needs bounded or disk-backed reconciliation. `--sample-interval 0` disables resource polling and `--jfr` records broker and worker profiles. Keep binary JFR artifacts local and summarize them with the existing [JFR procedure](#102a-benchmark-reproduction).

Read the [benchmark metric definitions](PERFORMANCE_ARCHITECTURE.md#102b1-isolated-baseline) before interpreting the output. W04 interrupts only the worker started by this run. The replacement waits for Kafka to report that the prior application-group members have left, then invokes the existing startup checks with an empty local state directory. The wait itself only reads group membership. Use the existing Kafka and SQL regression tests for certified reference withdrawals, historical reads and competing live owners. A diagnostic run with backlog can succeed as an experiment and still fail the throughput qualification.

For a bounded W05 contention control, prepopulate a second isolated benchmark schema with W01 output. Run a single loopback PostgreSQL client for at most the steady window, at 10 read-only transactions per second. In each transaction, page 1,000 immutable child event IDs in key order from the fixed schema and fixed dataset using the previous event ID as the lower bound. Restart at the beginning after the last page. Capture rows, statement time and any lag in the concurrent W01 fixture. Keep this an explicitly labelled SQL contention proxy until a pinned historical replay exists.

## 10.2A benchmark reproduction

Use JDK 21, JFR, Maven, Python 3, a C++20 compiler and Rust 2024 for the probes. All payloads are synthetic. Run mixed workloads separately from the diagnostic profiling run. Capture offered rate, phase, queue backlog, processor clocks and exact committed output identities. Report cache, recorder and logging modes. The current load driver prepares observations before timing and uses a fixed wall-clock offer schedule. Read-committed fixture completion counts each source offset after both distinct routes. Production completion also requires mandated analytical dispositions and any required projected prefix.

```powershell
$bench = Join-Path $env:TEMP 'qfae-102a'
New-Item -ItemType Directory -Force -Path $bench | Out-Null
mvn -o '-Duser.timezone=UTC' '-Dtest=ShadowLoadTest' '-Dqfae.shadow.load-test=true' '-Dqfae.shadow.load-count=2000' '-Dqfae.shadow.load-rate=1000' test
mvn -o '-Duser.timezone=UTC' '-Dtest=EuropeanKernelLoadTest,PointInTimeVolatilityTest,PointInTimeSurfaceTest' '-Dqfae.batch2.benchmark=true' '-Dqfae.batch3.benchmark=true' test
python -B verification/performance/compare_kernels.py
foreach ($batch in 2..4) { python "verification/batch${batch}_oracle.py" }
```

For JFR use the same ingress command with `"-DargLine=-Duser.timezone=UTC -XX:StartFlightRecording=filename=$bench/ingress.jfr,settings=profile,dumponexit=true"`. Run `jfr summary` and then `jfr print --json --events jdk.ExecutionSample,jdk.ObjectAllocationSample,jdk.GarbageCollection,jdk.FileWrite,jdk.SocketWrite,jdk.JavaMonitorEnter "$bench/ingress.jfr"`. Feed the redirected JSON to `python -B verification/performance/summarize_jfr.py` with the optional UTC sample window. Keep raw profiles and logs local. Compare the planned 250/1,000/5,000 source/s short runs and use a separate WARN-only Logback override as a logging control. These are diagnostic experiments, with a shared process for the driver, embedded KRaft and Streams.

Use a dedicated PostgreSQL test database that permits Flyway setup and cleanup. For example, run `mvn -o '-Duser.timezone=UTC' '-Dtest=ShadowChainProjectionPostgresTest' '-Dqfae.chain.projection-test=true' "-Dqfae.chain.jdbc-url=$env:QFAE_TEST_JDBC_URL" '-Dqfae.chain.projection-benchmark-count=1200' '-Dqfae.chain.projection-benchmark-group=8' test`. Repeat with group 1. The fixture excludes the Kafka listener's transport/lag and measures grouped calls to the same materializer, including the transaction, latest writes and WAL advance. Group wall time is the latency of the whole committed group.

For the wire experiment use `mvn -o dependency:build-classpath "-Dmdep.outputFile=$bench/classpath.txt"`, then `$cp=(Get-Content "$bench/classpath.txt" -Raw).Trim()`. Compile `javac -cp $cp -d $bench verification/performance/WireProbe.java` and run `java -cp "$bench;$cp" WireProbe`. These experiments have no production dependencies beyond the project's existing libraries. Keep the dependency classpath out of shared evidence.

For an isolated Windows FFM experiment compile the same C++ and Rust sources as libraries. Java 21 preview support applies to this probe only.

```powershell
g++ -std=c++20 -O3 -fno-fast-math -ffp-contract=off -shared verification/performance/kernel_probe.cpp -o "$bench/qfae_cpp_probe.dll"
rustc --crate-type cdylib --edition 2024 -C opt-level=3 verification/performance/kernel_probe.rs -o "$bench/qfae_rust_probe.dll"
javac --release 21 --enable-preview -d $bench verification/performance/ForeignCallProbe.java
java --enable-preview --enable-native-access=ALL-UNNAMED -cp $bench ForeignCallProbe "$bench/qfae_rust_probe.dll" Rust
java --enable-preview --enable-native-access=ALL-UNNAMED -cp $bench ForeignCallProbe "$bench/qfae_cpp_probe.dll" C++
```

Run the full applicable `mvn verify` with isolated Kafka/projection flags. Use the [invariant catalogue](PERFORMANCE_ARCHITECTURE.md#current-data-path-and-invariant-catalogue) for comparisons and the [workload ladder](PERFORMANCE_ARCHITECTURE.md#workloads-and-qualification) for throughput qualification. Preserve G3 calendar and restored-IV regressions and the real Kafka ownership-transfer and failed-send tests.

For G3, exercise managed bootstrap and exact-date revision on the authenticated reference fixture with Kafka and PostgreSQL. The daily topology fixture checks non-anchor closure, transport failure, replacement coverage and numerical recovery. The IV history fixture serializes the e58d06b record shape and verifies the rank and percentile using independently chosen inputs. Run Kafka/SQL opt-ins on isolated resources. The Linux database fixture uses UTC in the test JVM to avoid Windows-only time zone aliases.

## Managed replay and correction fences

Enable `qfae.shadow.kafka-test` and `qfae.chain.projection-test` against a disposable PostgreSQL `qfae_chain_test` database. Run `ShadowReferenceRefreshTest`, `ShadowKafkaRuntimeTest`, `ShadowChainProjectionPostgresTest` and `LiveIvHistoryTest`. Verify durable work retry, committed same-market replacements, exact source inputs, revised attribution lineage, compact withdrawal and the nanosecond analytical as-of fence. `LiveIvHistoryTest` checks prior-only rank and percentile before and after sample supersession. Use the Batch 2 through 4 oracles for numerical parity.

## F1 evidence fixtures

`CandleEvidenceTopologyTest` drives actual topology sources, private control replies and immutable output for a missing base, a missing intermediate prefix, provider mismatch, idempotent delivery, verified weekend adjacency and corrected previous close. MBDC's PostgreSQL fixture exercises V25 evidence and V44 session knowledge cuts. Review runtime evidence separately from TopologyTestDriver coverage.

## R2C transactional correction checks

The isolated Kafka chain test exercises certified equal-coverage replacement, an oversized authorized replacement that commits a compact withdrawal, and redelivery of the old authority. The PostgreSQL test verifies a later-knowledge withdrawal of the same market cut while preserving the prior as-of selection. The managed query test verifies missing registrations, missing reference heads and an epoch transition with stale previous state.

The running-app fixture exercises the actual MBDC rate, calendar and bounded specification endpoints and uses the production MBDC tick DTO and serializer with synthetic prices. QFAE independently attests the Kafka prefix, schedules both configured expiries and projects immutable chain and contract output in TimescaleDB. A real MBDC rate import makes the old managed evidence ineligible, publishes withdrawals and causes successor valuations. This fixture uses isolated infrastructure and no broker session.

## Managed reference regression

`ShadowReferenceRefreshTest` covers units, source revision ordering and same-authority conflict. The isolated test exercises authenticated REST-shaped input, persisted reference authority, an actual Kafka admission request, controlled rate revision, withdrawal, and reference outage. Separate Kafka/SQL coverage verifies that withdrawing the reference withholds current eligibility while immutable records remain. `ShadowChainProjectionPostgresTest` verifies same-cut cross-expiry assembly with maturity-specific rate references and withholds an invalidated slice. The legacy PostgreSQL opt-ins run the trigger fixture in isolated schemas and exercise real outbox failure/retry and acknowledgement fencing.

## Authoritative candle regression

`ShadowFoundationTest` exercises source-shaped late-candle events, a missing or inconsistent predecessor, equal-coverage replacement, duplicate and stale dispositions, and a conflicting result that omits variance. `LiveIvHistoryTest` covers policy isolation and rejection of different contents under the same valuation identity. The opt-in `ShadowKafkaRuntimeTest` exercises committed correction sequence restoration and chain/contract transaction abort. Its isolated PostgreSQL run checks immutable revisions and expiry eligibility immediately before and at the exact boundary. Enable them with the existing Kafka and projection opt-ins. These cases do not establish broker quote retraction or production performance.

Prompt 10.1 adds atomic publication preparation checks in `ShadowFoundationTest`, midpoint history admission and restoration checks in `LiveIvHistoryTest`, and real Kafka coverage in `ShadowKafkaRuntimeTest`. The Kafka test commits a partial cut, aborts its eligible replacement after forwarding, proves the replacement invisible to a read-committed consumer, restarts the task, and checks both parent and contract predecessor identities. `ShadowChainProjectionPostgresTest` applies V7–V11 in a disposable schema and checks immutable replay, missing parents, explicit policy/as-of bounds and the exact-cut term-structure read model. Its term-structure cases use seeded SQL evidence. They do not exercise a multi-expiry Kafka scheduler.

## Batch 4 shadow verification

`ShadowFoundationTest` drives frozen-source-shaped records through journal, routing, shard capture and private v2 work. It covers the unfenced partial path, the automatic quote trigger and overlapping intraday candle correction windows. The isolated `ShadowKafkaRuntimeTest` exercises read-committed delivery and verifies a broker-attested chain through actual topics. `ShadowChainProjectionPostgresTest` applies V7 and V8 in an isolated schema on a disposable loopback `qfae_chain_test` database and verifies duplicate, conflict, delayed and equal-cut superseding writes. Run it with `-Dqfae.chain.projection-test=true -Dqfae.chain.jdbc-url=jdbc:postgresql://127.0.0.1:<port>/qfae_chain_test`. Never target an existing database with that test.

`PremiumAttributionTest` checks independent Decimal results in both pricing coordinates. `SettlementPayoffSweepTest` compares the linear sweep with explicit per-strike payoffs and checks the low-strike tie rule. The IV, realized-return and surface tests cover sample identity, strict tick policy and session predecessors. Run the Python oracles in `verification/` to reproduce the established baseline. Causal attestation during transaction abort and group reassignment, correction invalidation beyond retained intraday windows, projection consumer recovery across process kills and Service 3 deployment verification remain separate gates.

The adversarial review checks the shared numerical contract with `EuropeanKernelTest`, the two existing Decimal oracles and the aligned-quote integration test. The latter drives a synthetic canonical quote through actual midpoint inversion, surface admission and IV history. The surface fixture also verifies observed versus interpolated origin at exact coordinates. The flow begins at a caller-owned resolved history. The independent Kafka tests cover the upstream durability, rebalance and restoration boundary.

The review's final combined verification discovered 165 tests, passed all 157 executed tests, and skipped the eight existing isolated PostgreSQL and live MBDC tests. The three isolated Kafka tests ran. The load fixture verified `RETAINED_INPUT_GAP` for both a retained-start gap and lost group positions with prior epoch output. The two-instance fixture verified committed visibility and reassignment restoration. Hard process kill, direct fencing injection and interruption of the shared broker remain unverified.

Prompt 7 release verification uses `mvn -o -Dqfae.shadow.kafka-test=true -Dqfae.shadow.load-test=true -Dqfae.batch2.benchmark=true -Dqfae.batch3.benchmark=true verify`. The isolated Kafka cases use synthetic fixtures and a private test broker. The [validation standard](../quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md) includes the estimator oracle and edge checks.

Final result was 156 discovered, 148 executed and passed, zero failures or errors, and eight existing database/live-source opt-in skips. Synthetic fixtures verified cross-partition source UUID conflicts, current state restoration, committed visibility and the retained-input gap. Broker interruption, hard process kill and shared-broker fencing remain unverified.

Batch 2 reproducible numerical checks are in the [validation standard](../quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md#batch-2-reproduction). The aligned adapter tests operate on caller-owned synthetic canonical histories. Runtime Batch 1 tests run only with the established isolated broker opt-in.

The release command `mvn -o -Dqfae.batch2.benchmark=true -Dqfae.shadow.kafka-test=true -Dqfae.shadow.load-test=true verify` discovered 145 tests, passed 137, skipped the eight existing database/live-source opt-ins, and recorded zero failures or errors. The offline starting baseline discovered 137, passed 126 and skipped 11 with the three isolated shadow cases disabled. [Numerical benchmark](PERFORMANCE_ARCHITECTURE.md#batch-2-local-numerical-benchmark)

Prompt 5.1 adds continuous candle eligibility, unresolved-then-repaired replay, same-partition misrouting and option/spot alignment regressions. The load fixture deletes records only in its private Kafka cluster after stopping the shadow runtime and verifies that restart goes DOWN with `RETAINED_INPUT_GAP` and the committed position unchanged. The final combined Maven verification discovered 137 tests, passed 129, skipped the eight existing opt-in cases, and reported zero failures and zero errors. [Review dispositions](../11-roadmap/EXECUTION_TRACKER.md#prompt-51-independent-review)

## Batch 1 verification

Run `mvn -o -Dtest=ShadowFoundationTest test` for frozen-record fixtures, canonical identity, clock separation, temporal selection, paired option placement, bounded timelines, durable dispositions and logical correction ordering. The fixtures use synthetic prices and identities and are based on pinned `EventMetadata`, `NormalizedTick`, `OrderBookDepth`, `CandleBar` and `CandleCorrectionRecord` shapes.

Run `mvn -o -Dtest=ShadowKafkaRuntimeTest -Dqfae.shadow.kafka-test=true test` for an isolated actual KRaft broker. It exercises read-committed processing across aborted source transaction gaps, source group offsets and journal/quarantine commitments, two members, partition reassignment and restoration of quote and correction state into a fresh local directory. A second test injects a processing error after Kafka output forwarding and checks invisibility, offset preservation and a single journal record after retry. The test uses one broker with transaction and offsets replication factor 1. Windows temp-directory permission warnings did not prevent restoration. The reassignment test uses an 8-second session timeout. Hard process-kill, broker interruption, direct fencing injection and production recovery remain open.

Run `mvn -o -Dtest=ShadowLoadTest -Dqfae.shadow.load-test=true test` for a paced synthetic fan-out run. The optional `qfae.shadow.load-count` and `qfae.shadow.load-rate` properties control the count and submission rate. The benchmark counts read-committed journal and shard progress and records end-to-end visibility. It uses one hot input partition deliberately. Treat rates as measurements of the stated fixture only. [Results](PERFORMANCE_ARCHITECTURE.md#batch-1-resource-envelope-and-evidence)

The baseline regression reported 127 discovered, 119 passed and 8 skipped. The eight legacy skips are two opt-in trigger-repository PostgreSQL tests, five opt-in outbox PostgreSQL tests and one live S1 candle test. [Runbook](../09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations)

The combined Batch 1 release check passed with `mvn -o -Dqfae.shadow.kafka-test=true -Dqfae.shadow.load-test=true verify`. It discovered 135 tests, executed and passed 127, and skipped the eight pre-existing opt-ins. There were zero failures or test errors. Isolated broker fixtures keep their addresses out of the legacy Spring bootstrap property and restore the embedded-broker fixture property after startup.


No new production or infrastructure tests were run in the architecture prompt. Existing tests were inspected as source evidence and earlier [reports](../archive/SERVICE-2-IMPLEMENTATION-STATUS.md) are reported, revision-limited evidence. Prompt 3 independent Python reference verification is reproducible and may seed fixtures. Test statuses are UNIT VERIFIED, INTEGRATION VERIFIED, RUNTIME VERIFIED, PERFORMANCE VERIFIED and NOT VERIFIED, recorded separately per build, environment and workload. Areal live claims require broker/deployment evidence.

## Release test catalogue

| ID / tier | Representative acceptance |
| --- | --- |
| T01 Mathematics | Reproduce Decimal and erfc fixtures, all 16 scenarios, both models and sides, eight Greek units/signs, fixed-F vs spot Rho/Theta, IV price/bracket/failure states and correct zero/expiry bounds. Property tests monotonicity, convexity, carry equivalence, near expiry, deep ITM/OTM, stress finite checks and stable cancellation. Applicable tolerances and sample-domain limits in [Prompt 3](../quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md). |
| T02 Contracts and time | Golden frozen S1 JSON topic fixtures, nullable and fallback key families, no provider invention, last-trade and exchange clocks, remap/expiry specs, session exceptions and Dec 7 CAS boundary, historical publication/known-time vs corrected input. Replay same provider event and logical correction with regenerated nonce; sequence wins. Confirm populated signed scope before runtime acceptance. |
| T03 Kafka state | Real isolated Kafka (same versions as candidate), multiple partitions, processors and rebalances. Force producer fencing, abort after send before offset, crash during log restore, route epoch migration, stale owner and missing log. Verify no consumed-offset/output split within a committed stage. Output cardinality keyed by event IDs and correct progress across aborted offsets. Assert no silent source loss. |
| T04 External consistency | Real PostgreSQL/TimescaleDB and Redis where enabled. DB commit before offset retry, uncertain commit lookup, projection idempotent rows, recent-result ordering and cache fail-open, outbox ack-before-mark and retries. Force broker/Redis/DB outage separately and jointly. No cross-system exactly-once claim. |
| T05 Chain / fan-out | N=100/500/1k with multiple expiries and two skewed underlyings. Ensure CE/PE paired, partials same cutoff and universe, newer shard never fills prior cut, missing terminal progress yields explicit partial, row-level known time, bounded fan-out and safe rebalance. Compare cross-shard sum, PCR and Max Pain with monolithic reference. |
| T06 Public contract | S3 parser-ready v2 fixtures, units/quality/time/pins, JSON schema compatibility, historical and live modes, stale replica/supersession, optional fields, unknown enum policy, null distinct zero. Legacy compatibility and single-writer cutover with S3 owner signoff. Never run fixtures on operational topics. |
| T07 Historical runtime | Real S1 compatible pinned REST/exports, populated fixtures, Garage Parquet round trip, DB lease/retry/cancel/create manifest, checksums and immutable superseding revisions. Crash between upload and seal, expire export URL and restart. Time-slice boundary/pre-roll, exact vs rolling, no leakage, rerun deterministic. S2 Iceberg/Flink test only upon adoption, S1 integration on frozen interface fixture. |
| T08 Performance | JMH gates plus real broker/sink replay loads in [capacity plan](PERFORMANCE_ARCHITECTURE.md). Warm and cold, expiry opening burst, large option fan-out, slow consumers, 6h soak, simultaneous capped historical, memory growth and recovery under load. Check successful/error/coalesced counts, throughput and all percentiles together. |
| T09 Operational | End-to-end diagnostics, no unacceptable cardinality, release storage budget, tested startup/drain/restart, stale checkpoint purge authorization, schema incompatibility rollback, owner-facing SLO and known gaps. Broker/pool/bucket fault drills on isolated infrastructure. |

## Failure modes and runbook actions

| Failure | Detect and contain | Recovery, durable evidence and downstream effect |
| --- | --- | --- |
| Broker or network outage | Transaction/acks errors, write unavailable; bounded retry, stop acceptance on uncommittable stages. Avoid advancing consumed cursor. | Resume from committed offsets and store after restored quorum. Duplicate across independent sinks dedup by stable ID. Mark service and last snapshots stale; S1 retention may limit backlog. |
| Redis unavailable | Cache error/gauge, bypass and report stale/missing cache. Live state unaffected. | Populate from latest/DB projection with version guard. Never restore owner state from cache. |
| SQL unavailable | Projection lag, job/manifest transactions fail; Kafka live stages remain independent until resource guard thresholds. Pause jobs and projector, preserve offsets. | Retry same operation with idempotency key/lease token. Compare recorded manifest versions after uncertain commit. Downstream Kafka may continue; API may show stale projection. |
| Garage or export download outage | Object checksum fail, transient/unavailable job state. No readable dataset publication. | Retry bounded reads/uploads, acquire new authorized URL or record explicit expiry blocker. Verify object hash before seal, orphan part cleanup only under approved retention. |
| Task crash/rebalance | Group change and partition restore readiness. Fence/stop old task, abort incomplete stage. | Restore changelog, pending slots and immutable generations, then resume exact assigned offsets. Missing log ⇒ unavailable until approved reconstruction, not latest-offset skip. |
| Late/duplicate input or correction | Source coordinates and logical IDs, order comparator and bucket version. Track lag and late event reasons. | Original as-known output unchanged; create later corrections/revisions by dependency. Replay same logical ID no conceptual second result. |
| Partial output / uncertain txn | Transaction errors or Kafka projection mismatches. Close/reinit fenced producer as framework directs, investigate offsets/results. | Kafka EOS within topology stage. DB outbox may resend; stable ID reconciles. Versioned projector and S3 dedup/tests protect authoritative sequence. |
| Bad/slow numerics | Bounds/conditioning flags, worker time, nonconvergence diagnostics. Isolate heavy workload; return typed invalid/unavailable. | Retry only recoverable transport errors, otherwise intentional quality outcome. Stage cancellation/replacement based on input version, release by corrected result revision. |
| Flink failure (upstream or future S2) | Missing manifest/readiness, pin fails. Do not assume metadata alone implies populated archive. | Retry allowed S1 REST boundedly and wait for valid revision. Future S2 Flink job needs its own durable checkpoint/savepoint and isolated sink tests. |

## Metrics and alerts

Reuse Actuator/Micrometer and current trace propagation. Measure one counter per stage for ingress/accept/reject, state changes, scheduled/deferred/coalesced tasks, solver/vector/calculation counts, OI/volume coverage, stale/missing/invalid/clock mismatches, gaps and logical corrections; histograms for processing, pair alignment, queue, commit and input-to-output; gauges for Kafka lag/ownership/restore/queue/disk, heaps/native and GC, DB/WAL/cache, upload/lease/retry/progress and projections. Labels limited to environment, role, topic family, bounded partition or workload bucket, model, error and product. Instrument IDs only in sampled restricted traces/logs. Track clock offset and unclassified provenance.

Initial alarms: sustained lag age > target for five minutes, aborted transactions above baseline, restore remains blocked beyond budget, partition queue >80% for 30s, freshness rejection spikes by cohort, coverage drops below policy, free disk <20%, historical no progress over lease window or live p99 worsens beyond accepted limit. Route quality alerts to feed/integration owners, performance/restore to S2 on-call and reference availability to data owner; alert thresholds tuned to real cohorts.

## Operator procedures

- **Start:** verify broker/DB/time sync/config and schema support, exact epoch/app IDs, valid reference generation and role quotas. Restore before ready; enable output only after validated shadow counts/cut. Run health and one non-production lease/read test as applicable.
- **Shutdown/rebalance:** stop new work, pause feeds through framework, commit durable prefix and drain boundedly; fence after timeout. Inspect group, pending work and outbox. Do not force reset offsets to clear lag.
- **Restart/recovery:** check retention, committed offsets, changelog integrity and outputs, warm state/ref cohorts. For lost prefix stop scoped analytics, recover from authorized pinned sources only where admissible and record gaps. Replay output IDs must dedup.
- **History:** validate pin/coverage/mode/range and heap/disk budgets. Pause for live overload, cancel or retry by job ID, verify sealed manifest and output checksum. Do not overwrite published artifacts.
- **Overload/latency:** reduce historical budget and optional work first; inspect high-skew shards, GC, disk, ISR and solver counts. Stop or degrade visibly instead of dropping source facts. Profile and compare same workload for rollback decisions.
- **Schema issue:** quarantine redacted reject metadata with coordinates, pause affected cohort if widespread, run approved compatibility fixtures, then resume from preserved offsets. Keep one active semantically authoritative output path during rollback.

Performance thresholds and artifact retention remain owner approval gates. Report known limitations and observed effects under permitted load alongside successful runs. [Roadmap](IMPLEMENTATION_ROADMAP.md)
