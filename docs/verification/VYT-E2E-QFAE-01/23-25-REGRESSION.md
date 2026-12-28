# 23–25 · Failures, regression and workloads

## 23 · Reproduction register

| ID · severity | Original input and result | Correction and verification |
|---|---|---|
| OPS-09 · P0 | Five real synthetic MBDC records lost publisher and one fallback became MISSING in the legacy reader. | Both readers retain identity and the exact fallback label. Conflicting aliases fail. [Probe](checks/ApplicationProbe.java). |
| WIRE · P0 | Six bids became five. A 4,294,967,295 quantity or absent price became zero. OI 11.8 became 11. Missing bar counters gained defaults. An inconsistent correction bucket or frame passed and a missing appliedAt gained wall time. | Strict typed reads, no fabricated default, exact predecessor and availability checks. ProviderEvidenceTest. Separate long Dhan books. |
| REF · P0 scope gap | No private Dhan/hybrid evidence bridge. A trial assumed that the two canonical UUIDs were equal. Actual hybrid capture disproved that assumption. | DhanReference, HybridReference and V22 preserve both identities without widening authority. |
| CAL · P0 | Actual decoder rejected 3, 10, 30 and 60 minute names. Expiry close absent from daily processing in the original topology. | Contract-specific intervals and cut checks, tests ContractDayTest and CandleEvidenceTopologyTest. |
| HIST · P0 | Loopback chart for token 123 admitted 321, missing volume became zero and 5m entered a 1m request. The unqualified chart also entered realized analytics. | Client enforces request and shape and keeps ordinary chart observations unqualified. Replayed four inputs with zero admitted. Pinned path requires separate evidence. |
| ATM · P1 | All 100 rounded chains had a feasible solution but strict midpoints supplied no ATM. | [Independent fitted surface](09-14-NUMERICAL.md) preserves the raw refusal. |
| VIX · P0 | A six-second stale 13.2 level was used as 0.132. | Independent age, knowledge and alignment checks in VolatilityAnalyticsService. VixEvidenceTest. |
| PREFIX · P0 | With SQL progress 7, group 5 and presumed end 5 the old assignment chose 5 without examining the end. An expired initial prefix starting at 4 was also accepted. A trial recording notices alone still exposed an impacted head. | V21 locks and verifies actual committed history. V23 excludes the selected head from the known invalidation cut. ProjectionProofTest includes actual divergence, replacement and restart. |
| Shutdown · P1 | Original three-second metadata check took 60.507 s against a silent peer. Two build forks timed out on the closing admin client. | KafkaListenerStartupCoordinator limits requests and cancels probe work. 3.209 s in final run, readiness stayed down. No fork timeout. |
| SCALE · P0 | Strike 25950.0 became 2.595E+4 on JSON replay. Scale-sensitive Binding equality caused a false SOURCE_RESET and withheld a volume PCR of 2. Both the first reproduction and the disjoint delivery-coordinate fixture returned null. | CanonicalObservation.Binding now compares and hashes strike and tick by value. It preserves their original decimal representation and the remaining identity fields. QuotedChainTest.decimalNotationSurvivesReplayWithoutResettingVolume and BoundaryWitness verify three 10-unit call differences and three 20-unit put differences, zero denominators, reset and missing-counter controls. |
| LOAD · P1 | Two sustained attempts stopped at 104,020 and 119,665 of 120,000 shard outcomes. | The additional observation period below retains the original failed deadline. No throughput fix or SLA claimed. |

## 24 · Fresh tests

The unmodified parent in a clean input copy ran 232 occurrences in 69 suites, 209 passed and 23 opted out. The final clean verification ran 259 in 80 suites in 4m33s. **258 passed, zero failures or errors, one skipped.** The skipped Service1HistoricalDataIntegrationTest requires live configuration and was deliberately left off. Comparing Surefire class and method identities gives 27 additions, zero removed, renamed or newly disabled. The [27 additional controls](22-CONTROLS.json) identify each new occurrence, its category and the scope of its assertions. Focused runs and observers are excluded from these totals.

Earlier runs remain separate. Windows could not replace mapped Kafka log segments when aging historical fixture timestamps. Isolated KRaft tests keep a byte limit and avoid fixture compaction and age expiry during execution. The first full run failed five legacy outbox safety checks because the container reported a non-loopback server address. All five passed with a real embedded loopback PostgreSQL. The second build passed its assertions with the shutdown incident above. The third exited cleanly. A further independent counter case exposed SCALE. The fourth build covers the correction and exited cleanly.

Run on Java 21 with Maven cache populated, no broker configuration and disposable local databases only. For the legacy repositories, use a loopback PostgreSQL database named analytics_trigger_test under the disposable test account. Supply a generated synthetic value for $fixturePassword. For the chain use qfae_chain_test in isolated PostgreSQL with the needed TimescaleDB support. Do not point either gate at owner infrastructure. The application probe uses a third database. Use separate per-run directories.

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS='127.0.0.1:1'
$env:REDIS_HOST='127.0.0.1'
$env:REDIS_PORT='1'
$env:QFAE_MARKET_DATA_BASE_URL='http://127.0.0.1:1'
$opts = @('-Duser.timezone=UTC','-DargLine=-Xmx560m -Duser.timezone=UTC -XX:ActiveProcessorCount=2',
  '-Dqfae.shadow.kafka-test=true','-Dqfae.chain.projection-test=true',
  "-Dqfae.chain.jdbc-url=jdbc:postgresql://127.0.0.1:$port/qfae_chain_test",
  '-Pequivalent-work-codecs','-Dbench.smile-test=true','-Dqfae.batch2.benchmark=true',
  '-Dqfae.batch3.benchmark=true','-Dqfae.shadow.load-test=true','-Dqfae.shadow.load-rate=1000',
  '-Dqfae.shadow.load-count=2000','-Disolated.outbox.repository.confirm-disposable=true')
foreach ($key in 'trigger','outbox') {
  $opts += @("-Disolated.$key.repository.test=true",
    "-Disolated.$key.repository.jdbc-url=jdbc:postgresql://127.0.0.1:$pg/analytics_trigger_test",
    "-Disolated.$key.repository.username=postgres","-Disolated.$key.repository.password=$fixturePassword")
}
mvn -o -B @opts clean verify
```

## 25 · Dispatch performance and correctness

Each load input is a distinct exchange-clock spot UUID with synthetic price 101.05, one source partition and two shard decisions. The test checks the committed journal against exact IDs and values and requires two distinct routes per input. The offered clock is deliberately equal across rows. Private journal repartitioning by event ID can deliver older positions after later ones. ShardQuoteStore retains the newest 32 at each replica by market time, publication and source position here. Outside history is a reported state disposition. It does not remove the committed journal record. No price-eligible output count or sustained option capacity is inferred.

| Run | Submitted / s | Journal at last submit | Both decisions at last submit | Peak incomplete | Outside one or both caches | Completed after drain | Extra drain | Effective pairs/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 18,000 in ~60s | 300.0 | 17,989 | 17,914 | 613 | 206 | 18,000 | 0.539 s | 297.3 |
| 60,000 in ~60s | 999.8 | 50,165 | 28,055 | 32,057 | 27,004 | 60,000 | 97.833 s | 380.1 |
| Final clean 2,000 | 999.7 | 1,884 | 842 | 1,253 | 655 | 2,000 | 0.500 s | 799.8 |

At the sustained deadline, 106,349 shard decisions and 52,396 complete pairs were visible. All 60,000 decoded and 120,000 shard decisions eventually matched. Zero unexpected dispositions, missing identities or duplicate route effects in that fully drained sample. **The 90 s gate failed.** At 300/s and 1,000/s, respective p99 submission-to-shard observations were 1.744 s and 98.388 s. JVM CPU durations were 140.579 and 402.891 s. These include local Kafka and reader work. The two earlier sustained attempts have no final drain witness. Do not count their outstanding observations as recovered or lost.

Reproduce separately with ShadowLoadTest, the load property above and count/rate pairs 18000/300 and 60000/1000. The runs used 840 MiB / 4 processors and 880 MiB / 6 processors respectively. The sustained runs precede the legacy probe and strike-scale corrections. The fixed-clock spot workload has no strike change and uses the separate private runtime. The short run was repeated in the final clean build. The longer test reports eventual completeness before asserting the unchanged 90 s verdict.
