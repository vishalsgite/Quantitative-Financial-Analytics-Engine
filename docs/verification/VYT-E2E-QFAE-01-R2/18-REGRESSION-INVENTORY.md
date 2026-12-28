# Clean verification

**PASS for the gated Java suite.** Java 21.0.9, Maven offline, UTC, two visible processors and 560 MiB test heap. [Named inventory](checks/tests.tsv) compares each unique Surefire class and test name, including parameter occurrences, with the prior stored final XML inventory. [Recalculate](checks/fingerprint.py) after clean verify.

| Clean suite | Suites | Occurrences | Passed | Failure | Error | Skipped |
|---|---:|---:|---:|---:|---:|---:|
| R1 final, retained | 84 | 274 | 273 | 0 | 0 | 1 |
| R2 first attempt | 87 | 288 | 282 | 5 | 0 | 1 |
| R2 second attempt | 87 | 288 | 286 | 0 | 1 | 1 |
| R2 third attempt | 87 | 288 | 287 | 0 | 0 | 1 |
| R2 after proof reader fix | 87 | 289 | 288 | 0 | 0 | 1 |
| R2 after grouping proof reads | 87 | 290 | 289 | 0 | 0 | 1 |
| R2 after the mixed instrument correction | 87 | 292 | 291 | 0 | 0 | 1 |

All 274 old cases have the same final status. Removed 0, renamed 0, newly disabled 0. Only Service1HistoricalDataIntegrationTest.loadsActualService1CandlesAndComputesRealizedVolatility remains skipped. No live connection was attempted. Synthetic replay uses separate witnesses. Additions comprise nine deadline controls, five custody and pending controls, one archive reassignment check, one HTTP rolling evidence check, a fetch budget and isolation check and a scope check for shared proof. RevisionQueueTest also gained transitive checks within an existing occurrence.

The first attempt used a mapped container port for the outbox cluster. Its own inet_server_addr resolved to a Docker network address and five AnalyticsOutboxRepositoryPostgresTest checks failed the disposal safeguard. The replacement was a separately initialized PostgreSQL 17 cluster bound directly to loopback. No guard was relaxed. The second attempt exceeded BrokerCutAttestorTest.realBrokerIgnoresUnrelatedShardLagButKeepsAllUpstreamBarriers' two-second budget with PrefixPending. This had passed in the first run. The third run repeated the exact budget and gates without source changes. All eight attestor cases and four Kafka runtime cases passed. A repeat proves success on that attempt, not an absence of timing variance.

The third run took 5 min 34 s. The new certified workload then exposed the idle fetch delay. The focused suite passed all nine broker attestor checks including the original real-broker control. The clean run on 5431ec45 repeated all gates in 5 min 11 s. The interrupted workload prompted one more focused run with all ten attestor tests followed by clean verification on 8d791cac. It took 4 min 55 s. The small gated load confirmed 2,000 journals and 4,000 shard decisions. The larger trials, integration drivers, numerical oracles, focused reruns and pre-fix failures are separate populations. Do not sum them into the Java count. The local JAR SHA-256 changed from 6923136858ec685e2531be6620b388d6fb28c4fd1c86932632cfb85f35033751 to e745dcc13913db2db74290525707eaf81d64b73486860f078646219c45e316ac. The interim executable after grouping has SHA-256 f94bf6dea8490eb684c2e5e1e1f689a8a029c046c4a9335a8716e6a4fcc9cb51. After the failure on alternating instruments, 34 focused tests passed with one skip, then all gates ran in 5 min 31 s on fb0369a7. Its executable has SHA-256 059ed7a93ba5f571583ff8c850de83d154e5d82153b5a74aa9767934d4d4aad7. Cold application replay again reached 120 verified positions. Use the source fingerprint for comparison across builds.

## Other attempts outside the JUnit inventory

The first extended bridge failed an observer count after all 17 revisions. See [OPS-09](13-OPS09.md) for the producer keys and unchanged financial population. A preflight compile of the automatic variant rejected a reused local Java variable. It was renamed before launching that variant. The first supplementary batch passed 16 commands. Its remaining daily driver rejected an underscore in the disposable schema name before executing financial code. A separate run and a complete repeat used a valid lower-case daily identifier with the unchanged driver. All 18 commands including its independent daily oracle passed in the repeat.

The Windows topology driver logged a failed atomic checkpoint file move and attempted its own non-atomic fallback. It completed HotCuts with all 384 checks. This is a durability caveat on that host. It is not evidence of power-safe checkpoint storage. The earlier R1 acceptance inventory includes failed sustained and incomplete financial cases. Those have their own R2 outcomes in [the reconciliation](03-R1-RECONCILIATION.tsv).

Two preliminary broker runs failed independent process verification even though their application records matched. The direct JDK launches subsequently passed the stronger test. The first automatic run stopped at a Redis endpoint check. After pinning the disposable loopback mapping, the replacement process and fresh PE value were both verified. These attempts and their causes are retained in [the register](04-DEFECTS-AND-REPRODUCTIONS.md).

Kafka Streams StateDirectory also logged that it could not change permissions on the disposable Windows state directories. The synthetic runs continued with their existing filesystem permissions. Verify state ownership and access controls separately on the intended host. These tests give no assurance on production directory hardening.

## Combined workload and auxiliary observer attempts

* The first mixed observer expected both expiries for India VIX. The placement manifest assigns that contextual identity to neither option shard. The corrected independent mask checks VIX context, both NIFTY spot and future routes, and the exact option expiry separately. It rejects any unexpected stage. The original two-route flat benchmark is unchanged.
* Two generated driver preflights failed compilation during development, one at the listener resource block and the other at a TimeUnit reference. A cold replay attempt referenced the wrong extracted classpath. Those attempts have no financial credit. Preserve the two distinct application failures described in [the defect record](04-DEFECTS-AND-REPRODUCTIONS.md) separately.
* The first two clock-variant dry runs hit generator assertions while placing the alternate call OI rule and removing the unrelated gap hook. The delivered generator checks each source anchor before running copied fixtures. No upstream file or prior fixture was edited.
