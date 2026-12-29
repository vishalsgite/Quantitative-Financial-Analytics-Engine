# VYT-E2E-QFAE-04 review

**PASS for the demonstrated isolated capture workflow. PARTIAL for historical coverage across all providers and products.** This delivery extends the accepted QFAE-03 package. No live access, licensed redistribution, trading, model training or downstream serving.

## Acceptance by request section

| # | Scope | Verdict and evidence |
|---|---|---|
| 1 | Identity and ownership | PASS. See custody below. One configured root, disabled BANKNIFTY, context unchanged. |
| 2 | QFAE-03-F01 | PASS. RedeliveryTest on unchanged QFAE-03 returned three 20 ms and three 900 ms known times for both capacities. DhanReference now reduces only eligible duplicate delivery IDs to their earliest attested capture before choosing the latest physical position per side. ProviderFields takes the later side and mapping availability. Physical ledger evidence is unchanged. Bid/ask, both capacities, four cuts, six orders, multiple copies, stale and newer sides, conflicts, source replacement and serialized reload are covered. No Dhan eligibility. |
| 3 | Inventory | PASS. Q-D01 and Q-D02 use existing pinned and streaming volatility and IV horizon contracts. Q-K01 and Q-G05 have a bounded capture adapter. The legacy token candle client and RealizedVolatilityService cache cannot certify a historical dataset. ShadowTopology, VolatilityCutWork, SourceLedger and their corrections remain live-only. |
| 4 | Consumption | PARTIAL. Pinned offline MBDC responses, page totals, snapshot, summary hash, full capture digest, immutable archive IDs and V28 checkpoint recovery pass. No upstream single authorized export joins every clock, revision, calendar, field and local decision. Direct downloads, entitlement and global archive completeness are unverified. |
| 5 | Relative contracts | PASS within captures. Fixed, WEEK/MONTH, ATM and signed offsets, actual strike and expiry substitutions, missing independent mappings and no synthetic returns are tested. |
| 6 | Replay | PASS within a bounded revision. Immutable views, replacement of all dependents, withdrawal, conflict checks and earlier reads. Identical historical and reversed canonical daily inputs match status, IDs, coverage, close and Yang-Zhang variance. No equivalence claim across unlike evidence. |
| 7 | Timeframes | PASS for attested sessions and compatible source intervals. One through sixty minute and daily grids, shortened final slots, missing middle, session gaps, OI endpoint and counter controls. No fabricated observations. |
| 8 | QF-028 through QF-034 | PASS individually. See [definitions and primary references](method.md) and numerical results. |
| 9 | Financial reconstruction | PARTIAL. Aligned closes, basis, carry, close parity, BSM and matching fixed-forward pricing, IV, all eight Greeks, variance coordinates and matured comparisons. A quoted surface, independent fair values and historical depth without corresponding evidence are NOT APPLICABLE. |
| 10 | Operational path | PASS for a bounded, private, single-writer worker. [Contract, controls and reproduction](run.md) include original capture custody, progress, quarantine, restart, transaction and projection rules. |
| 11 | Verification | PASS within the recorded workload. Numerical controls and packaged JVM results below. |
| 12 | OPS-09 | PARTIAL. Original scheduling, master/subscription refresh, unassisted replacement, continuous hybrid operation and coincident faults remain open. Real Dhan authority is BLOCKED on upstream evidence and the QFAE-12A integration. Physical fault and multi-session capacity remain with QFAE-13. |
| 13 | Evidence | PASS for bounded offline scope. Reconcile publication against the implementation using checks/regression.py and Git. |

## Numerical checks

The Python Decimal control reconstructs OHLC directly from original minutes for 66 deterministic populations including constant, trending and seeded irregular ranges and jumps. It computes sample variance from first and second moments and independently evaluates log components. There are 264 comparisons per statistical estimator, 132 integrated and 3,978 decomposition comparisons. Limit is 3e-15 absolute plus 3e-12 times magnitude. Relative error excludes magnitudes <=1e-14.

| ID | Maximum absolute error | Maximum relative error |
|---|---:|---:|
| QF-028 | 6.661e-19 | 3.376e-13 |
| QF-029 | 3.357e-18 | 4.865e-16 |
| QF-030 | 2.949e-18 | 4.237e-16 |
| QF-031 | 2.955e-18 | 4.171e-16 |
| QF-032 | 3.625e-18 | 3.786e-16 |
| QF-033 | 1.882e-19 | 3.200e-16 |
| QF-034 | 1.360e-19 | 4.389e-16 |

The separate 45-digit mpmath forward-form valuation differentiates all 84 committed BSM calibrations across original and corrected results. Price maximum absolute error 4.19e-12, worst derivative absolute error 9.08e-12 (annual elapsed theta), worst derivative relative error 1.39e-14 (charm). Bounds 2e-9 plus 3e-11 relative, relative reporting floor 1e-10. IV repricing residual at most 1e-7. No independent fair-value claim.

Development failures retained in the record include an ambiguous Quote import, a round-trip decimal scale difference in the shuffled-input comparison, and a hand fixture that used opening basis 15 instead of closing basis 19. Fixed the import, preserved BigDecimal scale and checked the actual closing grid. The expanded tests include the failing paths.

## Packaged execution

Four synthetic short sessions, fifteen instruments (spot, two futures and three irregular paired strikes at each of two expiries), 60 pinned constituents, 120 data pages, 300 minute observations per population. All 480 requested buckets qualified for OHLC, zero withheld in the positive population, 135 estimator windows, 42 converged IV values each on the initial and corrected cuts. The negative fixtures withhold affected slots and complete dependent windows. A missing individual statistic does not invalidate the observed bar.

The calculator ran 10 warmups then 100 full reconstructions in 2049.40 ms, 14,638 source rows/s, p50/95/99/max 18.769/36.334/42.063/46.212 ms per reconstruction. Process CPU 4250 ms, main thread allocation 1,125,576,520 bytes, sampled peak heap 171,838,336 bytes. This excludes parsing the outer file, transport and SQL. Single-machine measurements with two JVM active processors, 500 MiB harness heap.

The isolated PostgreSQL run resumed seven committed slices. Four fresh 400 MiB JVMs each consumed a request. Cold elapsed times including process startup were 6017/3730/3961/3382 ms for resume, exact retry, correction and withdrawal. Result persistence to SQL projection including Kafka took 349/228/211 ms for the three unique outputs. Sizes 580877/580916/475 bytes. SQL relations including indexes and TOAST totaled 1,294,336 bytes. Committed output bytes matched SQL and the uninterrupted financial reconstruction. The duplicate reused the original, the later cut changed the dependent windows and the withdrawal yielded no reconstruction. Before the first known cut nothing was visible. Each prior cause remained retrievable after withdrawal.

## Custody and verification

Clean main and origin/main initially c68af29c406651c020a7e821e9f36cc3f72470f0 (implementation f0f3bc2ea2e3b5c42573a52c896eefd120314283). LF-normalized src, .mvn and pom.xml population 402, SHA-256 979e98b8bc84f6c20cc372a2ddddb89646c4ed2e7e8e047d1d1c29e8660e15e2. Implementation bcb11a4dfad11c8ad770fc464fc9de87e8c19419 has 411 inputs, adde756e90fcc98a08467b40e073d49fa8eec56ef047eb8390326cbbcf33dab6. Clean JAR 7b4f7be75a736f8c9fe05553cb78891e0a4bc69a2b8fbfd3f10c237000d5df0b. All 728 BOOT-INF/classes files match target/classes and the observer extraction. Evidence commit changes docs only.

Clean verify 97 suites, 322 occurrences, 321 passed, zero failures or errors, existing live Service1 skip. All 314 prior identities and outcomes match. Eight permanent additions in HistoryTest and RedeliveryTest. The packaged observer is additional to Maven. Proceed to QFAE-05 under these boundaries.

Read-only inputs at intake and pre-publication check, all clean.

* Market-Broker-Data-Cluster 938fa0aad44da4fac7c3e92a353e0bb0a0c5a383
* broker-session-service a1627817bb70687baaa6c0c75440fd03292a1cab
* global-market-intelligence-engine ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365
* nifty50-sentinel 525390de12d909c1f88e024b095fd174f7618986
* feature-engineering 9a1c90cee241f92a82e0e03fce9583ee37050ecd
