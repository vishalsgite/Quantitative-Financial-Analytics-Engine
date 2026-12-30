# QFAE-13-R1 · Financial completion and recovery

**PERFORMANCE_TARGET_NOT_MET for repeatable 1,000/s financial completion. IMPLEMENTED_AND_VERIFIED for the demonstrated cold history recovery.** One and two workers each completed all 96 planned cuts at 1,000/s in a lower-contention run. Both missed obligations under contention. Keep the 25 s automatic and 58 s explicit deadlines. Do not qualify production from this control.

[Reproduce](reproduce.md) · [All episodes](episodes.tsv) · [Schedule and stage ledger](ledger.tsv) · [Independent financial checks](marks.tsv) · [Regression evidence](verification.md) · [Reader contract](../VYT-E2E-QFAE-14/)

## Custody

QFAE started on main at c5fa9c60b9b3fa7d6d244a9b0d06759ae8cea425. Its reviewed implementation was fa34c0d39e7b5fb814d2f8259223b2280b4f5b1d. Baseline 477 normalized build files, SHA-256 e9ef80dbbd7f8d0bf79fbd5093b2a095c66289b6bc5fb983c57991e39ba491b8. Existing 1,127 packaged entries checked. MBDC 6bc1fb9537c72c5a9665abd0a3ebd56eb7ed47cb includes 45cd7c11677173d541e83e610a5fcf58208f4396. Its withdrawal representation is usable as published. BSS a1627817bb70687baaa6c0c75440fd03292a1cab, GMIE ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365, Sentinel 525390de12d909c1f88e024b095fd174f7618986 and FE 9a1c90cee241f92a82e0e03fce9583ee37050ecd were references only.

| Change | Local implementation revision |
|---|---|
| Stream and broker work | cd09195b556bbffc20e47c1764f96b55ed955be8 |
| History recovery | df010e3dbab2e42c7b7c36749bd7da95577a503a |
| Private provider marks and book exclusion | 8b7521656eaebab0d7cbe09bb118fb6c0171710b |
| Private analytical read and tests | b3752f600523e10026d311ec00f2393f0948a9d1 |

Tested candidate 482 build files, SHA-256 76e900954db2080b8fa87becf621cba3afacae314efee1cf50e84099710f3424. 1,143 BOOT-INF/classes entries matched target/classes and extracted probe payloads byte for byte. Test JAR SHA-256 4d1f49158b2a08a5679749ecba41f0c219ff4efa6954ec307d316f4df0ae95c4. Rebuild packaging timestamps can change a JAR hash. The [identity check](checks/identity.py) binds normalized sources and class bytes.

## Where time went

Reproduced the unchanged two-worker failure before changing the financial path. Unique source coverage was complete even with zero eligible results. The first 1,000/s attempt had 30,094 observations waiting at peak, 45.351 seconds of drain and 77.07 cumulative seconds in unavailable proof attempts. Journal progress accounted for 61.26 seconds and source for 11.87. The second two-worker control also returned zero. This pointed to progress and data transport before pricing. One partition per ingress stage and two expiry placements make ownership asymmetric. A stream thread doing routing and shard work can hold back a barrier shared by both expiries.

* JFR sampling on the hot worker in the batching experiment found 61 execution samples under ShadowTopology.read, 49 under encoding, about 1.2 GB and 481 MB estimated allocations respectively and approximately 3.36 GB in the channel receive path. These are sample weights. They do not isolate a disk or database cause. Worker timers distinguish ingress, router, context, shard, capture and encode time from the admission and group-offset waits.
* A shorter poll and linger alone yielded 8/96 in the profiled two-worker run. Raising commit interval to 200 ms with batching still produced 0/96. The initial bounded memo and gap-probe change alone also produced 0/96 with two workers, although visible-gap probes fell from 472 (1,117 ms) to 57 (164 ms). Do not credit the improvement to cache reuse alone.
* WireMemo reuses immutable quote journal and routed objects only inside one topology, after full byte comparison, with direct replacement on collision. Each array is bounded by configured history times the existing index page count. Payloads above the admission size and alternate codecs bypass reuse. It never supplies an offset, certification, correction decision or input watermark.
* The attestor probes near the tail once to witness **pending** visible work. It can skip a repeated read only while the group position is still short of a witnessed record. It must still prove positive completion using the original progress or full visible-gap check. Retention and identity are checked again. No proof cache crosses an admission attempt, poll, rebalance or owner.
* The opt-in Streams transport block in the measured candidate used pollMs 10, commitMs 50, batchBytes 65536, lingerMs 10, retryMs 5, fetchBytes 32768, fetchWaitMs 15, pollRecords 1000 and lz4 true. fetchBytes sets the consumer fetch minimum. The profile reduces small transfers across process boundaries. Omitted settings retain the published transport. No scheduler, pricing, deadline, roster or eligibility change. Hot-path trials before the clean build used the same settings on the derived driver where indicated. The final A/B repeats set the application record itself.

The causal dependency on actual processed journal, context and shard positions remains. A delayed quote cannot be borrowed backwards. Do not increase freshness limits, bypass the witness, exclude the slow expiry, or interpret a successful input send as a completed calculation. No evidence justified changing PostgreSQL indexes, relaxing broker durability, rewriting mathematics, or distributing the proof across independent authorities.

## Counting rules

Windows-style local host, Windows 11 Home Single Language, i7-1355U with 10 cores and 12 logical processors, 16,453,064 KiB visible RAM, JDK 21.0.9. The embedded KRaft harness and projection driver use a 480 MiB heap. Each stream worker has a 390 MiB heap, two visible processors, one stream thread, UTC and GC logging. Single local broker with disposable topics, seven assigned partitions in this control, separate PostgreSQL schema per trial. Separate compressed candidate workers run the same bytecode. No reserved cores. Concurrent clean regression, history reconstruction, quantitative controls, JFR and additional producers vary by episode. Results are not a randomized sizing study.

The witness preserves spot, reference VIX, future, calls and puts with two expiries (six and two contracts). The planned population is the Cartesian product of exact expiries with positive cadence multiples through the offering end, fixed independently of completion. Expected contract IDs come from the dated roster. Check committed source offset, receipt from the producer, all expected route stages, cutoff, exact expiry, uniqueness, event and revision IDs, child payloads and SQL linkage. Acknowledged and journal counts are separately recorded. An ineligible row never pays an obligation. In the explicit interruption each economic request is delivered twice. Count physical certifications separately.

The scheduler uses known-at time. Last receipts can fall in the next scheduling bucket. The second-98 pair was real subsequent work, with 2 distinct expiries and 8 additional contracts. The old exact-count gate failed even when every planned key was present. The revised gate requires all planned keys and separately validates every additional eligible key on the same grid through the bounded observation tail. A single later expiry can add six or two contracts. No additional output repairs a missing earlier key. Rejected, expired or unavailable records are recorded separately. Exclusion counts can overlap missing obligations. Never sum physical denial counts and missing business outcomes.

[episodes.tsv](episodes.tsv) reports nearest-rank median/p95/p99/max in the units in its header. Routing is submission through observed full stage mask. Calculated is market cutoff through calculatedAt. Observer uses the monotonic planned cutoff through read-committed observation where available. SQL is an independent count, eligibility and child-link snapshot. Only passing full comparisons establish JSONB payload equality. In particular the first hot-ATM sample observed all expected SQL counts but failed a second count assertion. It cannot be credited with exact SQL reconciliation. Failed cases retain their driver errors. A dash means unmeasured. Per-worker CPU is process CPU through termination. Summed GC pauses can overlap. Heap is the peak observed before collection. Allocation uses sampled live thread totals and can miss ended threads. Broker wait categories can nest. Do not sum them as independent wall time. No precise attribution of native RSS, RocksDB compaction, SQL pool or lock delay, individual producer acknowledgements or family-specific production latency.

## Operating envelope

| Episode | Input/s, cadence | Workers | In-window chains | In-window contracts | Additional eligible chains | SQL eligible total | Interpretation |
|---|---|---:|---:|---:|---:|---:|---|
| single, unchanged | 1000, 2 s | 1 | 96/96 | 384/384 | 2 | 490 | Old fixed-count assertion failed. All keys accounted for |
| two, standard2, unchanged | 1000, 2 s | 2 | 0/96 each | 0/384 each | 0 | 0 | Confirmed financial failure |
| slow48 | 48, 2 s | 1 | 24/24 | 96/96 | 0 | 120 | Short control |
| ten96 | 96, 10 s | 1 | 6/6 | 24/24 | 0 | 30 | Short control |
| sustained | 96, 20 s | 1 | 96/96 | 384/384 | 0 | 480 | 16 minutes |
| five240 | 240, 5 s | 1 | 12/12 | 48/48 | 0 | 60 | Short control |
| auto480 | 480, 2 s | 1 | 96/96 | 384/384 | 2 | 490 | Maximum calculation age 24.937 s |
| match480 | 480, 2 s | 1 | 48/48 | 192/192 | 2 | 250 | Final application settings |
| two480 | 480, 2 s | 2 | 48/48 | 192/192 | 1 | 247 | Later near expiry has six legs. Fixed-count failure retained |
| high480 | 480, 5 s | 2 | 94/96 | 376/384 | 0 | 470 | 4 minutes, two subsequent unavailable rows |
| hotATM, hotRepeat | 480, 5 s | 1 | 16/16 and 12/16 | 64 and 48 of 64 | 0 | 80 and 60 | SQL count race on first. Exclusions on repeat |
| twenty1000 | 1000, 20 s | 1 | 6/6 | 24/24 | 0 | 30 | Snapshot only. Two unqualified subsequent rows failed all-record eligibility |
| ten1000 | 1000, 10 s | 1 | 10/12 | 40/48 | 0 | 50 | Two prefix failures, two subsequent spot exclusions |
| packedTwo | 1000, 2 s | 2 | 92/96 | 368/384 | 2 | 470 | Driver profile, two prefix failures and two admission expiries |
| pairFinal | 1000, 2 s | 2 | 90/96 | 360/384 | 2 | 460 | Four prefix failures and two spot exclusions |
| oneFinal | 1000, 2 s | 1 | 38/96 | 152/384 | 2 | 200 | 48 expired admissions, six prefix failures, four spot exclusions |
| quietTwo, quietOne | 1000, 2 s | 2 then 1 | 96/96 each | 384/384 each | 2 each | 490 each | Full parent/child and SQL checks passed |

The matrix varies rate and cadence in stages. It does not prove every cross-product cell. The consumer schedules over a changing knowledge clock. On the 11-token control the sustained trial routed 92,160 journals through 309,994 stages with peak 218 outstanding and 0.535 seconds drain. Worst eligible calculation was 2.070 seconds from cutoff. At 480/s the four-minute run processed 115,200 journals through 387,492 stages. Routing drain of 0.253 seconds still left two missing business keys. Short successful 480/s runs do not establish sustained capacity.

Lower-contention packaged repeats reached 96/96 at 1,000/s. One worker used 97.06 process CPU seconds, 3,993 peak outstanding, 0.235 seconds drain and 10.899 seconds maximum calculation age. Two workers used 91.20 plus 81.39 CPU seconds, 7,372 peak, 0.224 seconds drain and 14.146 seconds maximum. The measured offer was capped. No throughput multiplier follows. The simultaneous trials had materially different external work. pairFinal overlapped large private reconstruction. oneFinal overlapped the longer two-worker run and independent controls. The smaller gate also overlapped numerical checks. Worker count alone cannot explain the result.

The original 96-second 1,000/s mix remains a control. The hot variant keeps all tokens and assigns 12 additional updates in each 23-slot cycle to ATM options. The loaded reconstruction exercised pricing, calibration, scenarios, historical recovery and models in separate JVMs. A separate 48-instrument depth microbenchmark measured 1,500 L5, L20 and L200 operations per depth. These are not equivalent to a deployment-wide entitlement-backed workload combining every depth, burst, strike and expiry. The full intended NIFTY deployment, long high-rate stability, exact saturation frontier, power loss and distributed cluster behavior remain open.

## Recovery

Before implementation a supervised 6 s takeover of the committed 6,377,388-byte report returned exit zero with a missing projection. A longer baseline attempt also completed successfully, showing the race depends on assignment. After writer fencing, startup now records the read-committed output ends and committed group positions, drains any missing prefix through transaction markers, commits offsets after projection, then processes new commands. An outstanding SQL receipt check guards against process-local amnesia. SQL projection and receipt are atomic in the database. They remain separate from Kafka commit. The optional history session budget defaults to 10 s instead of relying on a longer client default. A supervisor must retry the same prefix and DB on a nonzero outcome. Do not resubmit a committed digest.

With projection locked and the original child terminated after commit, the final independent rerun returned exit 1 and HISTORY_RECOVERY_INCOMPLETE for a 6 s budget. A fresh 30 s takeover restored the same bytes without submission. A normal-budget crash rehearsal returned exit zero with projection confirmed. The full test interval of 41.52 s includes the first calculation, process termination, new JVM and assignment. Projection followed persistence by 10.73 s. A separately observed takeover had already committed SQL when the reader still owed marker progress. The updated witness accepts that as incomplete only when diagnostics and automatic position replay agree.

A duplicate input produced the same projected result. The corrected 6,377,436-byte report and 475-byte withdrawal kept predecessor identity. Rewinding the projection group across all three committed deliveries restored the exact end offset without another economic result. Staged or unacknowledged heads did not return an older projection. Both CLI and isolated read-committed reader used the actual history result topic. A separate seven-command partition quarantined an over-budget report and invalid predecessor, completed the next five including a duplicate and withdrawal, and retained 14,598,144 bytes in the test schema.

Missing SQL, transient Kafka errors or invalid assignments must be surfaced and retried with the same durable namespace. The controlled tests do not demonstrate arbitrary broker downtime, database power loss, all concurrent stale owners, or every possible point of calibration interruption. Existing fencing and immutable checkpoint tests remain applicable. Application process termination is the demonstrated failure.

## Interrupted 1,000/s control

All three interruption trials recovered the full 60,000 journal and 201,820 routing-stage inventory. In loss (unchanged), the forced replacement took 7.804 s to reacquire ownership. At first assertion failure the observer counted 50 certifications, 120 prefix failures and two expired physical admissions. The other 20 were unresolved at that stop. The previously published result of 22/192 is not the count in this rerun. The first loaded candidate interruptFinal stopped on COMMAND_SCOPE_OR_TIME with 38 certifications, 34 prefix failures and 8 admission expiries observed out of 192. No final SQL coverage claim for either failed observer.

In auditFinal the original worker was terminated after 12,094 confirmed routes and 24 logical requests. The producer continued. Reassignment took 8.120 s. Before applying the original assertions the independent observer read the committed prefix at second 115. This observation time is ten seconds after the last 58 s deadline. The original 48 market cuts, two exact expiries, per-market deadline, source assertions, position checks and SQL gate remained unchanged.

* 192 physical admissions certified, 192 capture dispatches, 96 accepted and 96 complete work outcomes. No refusal, expired calculation or duplicate contribution. All 384 child records linked. Exact SQL JSONB equality for 96 chain and 384 contract records. No unfulfilled key at the read fence.
* Calculation age p50 29.432 s, p95 39.561 s, p99 and maximum 40.611 s. 74 calculated by submission end. SQL observer saw the complete population 58.236 s after first offer. The latter is a different origin and cannot be used for the calculation deadline.
* Original R2 marks and independent subset ledger agreed. 1,152 price and 1,152 IV checks, 9,216 Greeks. Maximum errors 4.68e-11 price, 2.46e-14 IV and 7.96e-16 scaled Greek. Counted once.
* Across 21 separate observed populations in marks.tsv, 14,346 price and 14,346 IV comparisons and 114,768 Greek comparisons. Maximum errors 9.97e-7, 7.63e-10 and 4.56e-13 respectively within original budgets. These include eligible subsets of failed runs and subsequent eligible keys. They do not count missing positions as passing.

The successful run establishes recoverability in the demonstrated case. Interruption under sustained contention is still PERFORMANCE_TARGET_NOT_MET. No claim of an atomic database and Kafka transaction, physical power-loss protection or guaranteed multi-node capacity.

## Mathematical and operational controls

Full offline clean verify completed in 7 min 30 s. 114 suites, 423 occurrences, 422 passed, zero errors or failures and the existing live Service1HistoricalDataIntegrationTest skipped. The occurrence ledger confirmed all 418 predecessors with identical outcomes. Five new cases cover native exclusion, absent-side reasons, byte memo safety, output isolation and transport bounds. Additional notice assertions execute in ProjectionProofTest.

The unchanged QFAE-10, 11 and 12 oracle sets returned 16,226, 31,740 and 4,316 comparisons respectively. QuantLib and the independent Poisson overlay returned 308 additional committed portfolio checks. Maximum Heston and Merton price discrepancies were 6.54e-12 and 1.23e-11 respectively. Both portfolio signs and multiple origins retained the shared coordinate correction. Research checks returned SETTLED alongside PARTIALLY_SETTLED with 0, 1 and 4 configured scenarios. Merton returned 178.87237565078797 in both law sets against 178.87237565078975. Existing settlement, correction, explicit override, fee, missing evidence, joint simulation and calibration controls remain in the regression. No new claim of real-market accuracy.

The available pre-live kit contributed its price probe and independent comparator (420 comparisons, maximum 5.11e-10 absolute error, five repeatability checks). Q2-FIELD, SET, ROUTE, REC, LOAD, AUTH and EDGE guided targeted native presence, roster, coordinates, projection, capacity, grant and leakage controls. No full kit execution or per-case certification. The operational tests cover only the explicitly measured paths.

## OPS-09 and QFAE-15

SourceLedger now supplies a private notice receipt at an operator cut. Require original position and retained evidence, available and captured times no later than the cut, and preserve stream, kind, predecessor, content hash and as-known supersession. Existing notice validators retain incident, schedule, review authority, coverage and correction requirements. A local receipt neither authenticates a publisher nor authorizes gap closure or restoration. Retain [upstream obligations](../VYT-E2E-QFAE-12A/activation.md#ops-09) for original and fallback clocks, effective interval, incident scope, publisher identity, entitlement validation, corrected history and cross-consumer acknowledgements. Real service notices, outage recovery, GMIE/Sentinel and FE confirmations remain open.

Next acceptance should pin each repository and deployment manifest, repeat the full planned key and derivative inventory under normal and burst load with simultaneous depth and research, investigate earliest missed prefixes and expired captures, then repeat controlled failures from clean and retained state. Require positioned read-committed evidence and matching SQL, separately report every rejected and late key and exercise denial, restoration and withdrawal at consumer boundaries. Run the complete pre-live suite in its own authorized window. Reconcile all 105 requirements against actual source grants. Leave downstream ingestion and prediction disabled until separately authorized.
