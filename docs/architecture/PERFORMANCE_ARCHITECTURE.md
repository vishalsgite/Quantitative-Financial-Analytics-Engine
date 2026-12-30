# Performance architecture

## VYT-E2E-QFAE-01-R2

The [matched observer](../verification/VYT-E2E-QFAE-01-R2/07-PERFORMANCE-BEFORE-AFTER.md) measures completion after independent validation of the journal and both mandatory routes per identity. Fourteen one-minute 1,000/s synthetic trials passed their fixed 90-second drain gate. All fourteen still had backlog at 60 seconds. Keep this result separate from sustained financial, SQL and application capacity. A task-local ordered page avoids repeated oldest-row seeks. Archive reassignment still reads and verifies each pinned segment digest.


**Current interpretation.** These measurements are planning and diagnostic evidence. Sustained eligible Kafka and SQL capacity, live demand and complete eligible recovery are unqualified. The relevant NIFTY baseline is the 48-instrument synthetic sequence below. Use the [release gate tracker](../11-roadmap/EXECUTION_TRACKER.md#controlled-live-test-gates), rather than any of the former throughput targets, to decide what can be claimed.


## NIFTY live pilot latency acceptance

The [public verification and performance tables](../11-roadmap/NIFTY_F4_F4R_QUALIFICATION.md#comparison-and-performance) preserve the observation denominator, resource samples and failed pilot. Restricting both boundaries to before the observer interruption still gives 49.047 s p99 for 121,559 healthy-scope quote obligations against 7 s. The [evidence JSON](../11-roadmap/evidence/nifty-f4-f4r-20261216.json) includes the measured hop distributions, missing timing boundaries, rank populations and histogram summaries.

On 16 December 2026 the interrupted live epoch measured 0.174 s p99 for receipt to independent read-committed normalized Kafka visibility (132,571 pairs). The full quote obligation path was 48.780 s p99 (128,389 contemporaneously timed healthy obligations) against the 7 s pilot. Selected contributing inputs to eligible Kafka chain p99 was 5.960 s (35,799 pairs), and eligible market-cut age p99 was 4.401 s (2,343 visible chains). Those populations use separate anchors. Keep both the configured intentional cut cadence and genuine availability delays visible. Kafka-observer to SQL commit p99 was 53.2 ms for eligible chains, using a signed observation boundary. Probe-clock gaps and post-crash reads do not establish market-time visibility. The one 15-minute certified sample does not establish a stable percentile. [F.4R qualification](../11-roadmap/EXECUTION_TRACKER.md#prompts-102b2b3l-f4-and-f4r)


The F.4 owner approved these pilot thresholds for the 32-instrument scope. Validate them during active traffic at the durable target. Treat approval as specific to this qualification and evaluate each boundary using paired clocks. Record p50, p95, p99, maximum, and every unavailable or unreconciled obligation. Compare the same source coordinates and output identities across stages. Measure intentional cut cadence, queue time, proof time, pure calculation and persistence separately. The existing calculation objectives and causal bounds remain in force. [Configurable research horizons](../onboarding/01_PROJECT_UNDERSTANDING.md) · [Matched F.3A measurements](../11-roadmap/EXECUTION_TRACKER.md#prompt-102b2b3l-f3a-targeted-recovery-and-concurrent-capacity)


The matched packaged 120 s run committed all 19,200 observations per arm and reconciled all 18,600 applicable quote obligations per arm. With certification enabled, three volatility outputs became eligible during the offer. The enabled/disabled scheduled-to-MBDC-receipt p99 was 10.4/9.6 ms, scheduled-to-eligible Kafka quote p99 was 4.108/4.093 s, and scheduled-to-SQL chain materialization p99 was 4.118/4.101 s. The matched 242/s burst delivered 4,356 observations per arm and met the existing 35 s drain. The quote SQL and Kafka percentiles are for whole paths. The timestamp pairs needed to certify each publication and projection hop remain part of F.4. [Packaged capacity and timing](../11-roadmap/EXECUTION_TRACKER.md#packaged-capacity-and-timing)

| Boundary | F.4 pilot acceptance threshold | Evidence and how to measure |
| --- | --- | --- |
| Market ingestion | Receipt to first read-committed normalized observation p99 at most 1 s | Instrument at MBDC receipt and an independent Kafka observer. Measure exchange-to-receipt separately when the exchange clock is trustworthy. The direct 160/s fixture measured enabled schedule-to-QFAE-route p99 at 1.914 s across a wider boundary. The matched fixture measured scheduled offer to MBDC receipt. Measure durable broker commit visibility independently for this acceptance boundary. |
| Analytical computation | Admitted cut calculation start to worker result p99 at most 250 ms | The enabled 160/s fixture recorded 88 full cut calculations averaging 10.57 ms with maximum 208.215 ms. Report the existing 20 ms bounded chain compute objective separately. Exclude slot wait, source proof and Kafka or SQL visibility from calculation time. |
| Eligible Kafka publication | Result ready to independent read-committed visibility p99 at most 1 s. For the tested 3 s quote cadence, scheduled source to eligible Kafka quote p99 at most 7 s. | The enabled 160/s fixture was 5.760 s p99 across the wider scheduled-source boundary. Attribute slot wait and certificate work separately. Quote and candle cuts have different cadences. |
| SQL projection | Read-committed Kafka observation to materialization of the same eligible identity p99 at most 1 s | The earlier 240/s diagnostic pair measured 0.97 s p99 across an observer-to-observer SQL boundary. F.3A measured 6.284 s p99 for scheduled-source to eligible SQL. Measure the projection hop on individually paired identities. Taking the difference of those population quantiles would misstate projection latency. |
| End-to-end data freshness | For a quote-based horizon H require eligible market-cut age at the consumer, with each constituent still meeting the existing clock and freshness contract, no greater than min(10 s, H/4). For a closed-bar feature require the latest expected complete eligible window and p99 certification-to-read visibility within 3 s during healthy operation. | A 30 s forecast horizon allows 7.5 s of quote-cut age and a 5 s horizon allows 1.25 s. Validate each with its cadence and observed inputs. A proof sample in the F.3A enabled fixture averaged 858 ms, and proof eligibility delay from request knowledge averaged 1.015 s. This does not measure downstream consumer delivery. Preserve the configured evidence and registration clocks for closed windows. |
| Recovery and drain | Fresh eligible quotes in both managed scopes within 60 s after dependencies are verified available. Require fresh volatility within 30 s of the first newly complete, verifiable window after recovery. No unexplained source or projection residue by the existing 24 s steady and 35 s burst drain deadlines. | F.3A observed fresh quotes in 13.37 to 50.42 s from interruption start. The F.3A.1 packaged matrix observed fresh eligible 1m, 5m and 15m volatility and both quote scopes in 16.91 to 73.43 s from interruption start. Report time from dependency availability and from completion of a fresh verifiable window separately. Report both clocks, loss classifications and time to stable Kafka and SQL sets. Time to form a new 5m or 15m window is separate from proof and output latency. The established 30 s certification work-age rule still applies. |

Recorded availability controls eligibility at the consumer. A correction learned later may change a new feature revision but cannot change the feature set available to an earlier prediction. Count late or missing eligible outputs as unavailable. An earlier valid value is stale under an exceeded age limit and should carry that state if a future approved feature contract permits using it. The shortest horizons remain unqualified where cadence and measured availability exceed their budgets.

## 10.2B.2B.3 NIFTY-first target

Use one configured live gateway and one QFAE worker for the initial 48-instrument planning case. Retain exact-expiry reducers, private topic ownership and the independent PostgreSQL projector. The 48, 96, 240 and 480 source observations/s scenarios stand for 1, 2, 5 and 10 updates per active instrument on average. The 1,000/s tier stays as secondary headroom. No live sample was collected. [Initial scope](LIVE_DOMAIN_SCALING.md) · [Reproduction](TESTING_STRATEGY.md#102b2b3-nifty-first-verification)

The earlier MBDC benchmark verified normalization and Kafka publication for 61,797 of 61,800 synthetic observations during a 60-second 1,030/s offer and all 61,800 at drain. Under a deliberate lane stall it reconciled 961 rejected observations and about two seconds p99. That test supports retaining the ingress stack and treating lane distribution and backpressure as specific risks. It excluded the real socket, live subscriptions, full normalization/candle path and live persistence. Compare the sanitized live token distribution, queue health and Kafka acknowledgement and DB visibility before changing lanes or gateway count. [Service 1 measurements](LIVE_DOMAIN_SCALING.md#synthetic-capacity-diagnostic)

The QFAE benchmark measures source-coordinate routing, contract and chain publication, and PostgreSQL observed-prefix checks separately. Eligible quote p50/p95/p99 apply to the covered obligations. Coherent chain processing uses the configured three-second slot and full upstream proof. It can finish later than instrument input state updates. The observer-to-observer SQL interval includes both observation schedules. Across prior diagnostics, proof and queue waiting dominated isolated numerical compute. The new results must be read against offer coverage, the remaining source obligations, the required startup and recovery behavior, and the clock and scope policy. The raw topic accounting reports logical values and excludes physical disk, replication and state compaction costs.

The isolated test used one QFAE thread with a 512 MiB heap, two partitions per private topic and separate loopback Kafka and PostgreSQL processes on the development workstation. All four W03 cases used the same 48-instrument synthetic market, seed, exact routing, 400-point strike buckets and SQL observer. The derivative mix does not claim a live contract inventory. The primary case offered for 60 seconds and the other rates for 24 seconds after five seconds of warm-up. Each allowed 35 seconds of drain.

| Planned/s | Sent and acknowledged | Complete routes during offer | Eligible Kafka / SQL coverage during offer | Eligible Kafka / SQL coverage by drain | Eligible Kafka p50 / p95 / p99 | Eligible SQL p99 |
| ---: | ---: | ---: | --- | --- | --- | ---: |
| 48 | 1,104 / 1,152 planned | 376 | 0 / 0 of 1,026 | 0 / 0 of 1,026 | unavailable | unavailable |
| 96 | 2,304 / 2,304 planned | 2,275 | 1,095 / 997 of 2,151 | 2,151 / 2,151 of 2,151 | 3.94 / 16.92 / 18.44 s | 18.79 s |
| 240 | 14,394 / 14,400 planned | 14,359 | 12,736 / 12,736 of 13,448 | 13,448 / 13,448 of 13,448 | 2.81 / 8.26 / 10.66 s | 11.09 s |
| 480 | 11,514 / 11,520 planned | 72 | 0 / 0 of 10,757 | 0 / 0 of 10,757 | unavailable | unavailable |

At 240/s the late route backlog was 35 and the route drain took 0.55 s. This run verified 38 eligible chains, 836 eligible individual contract revisions, 2,508 calibrated premiums and Greek vectors and 836 SQL observed-prefix heads. The option midpoint calibration difference from the synthetic input reached 0.00003379 in decimal IV. The cut-to-calculation p99 was 2.20 s over the 38 eligible chains and the signed contract-observer-to-SQL-observer p99 was 0.97 s. They are separate observations. The 480/s run ended the offer with 11,442 route obligations queued and left 163 unresolved at bounded drain. Its backlog already exceeded 6,000 halfway through the offer. The low-rate failure and the high-rate backlog leave overall sustained capacity unqualified.

Primary worker CPU was 101.77 process-seconds over the sampled interval, with about 330 MiB peak RSS. Broker CPU was 78.69 process-seconds and the projector used 14.25. Four-stage value amplification was 9.79× at 240/s and 9.75× at 480/s. The 480/s worker recorded 1.34 seconds of collector time in 262 collections. Processing and proof queues grew by seconds. These results leave physical disk attribution and the live sustained envelope open.

The W04 hard interruption at a planned 48/s recovered worker readiness in 48.27 s and eventually completed all 3,838 acknowledged routes. Both candle corrections produced linked successors, and all 44 checked SQL prefix heads matched their Kafka heads. There were zero eligible quote completions during offer. Kafka and SQL each covered 1,418 of 3,577 obligations by drain, including 541 of 1,341 submitted after readiness. For covered quotes Kafka and SQL p99 were 83.11 s and 83.49 s. This verifies scoped restoration, candle succession and observed-prefix agreement for the output produced. Complete eligible recovery remains open.

The focused 240/s comparison with one shard per expiry left the corpus, resources, source topics and proof rules fixed. Its first isolated broker timed out on `listTopics`. The one retry timed out on `describeTopics` while collecting topic pins before worker readiness. Neither attempt offered traffic. Retain the tested placement as the reference. No one-shard performance conclusion follows from these attempts.

## 10.2B.2B.2C equivalent-work measurements

These diagnostic comparisons ran on Windows 11 with an Intel Core i7-1355U, 12 logical processors, 16 GB RAM and HotSpot 21.0.9. They kept the 153-instrument, six-expiry cohort, exact-domain placement, seed, source mix, one worker thread, four Kafka partitions, 512 MiB worker heap, 640 MiB loopback broker heap and EOS policy the same. Each offered for 20 seconds and allowed 38 seconds to drain. Both used processor timers and a post-window committed changelog scan. PostgreSQL projection was outside the paired tests. Runtime wall-clock cuts and acknowledgements differed, so fixed-cut equivalence was checked separately. [Reproduction](TESTING_STRATEGY.md#102b2b2c-equivalent-work-diagnostics)

| Offered/s and codec | Submitted/s | Routes/s during offer | Eligible quotes during offer | Eligible quote coverage by drain | Eligible p50 / p95 / p99 | Core value amplification |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| 150 JSON | 145.60 | 107.25 | 0 | 361 / 2,687 | 28.91 / 37.38 / 37.64 s | 11.72× |
| 150 Smile | 144.00 | 84.00 | 0 | 353 / 2,665 | 32.21 / 41.83 / 42.08 s | 9.82× |
| 1,000 JSON | 999.50 | 179.35 | 0 | 9,775 / 18,500 | 34.59 / 43.53 / 45.56 s | 11.76× |
| 1,000 Smile | 999.25 | 204.25 | 0 | 4,823 / 18,496 | 36.90 / 45.83 / 47.32 s | 9.86× |

The L1 pair observed 43.72→35.14 MB in journal, 10.69→8.51 MB in context and 137.38→108.13 MB in shard values. Progress was approximately 55.3 MB in both. Context copies and route obligations remain required. The count of context records was 6,003 and 6,001, with 70,158 and 69,909 shard records. Retained timeline changelog values declined from 116.50 to 90.77 MB. These are logical value bytes through sampled stable ends, excluding network framing, compression, replication and physical RocksDB writes. The codec cuts core value amplification by about 16%, while the L1 eligible coverage observed within the horizon fell in this single pair. The 150/s generator missed scheduled submissions under this instrumented profile, and its eligible results arrived after offer.

The L1 core scan counted about 124,000 progress records in each run, up to the observed stable ends. The quote timeline changelog counted 103,128 and 101,682 records. The quote-count changelog had 13,824 records and 110,592 value bytes in both. Durable retries accounted for 10 of 63 JSON admissions and 11 of 68 Smile admissions. Certified and cut-work value bytes totaled 1.41 and 0.89 MB. Those two trials published different output counts, including 240 and 144 contracts respectively, so the traffic difference on these downstream topics is an outcome of timing and coverage. It is not a codec saving.

L1 p99 producer acknowledgment was 25.83 ms for JSON and 25.99 ms for Smile. Cumulative p99 visibility was 5.53/6.61 s at ingress, 9.72/10.13 s at the router and 11.58/13.83 s at context progress. Schedule-to-route p99 was 21.18/21.21 s. Context has its own input population. These observations include queueing, transport, commits and observer polling. Processor timers below use separate boundaries, so differences between these percentiles do not estimate service time.

| Targeted attribution | New measurements and limits |
| --- | --- |
| Serialization and routed replication | At L1 router route encoding accumulated 0.76 s in JSON and 0.85 s in Smile. Source JSON decode remained active and accumulated 2.04 and 1.86 s. These timer sums include scheduling effects. The existing context owner already encodes once for a fan-out, and every destination still writes a copy. Prior JFR sampled Jackson, strings and byte-array allocation. This trial isolates the representation switch, with no encoding CPU win established. |
| Timeline work | Shard service accumulated 17.28 and 15.33 s. Capture accumulated 307.57 ms over 40 calls and 284.50 ms over 34 calls. The bounded range reads per instrument and per-row decoding both sit inside capture. Timeline changelog byte reduction is measured. Range-read latency, cache misses and physical compaction costs remain unresolved. |
| Proof and scheduling | There were 20 and 26 measured proof attempts, of which 14 and 17 were unavailable. Full source waits totaled 19.46 and 21.29 s, and scoped shard waits totaled 13.57 and 10.93 s. Stage timers can overlap other worker work. Global source, journal and context progress and repeated broker proof work remain the main measured gating costs. Financial calibration is reached only after eligible capture. |
| Durability | Admission publication transactions accumulated approximately 0.51 s across 17 calls and 0.47 s across 18. These samples cover admission batches. The complete Streams commit and broker storage cost still needs an isolated durability-equivalent experiment. |
| Workstation resources | L1 worker CPU samples totaled 93.31 and 88.41 s, with peak sampled RSS of about 431 and 395 MiB. Broker CPU was 58.91 and 59.81 s. Late-offer route backlog was 16,386 and 15,899. These trials share one host and disk. No physical disk attribution or multi-host gain follows from these samples. |
| Partition skew and GC | JSON context progress counts were 245, 2,891 and 2,867 across active context partitions. Shard counts were 19,353, 19,296, 15,470 and 15,472. Smile counts differ by fewer than ten per active context or shard partition. Router partitions had about 6,000 observations each. Worker JVM GC time was 910 and 892 ms across 310 and 307 collections. These counts isolate neither concurrent GC CPU nor task queueing. |

The unchanged arithmetic oracles and frozen-cut comparison establish numerical compatibility for the checked values. The process comparisons demonstrate an internal byte reduction and provide no evidence of sustainable eligible L1 output. A larger-rate run would compound the measured backlog. The current case for preparation or batching starts at the proof and capture boundaries and keeps the eligibility gate intact. [Candidate dispositions](TECHNOLOGY_DECISIONS.md#102b2b2c-equivalent-work-boundary)

The separate Smile W04 diagnostic restored a worker with fresh local state in 51.06 s. It reconciled all 4,950 routes and two acknowledged candle-correction coordinates with successors. It covered zero of 4,578 quote obligations, including zero of 1,891 after restored readiness. This verifies codec-state restoration and candle lineage for that fixture. It establishes no eligible quote recovery or SQL projection result.

The 31-instrument W01 pair used one thread, two partitions, 55/s, a 26-second offer and a 30-second drain without the optional state audit. JSON covered 1,257 of 1,384 quote obligations during offer and Smile covered 1,283. Both reached 1,384 by drain. Eligible Kafka p50/p95/p99 were 2.73/4.16/4.57 s for JSON and 2.75/4.15/4.47 s for Smile. All 1,430 source records routed in each run. These single bounded trials establish comparable coverage at the practical smaller workload. They leave repeatable throughput and latency advantage open.

A 31-instrument Smile recovery with PostgreSQL exposed an overly strict observer check. All 360 eligible persisted children had an observed-prefix head, but 24 arrived after a child at a later market or knowledge cut. A read-only check after the run showed that the database selected the later cut in all 24 cases. The observer now derives the expected head from committed Kafka children, ranks by market and then knowledge cut, and accounts for supersession before comparing the result. The serving SQL and projection were unchanged.

The repeat at 55/s with a 90-second offer and 40-second drain passed. The replacement was ready in 45.14 s. Kafka and PostgreSQL covered 4,524 of 4,717 quote obligations before offer ended and all 4,717 by drain, including all 2,293 post-readiness obligations. Both acknowledged candle corrections produced successors. All 318 checked SQL prefixes matched the committed Kafka head. The repeat had no late older child at any checked prefix. Eligible quote p99 was 56.88 s for Kafka and 57.18 s for SQL, measured from source scheduling across the interruption. This single-host check qualifies the small recovery fixture and leaves larger eligible recovery open.

## 10.2B.2B.2B distributed domain trials

The matched W03 diagnostic used 153 synthetic instruments across six exact expiry scopes, four partitions, one Streams thread and 512 MiB heap per worker, and a separate 640 MiB loopback Kafka broker. Every trial offered 1,000 source records/s for 20 seconds after warm-up and allowed a 38-second drain. It checked 40 assigned input partitions in the Kafka group before offering traffic. The legacy row uses the previous date-only placement and global proof in the same compiled application and observer. Heap limits grow with replica count. The four-worker node shared the same workstation and disk.

| Layout and workers | Submitted/s | Routes in offer | Routes by drain | Eligible quotes in offer | Eligible quote coverage by drain | Eligible Kafka p50/p95/p99 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Legacy, 1 | 999.30 | 14,942 | 19,986 / 19,986 | 0 | 18,438 / 18,497 | 21.73 / 30.76 / 31.77 s |
| Exact, 1 | 999.50 | 14,311 | 19,990 / 19,990 | 0 | 18,474 / 18,500 | 31.29 / 41.81 / 43.83 s |
| Exact, 2 | 999.45 | 3,248 | 19,989 / 19,989 | 0 | 18,322 / 18,499 | 35.46 / 44.82 / 46.08 s |
| Exact, 4 | 985.50 | 4 | 15,956 / 19,710 | 0 | 0 / 18,242 | No eligible samples |

The replica count increased route backlog on this workstation. Late-offer samples showed 5,028, 5,664, 16,727 and 19,689 outstanding source routes in row order. Internal value bytes across the four cases were 11.695×, 11.758×, 11.758× and 11.432× source bytes, excluding protocol and retained changelog overhead. The four-worker row still had retained route backlog at the observation boundary. Sampled combined worker CPU and peak RSS were 67.44 s and 409.38 MiB for the legacy row, 66.02 s and 428.22 MiB for exact one, 174.89 s and 652.68 MiB for exact two, and 346.44 s and 1,033.53 MiB for exact four. The first exact-two attempt was interrupted and excluded. Certification can still repeat global upstream proof across different required shard sets. The worker and attestation counters support measuring that cost separately before further changes. No L1 run demonstrated eligible steady-state completion. [Reproduction](TESTING_STRATEGY.md#102b2b2b-distributed-verification)

The hot-domain W04 drill used two workers, a 75-second offer at 150/s, a hard interruption and a surviving peer. The replacement restored fresh local state and the group regained complete and disjoint ownership in 46.05 s. All 11,250 source routes reconciled by drain, including 5,991 during offer. The observer verified 5,238 of 10,417 measured quote obligations in both Kafka and PostgreSQL by drain, including 1,899 of 3,737 after restored readiness. Zero eligible quotes completed during offer. Both out-of-order candle corrections linked successors. The observer verified 96 SQL observed-prefix projections and had zero pending chain or contract rows at the reconciliation boundary. Eligible Kafka p50/p95/p99 were 57.51/91.64/95.77 s, conditional on observed eligible outputs.

The four-worker 100/s smoke used the same 153-instrument cohort and observed all four shard owners. The generator submitted 560 of 600 scheduled records and each submitted route completed by drain. The verifier checked five eligible chains, 120 eligible contract events and 360 pricing and Greek vectors. The eligible revisions used pre-offer inputs, so none covered the 530 measured quote obligations from the offer window. This result verifies eligible calculations on the four-worker topology and leaves its live coverage and capacity gates open.

## 10.2B.2B.2A live domain capacity

The [synthetic MBDC capacity diagnostic](LIVE_DOMAIN_SCALING.md#synthetic-capacity-diagnostic) measures production queue, decoder, routing, normalization mapper and Kafka publisher classes against a disposable loopback broker. Source publication, QFAE required-route completion, eligible analytical completion and persistence each have their own denominator. The [live scaling design](LIVE_DOMAIN_SCALING.md) records the global QFAE proof partition budget and the measured MBDC lane concentration that guide the next comparison. Full Service 1 capacity, live feed rates and QFAE L1 remain open.

## 10.2B.2B.1 data-plane isolation

The correction keeps every durable boundary in the current shadow topology. Prior isolated W01/W03/W04 trials at the exact starting revision supply the baseline. Post-remediation offers use the same deterministic seed and cohort, partition and worker counts, heap profiles, logging, local broker and SQL settings. The participant clocks and actual pacing remain part of the evidence.

| Stage | Work and ownership | Candidate cost to isolate |
| --- | --- | --- |
| Ingress | `MbdcObservationDecoder` parses provider evidence, validates identity and session state, then stamps QFAE knowledge time. `ShadowTopology.Ingress` serializes admitted journal and progress records. | JSON decoding and journal encoding, typed field conversion, identity digest assembly and producer calls. |
| Router | Reads and decodes the journal, hashes canonical instrument/body and source time evidence, checks the revision window, writes a seen entry and emits a routed record or a context journal entry, plus progress. | Digest materialization, seen lookups and writes, extra context representation. |
| ContextOwner | Reads context and uses the bounded hot index plus durable latest state. Encodes one immutable routed payload for each fan-out operation, then forwards it to each planned route. | Per-target network and changelog bytes still multiply. Reusing the encoded body is already implemented. |
| ShardOwner | Decodes each route, checks epoch, placement and reference identity, updates quote/candle state and processed-prefix state, then emits progress or synthetic-work demand. | `ShardQuoteStore` reads row and count, then appends a row. At capacity, eviction uses an ordered range lookup and delete. Stored routed values are decoded again during bounded cut selection. |
| Capture and valuation | Attested historical cuts capture all required shard inputs, including exact market and knowledge boundaries. The coordinator validates parent/child consistency and publishes immutable revisions under Kafka EOS. | Range reads and JSON decoding during capture, coherent work assembly, pricing and encoding separate from broker visibility. |
| SQL | Read-committed consumers persist revisions and observed prefixes with their own database transactions. | Individual JDBC transaction, idempotent conflict checks and SQL observer delay. |

`--audit-state` enables processor service histograms for ingress, router, context, shard and capture, and a separate bounded read-committed changelog audit after the observation window. Routine matched runs keep the extra stage timing off. Service timers include synchronous processor work and producer enqueue overhead. Observer percentiles measure cumulative visibility or sampled SQL observation. Derive no stage latency by subtracting unrelated percentiles. Changelog scans count retained value bytes and records up to sampled stable ends. Earlier compacted values may be absent. A scan that misses a partition end reports incomplete. Topic values exclude keys, headers, compression, control records and replication. Device-level waits, exact RocksDB block-cache efficiency and per-call native state latency require additional instrumentation.

Historical B2A logs contain aggregate counts for the 118 W03 gaps and seven W04 post-ready gaps. They lack per-coordinate failed matches. The original cause of each gap is unresolved. New runs record every uncovered synthetic source coordinate and categorize the observed boundary, including terminal route disposition, incomplete route, missing eligible slice, older selected quote, prefix omission or missing sampled SQL projection. These categories describe evidence at the benchmark deadline. They supply neither a root cause for absent eligible slices nor a waiver of responsibility.

### Local measurements

| Matched trial | Acknowledged/s before → after | Offer route completions/s before → after | Eligible quotes in offer before → after | Eligible quote coverage by drain before → after | Eligible Kafka p99 before → after |
| --- | --- | --- | --- | --- | --- |
| W01 55 | 55.0 → 55.0 | 54.45 → 54.35 | 944 → 899 | 1,065/1,065 → 983/1,065 | 4.78 s → 6.27 s |
| W01 150 | 149.8 → 149.9 | 147.10 → 146.70 | 1,083 → 1,181 | 1,450/1,450 → 1,451/1,451 | 5.03 s → 5.68 s |
| W03 L1 | 998.8 → 998.7 | 340.50 → 418.30 | 0 → 0 | 9,403/9,521 → 9,520/9,520 | 22.46 s → 19.34 s |
| W04 short | 80.0 → 80.0 | 28.06 → 28.63 | 159 → 205 | 159/1,183 → 205/1,183 | 3.49 s → 4.41 s |

Eligible-output percentiles cover only completed obligations. W01 at 55 and the continuing W04 rerun showed 82 and 397 coordinates, respectively, where every matching eligible selection used an older quote for at least one required expiry. These are coverage variations, even though all source routes completed. The 397 continuing W04 gaps were after readiness. Its two exact candle corrections were present in linked successors after 229 ms and 1,105 ms from scheduled offer, with 432 checked SQL prefixes. The prior continuing W04 covered 3,623/3,630 after readiness. The new result is 3,163/3,560. The evidence identifies the selected-evidence boundary and does not establish why a fresher eligible slice was absent.

The fresh comparison used a disposable extraction of the exact starting source with the same obligation reporter in both builds. At 55/s both covered 1,065/1,065. Kafka completions inside the offer rose from 907 to 968 with p99 from 6.02 to 5.36 s in that pair. The separate remediated repeat covered 749/1,063, leaving 314 coordinates without an observed eligible instrument slice. A fresh starting-revision L1 run covered 9,339/9,526 with p99 27.84 s, leaving 187 terminal route dispositions. The remediated L1 repeat covered 7,503/9,518 with p99 18.87 s. Every L1 run completed zero eligible obligations before offer end. These results expose variability and leave parity of coverage across repeat trials unresolved.

W03 recorded 12 proof attempts, 19 committed retries and 24 committed certificates. At the same starting revision it recorded 14, 23 and 25 respectively. Group offset calls moved from 330 to 296 and metadata calls from 21 to 18. One retry-only proof used its hint and observed advanced offsets within 4.62 ms. The audit trial also exercised the advanced branch. These single pairs leave causal throughput improvement and performance under prolonged unchanged progress unqualified.

The state audit used the same W03 input settings with additional processor timers and JFR. Its results quantify internal traffic and service cost, independently of unprofiled capacity. Across all phases it observed 15,029 acknowledged sources and 13.07 MB of source values. The journal carried 15,029 records and 27.20 MB, context 3,706 and 6.60 MB, shard input 33,769 and 66.08 MB, and progress 67,317 and 29.01 MB. Their sum is 9.86 times source value bytes. Admissions and retries together carried 48 records and 28.8 KB. Certified work, cut work and lifecycle are additional traffic. Chain, contract and realized outputs totaled 421.9 KB of values. The stable-end changelog scan completed all 17 observed stores and counted 63.24 MB, including 54,746 quote-timeline records with 58.14 MB of values. Quote count entries are much smaller at 30.7 KB. These totals do not measure physical writes, RocksDB compaction, replication or compression.

Shard progress was nearly balanced at 16,778 versus 16,775 across the two partitions. Ingress counts were 8,627 versus 6,402 and context 1,422 versus 2,284. The result shows different placement pressure by stage. The unprofiled W03 worker sampled 80.8 CPU seconds against 79.2 baseline and 357.4 MiB RSS against 361.8 MiB. Shutdown state was 25.56 MB versus 24.90 MB. The audit worker sampled 85.8 CPU seconds and 373.7 MiB RSS. JFR captured 575 Streams-thread execution samples among 655. HashMap, Jackson parsing and deserialization, and strings were among the top sampled paths. These observations support targeting JSON and persistent timeline traffic before replacing arithmetic.

| W03 audit service estimates | Samples | p50 / p95 / p99 / p99.9, ms |
| --- | ---: | --- |
| Decode | 15,029 | 0.061 / 0.409 / 1.179 / 6.029 |
| Ingress | 15,029 | 0.155 / 1.048 / 3.014 / 13.106 |
| Router | 15,029 | 0.276 / 1.505 / 3.799 / 13.105 |
| Context | 3,706 | 0.220 / 1.244 / 3.669 / 17.825 |
| Shard | 33,769 | 0.237 / 0.851 / 1.900 / 7.340 |
| Capture | 76 | 1.884 / 11.518 / 18.858 / insufficient sample |

The same diagnostic observed p99 40.4 ms to producer acknowledgement, 3.12 s to visible ingress progress, 4.82 s to visible router progress, 5.80 s to context progress on its subset and 12.10 s from schedule to complete routes. These cumulative distributions include transport, queueing, commit and polling. Stage service measurements cannot apportion the entire difference. Store-level reads, cache, flush and compaction analytics, per-stage queue residence and physical disk attribution remain open.

### Amplification classification and next boundary

Journal and committed progress carry required identity, fencing and recovery evidence. Context fan-out carries required inputs to configured strike and expiry owners. A full routed payload is encoded once per fan-out and its value bytes recur at each destination and in quote-history state. This recurrence is the primary byte-reduction hypothesis. Writer-side JSON materialization for identity digests and repeated state decoding in bounded cut ranges are separate allocation hypotheses. The JFR diagnostic attributed approximately 1.13 GB of sampled allocation weight to byte arrays and 356 MB to hash nodes across the recording. Those weights are sampling estimates, with setup and drain included. Timer histograms, JFR and the post-window scan are optional diagnostic work.

The next isolated comparison should replace the full internal representation of routed observations and quote-timeline entries first. Keep equivalent required fan-out, commits, corrections and replay evidence. Test full-schema binary codecs, buffer reuse and cache/compaction telemetry under equal work before expanding the replacement boundary. Measure the complete graph against the existing Java implementation and the Rust, Flink and native boundaries in the candidate specification. No candidate has completed that qualification.

### Latency budget boundaries

Keep sub-millisecond decode and state work as an engineering objective. Instrument-local recalculation has a proposed 50 ms committed visibility objective after relevant evidence becomes ready, subject to equivalent eligibility and existing parent/child atomicity. A periodic coherent chain has a separate two- or three-second scheduling interval, followed by journal, route, attestation, capture, calculation and committed publication. Measure scheduling wait separately and test the post-cut stages before setting a tighter budget. Authoritative successors require their own timed evidence-readiness, withdrawal and replacement windows. SQL has a distinct 250 ms projection objective from Kafka visibility, with verifier polling measured separately. These are targets. Rate tiers remain L1 1,000, L2 5,000, L3 10,000, L4 25,000, L5 50,000 and L6 100,000 normalized source records per second.

## 10.2B.2A analytical control plane

Previously each dirty shard was able to dispatch the same periodic cut. The admission listener consumed one record per poll and ran four sequential broker fences, including repeated metadata, retained-start and committed-progress queries. Failed late attestations also called the broker. Publication waited on each individual send and committed the consumed offset separately. Automatic request duplicates could therefore multiply broker work while the causal path was already behind.

The updated task-owned slot path suppresses redundant periodic admission writes and preserves the fixed market and knowledge boundaries. The listener attempts a proof for up to four marked automatic requests using one broker sample from the poll, bounded retries and an atomic publication transaction. Stable-end samples remain sequential across stages. Broker identities and retained starts are checked again at the end. A proof can reuse one recent group position read across stages and refresh it when a stage is still behind. Visible-gap probing runs on progress change or a 250 ms fallback. Explicit and authoritative processing retain separate authority rules. [Admission contract](DATA_AND_EVENT_CONTRACTS.md#automatic-cut-admission-and-retry)

[PRE-LIVE-01 R2](../verification/VYT-E2E-QFAE-PRE-LIVE-01-R2/README.md) tests delayed dispatch and separates the cost of concurrent historical computation from live-path scheduling. Restricting the synthetic research process changes resource competition. It leaves the financial JVM, observation roster, causal proof and deadlines intact. A registered journal or an expired admission is insufficient evidence of completion.

The three-second benchmark cadence is an intentional periodic sampling policy. The supported configuration allows whole seconds from two through thirty. Compare the existing two-second setting against three before selecting any smaller period. Instrument-local spread and valuation calculations run inside the coherent-cut worker for chain/child publication. An independently eligible instrument surface would change the downstream contract. Chain and cross-expiry logic remains coordinated. Managed rate, calendar and candle correction paths retain their separate evidence and revision authority.

### Measurement and proposed data-plane follow-up

Record original and retried admission values separately. `qfae.shadow.cut.proof` counts actual broker attempts. `qfae.shadow.cut.attestation` counts per-request certification or terminal unavailable outcomes. `qfae.shadow.cut.broker` reports bounded operation tags for metadata, starts, stable ends, group offsets, visible-gap polling, sequential stage duration and shard-tail scan. A stage timer includes its operations. `qfae.shadow.cut.admission.age` is Kafka record timestamp to listener delivery, which includes time on the client-supplied clock. The publication timer covers the admission transaction and excludes valuation, Streams capture and SQL.

The matched repeats used the same Windows 11 workstation, JDK 21, Kafka 3.7.1, PostgreSQL 14.10, seed 102, two partitions, two Streams threads and WARN logging. W01 at 55/s used 22 seconds warm-up, 20 seconds offer and 30 seconds drain. W01 at 150/s and W03 at 1,000/s used five seconds warm-up and ten seconds offer, with 25 and 35 seconds of drain respectively. W01 includes SQL projection. Counts below are quote obligations, with incompatible or incomplete cuts excluded from the eligible numerator.

| Workload and variant | Submitted and acked/s | Routes/s in offer | Eligible quotes in offer | Eligible coverage by drain | Eligible Kafka p50 / p95 / p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| W01 55 baseline | 55.0 | 54.50 | 192 | 1,065/1,065 | 12.63 / 22.27 / 23.54 s |
| W01 55 optimized | 55.0 | 54.45 | 944 | 1,065/1,065 | 2.71 / 4.18 / 4.78 s |
| W01 150 baseline | 148.3 | 16.50 | 0 | 1,403/1,436 | 11.25 / 16.30 / 17.44 s |
| W01 150 optimized | 149.8 | 147.10 | 1,083 | 1,450/1,450 | 2.80 / 4.42 / 5.03 s |
| W03 L1 baseline | 997.2 | 133.90 | 0 | 3,768/9,506 | 30.08 / 34.62 / 35.59 s |
| W03 L1 optimized | 998.8 | 340.50 | 0 | 9,403/9,521 | 17.23 / 21.81 / 22.46 s |

On W01 at 55/s, eligible p99 fell 79.7% and eligible completion in the offer increased from 9.6 to 47.2/s. The SQL observer p99 was 338 to 317 ms relative to its Kafka observer. At 150/s it was 1,431 to 289 ms on the two trials. These observer timestamps include polling. Wall-clock cuts and available inputs vary between process runs. Validation checks lineage, reference values and independently expected analytics, with exact output IDs reconciled within each run.

| Workload | Baseline writes / distinct IDs | Optimized writes / distinct IDs / durable retries | Actual proof attempts baseline to optimized | Certified requests baseline to optimized |
| --- | ---: | ---: | ---: | ---: |
| W01 55 | 209 / 60 | 60 / 60 / 0 | 209 to 29 | 9 to 60 |
| W01 150 | 282 / 28 | 24 / 24 / 0 | 270 to 11 | 20 to 24 |
| W03 L1 | 470 / 24 | 51 / 28 / 23 | 470 to 14 | 19 to 25 |

W03's 23 repeated IDs were explicit durable retry records. There were no redundant original writes on these optimized trials. At 55/s, the 29 proof attempts made 58 topic metadata calls and 185 group-offset calls for 60 distinct certifications. The earlier implementation required five topic metadata calls per successful proof by construction. Per-operation timings of that baseline were unavailable. The optimized W01 proof timer summed 16.14 seconds for 29 attempts. W03 had seven success and seven pending attempts, with 330 group-offset calls and 21 topic metadata calls across all attempts. Each new attempt samples current mutable broker positions. The fallback is progress-aware polling, without a cross-attempt broker cache or notification service.

The L1 route rate through drain was 535.1/s in the baseline and 527.2/s optimized. One matched pair does not establish a statistically stable throughput bound. Eligible completions are still concentrated in drain at L1. Request coalescing improved eligibility while leaving the majority of per-source routing and progress traffic intact.

The two-second W01 control lowered p99 from 4.78 to 4.27 s and increased admissions from 60 to 88. Eligible completions in the offer decreased from 944 to 925. Both controls covered all 1,065 obligations by drain. Retain the existing configured cadence while comparing more workloads.

The matched short W04 recovered at 48.08 s in the baseline with the external harness wait, and at 46.03 s using the production startup path. Both reconciled 1,280 source obligations, 32 chains, 192 children and four realized-volatility successors. The optimized run reached 159 eligible quote obligations by the offer end while the replacement was still offline. The short offer ended before owner recovery.

A separate W04 offered for 100 seconds to span the interruption and recovery. Following startup at 45.24 s, 3,623 of 3,630 quotes offered after readiness reached eligible Kafka and SQL results, with 3,499 eligible during the offer. Across the entire trial, all 7,999 acknowledged routes finished. There were 96 projected chains and 576 projected children, with 564 exact observed-prefix checks. Both measured candle correction coordinates appeared in committed successors. Scheduled-to-successor latencies were 317 ms and 1,194 ms for the two corrections. The scenario did not produce a rate or calendar withdrawal. The 56.69 s p99 across all covered quotes includes the outage.

The W03 worker sampled 90.86 CPU seconds and 346.9 MiB peak RSS before the change, versus 79.19 CPU seconds and 361.8 MiB after it. Reported collector time/count changed from 762 ms/262 to 563 ms/196. These totals include startup and drain. The optimized JFR repeat found 561 Streams-thread execution samples out of 627 and an estimated 1.17 GB of allocated byte arrays over that recording. HashMap, JSON parser and Kafka client paths appear in samples. The four internal value topics remain at about 9.9 times input bytes, with 128.81 MB for 13.06 MB of source values over all phases. The bounded experimental runs leave long-soak and distributed resource stability unverified.

For separately authorized 10.2B.2B work, measure unavoidable and duplicate journal, context, shard and progress bytes per accepted source, independently of the number of automatic retries. Prototype bounded byte reuse or compact progress only with full schema equivalence, identical correction and prefix outcomes, and unchanged restart semantics. Evaluate fan-out, partition skew, cache and state-store writes before a replacement codec or distributed engine. Java 21 and Kafka Streams remain the reference serving implementation for these comparisons.

## 10.2B.1 isolated baseline

The harness runs standalone Kafka 3.7.1, QFAE Streams and the optional real PostgreSQL projector in separate JVMs. A deterministic sender and an independent read-committed observer share the driver JVM and a monotonic clock. The PostgreSQL observer polls immutable IDs every 250 ms. Windows process samples must identify the Java VM behind the PATH launcher. UTC governs processing and exact expiry instants are constructed from Asia/Kolkata session evidence. A single local broker, replication factor one and the configured EOS v2 commit interval apply throughout the comparisons. See [reproduction instructions](TESTING_STRATEGY.md#102b1-end-to-end-benchmark).

| Workload | Coverage |
| --- | --- |
| W01 | NIFTY and BANKNIFTY, two expiries per underlying, three strikes and paired CE/PE per expiry, four futures, both spot instruments and India VIX as context. Prices have a common 22% synthetic volatility, parity-consistent midpoints, valid tick-sized spreads, visible depth, volume and OI. The fixture seeds three intraday windows per underlying. |
| W03 | Same instrument universe with a seeded 75% options, 10% spot, 10% futures and 5% candle mix. The default underlying selection skew is 65/35. Source partitions and hot shard placement are independent controls. |
| W04 | W03 mix with duplicates, out-of-order authoritative candle corrections and a hard interruption. The restarted worker starts with a fresh local state directory and the same Kafka application identity. |
| W02 and W05 | Use enlarged expiry/strike controls for wider chains. Parallel historical reader contention remains an independent test. Historical orchestration is outside the benchmark. |

### Measurement contracts

- The pacer reports planned opportunities, actual submissions, broker acknowledgements, missed deadlines and producer errors. A scheduled send can be at most 125 ms late and have up to 4,096 in flight before the generator skips an opportunity. Latency distributions include acknowledged and completed observations with explicit denominators. Misses and undrained observations remain visible as counts and are excluded from percentiles.
- A source is identified by topic, partition and offset. Source-route completion is the first committed receipt containing all expected stages and destinations for that source. Terminal duplicates, rejects and retention outcomes have separate counters. Report completion within steady state and a separate drain-inclusive rate.
- An eligible analytical completion requires an observed chain containing the instrument and expiry, an equal or newer market observation, causal source coverage and all expected children. Quote obligations are reported separately from candles, duplicate receipts and context with no configured analytical scope. Current automated cut admission coalesces eligible quotes, so several source coordinates can complete against one committed revision. A quote requires all affected configured expiries.
- SQL completion independently requires the relevant immutable parent and child IDs. The SQL observer can poll a committed record before the Kafka observer sees it, so their signed difference is a visibility proxy. The projector also reports transaction wall time and cluster WAL change. Neither an ack nor a Kafka observer timestamp supplies exact SQL commit time.
- Count eligible IV results, Greek vectors, chain revisions, children, parity, basis, liquidity, realized volatility and reported attribution separately. The worker calculation timer counts attempts, including partial output. The harness checks repricing against the synthetic input premium and known volatility, paired parity, exact lineage and observed-prefix child visibility. Independent Decimal oracles and dedicated tests cover pricing algorithms, Black-76, estimator equivalence and correctness invariants.
- The market cutoff to calculation distribution applies to eligible output. It contains capture, waiting and computation since the market boundary. Early trial summaries called this boundary `eligible_cut_to_calculated`. The measurement did not record the instant the cut first became eligible. Use the worker's calculation timer for active calculation cost.
- Topic sizes use value bytes, excluding keys, headers, protocol framing, compression and replication. Micrometer transaction-related timers and Kafka Streams commit totals have different sampling boundaries. GC and process aggregates include startup and drain. A sum of processing timers across threads is neither critical-path latency nor CPU time.

### Results on the local process profile

The trials ran on Windows 11 build 26300, an i7-1355U with 10 physical cores and 12 logical CPUs, 15.7 GiB RAM and NVMe. HotSpot 21.0.9 used G1 with four reported CPUs and caps of 640 MiB broker, 512 MiB worker, 384 MiB driver and 256 MiB projector. Kafka and PostgreSQL communicated over loopback. Other workload and free memory varied on the workstation. These durations support controlled comparisons and expose backlog at L1.

| Trial | Submitted/s | Routes complete during offer/s | Routes complete including drain | Eligible quote coverage by drain | Independent SQL evidence |
| --- | ---: | ---: | ---: | ---: | --- |
| W01, 55/s | 55.0 | 54.4 | 1,100/1,100 | 1,065/1,065 | 60 chains, 360 children, 24 eligible child prefix checks |
| W01, 150/s | 149.9 | 147.1 | 1,499/1,499 | 1,016/1,451 | 23 chains, 138 children, 30 eligible child prefix checks |
| W03, 1,000/s, two threads, WARN | 998.9 | 0 | 9,989/9,989 | 3,777/9,521 | Projector disabled |
| W03, 1,000/s, two threads, default log | 999.9 | 0 | 3,750/9,999 | 0/9,543 | Projector disabled |
| W03, 1,000/s, two threads, WARN repeat | 997.3 | 0 | 9,973/9,973 | 3,466/9,507 | Projector disabled |
| W03, 1,000/s, one thread, WARN | 999.7 | 0 | 9,997/9,997 | 2,444/9,529 | Projector disabled |
| W03, 1,000/s, four threads, JFR | 997.2 | 0 | 9,972/9,972 | 1,769/9,506 | Projector disabled |
| W03, 1,000/s, four threads, unprofiled | 994.7 | 0 | 9,947/9,947 | 2,428/9,482 | Projector disabled |
| W03, 1,000/s, two threads, resource sampling off | 999.9 | 0 | 9,999/9,999 | 2,445/9,531 | Projector disabled |
| W03, 1,000/s, two threads, one partition | 995.9 | 0 | 4,055/9,959 | 0/9,493 | Projector disabled |
| W03, 1,000/s, two threads, four partitions | 997.5 | 0 | 9,975/9,975 | 0/9,506 | Projector disabled |
| W03 burst, 3,000/s, four partitions and hot shard | 2,989.5 | 0 | 7,657/11,958 | 0/11,400 | Projector disabled |

W01 route completion p99 was 1.82 s and eligible Kafka output p99 was 22.59 s over covered quotes. The independent SQL observer reported a 325.9 ms p99 signed difference across 138 child events. W01 published five eligible chains, 30 eligible children, 90 fitted premiums, 90 Greek vectors, 15 parity bands, 10 futures analytics and four attributions. The maximum midpoint IV difference from the fixture was 0.00001235 on the decimal sigma scale. W03 at L1 accumulated about 1,000 acknowledged yet route-incomplete sources per second during the initial offer. The first and repeat WARN trials drained their source route obligations in 13.72 and 16.83 s after the offer. Default logging left 6,249 routes unfinished after 35 s. This controlled comparison supports logging mode as a contributor on this fixture. It does not quantify the full causal contribution or supply sustained eligible capacity.

After a 22 s warm-up at 55 source/s, W01 held a bounded route backlog through the 20 s offer and reached 375 ms route p99. All 1,065 measured quote obligations reached eligible Kafka and SQL results during drain. Scheduled quote-to-eligible Kafka p99 was 23.46 s. The control logged 170 unavailable attestations against eight certified attestation attempts. This separates the ability to keep up with routing for a short window from eligible sustained analytical capacity. The automatic admission path checks the source, journal, context and shard fences in sequence against one deadline. Repeated attempts can consume time while useful work waits. The aggregate observations leave the relative contribution of each fence and retry unmeasured.

On the first W03 run, the measured source values totaled 8.69 MB in steady state. Across seed, warm-up, offer and drain, the journal was 27.19 MB, context 6.60 MB, shard input 66.04 MB and progress 29.00 MB. Mean measured elapsed decode, router encode and context encode were 0.178, 0.091 and 0.092 ms over their respective populations. Twenty-one chain calculations took 410.8 ms combined, while only three chain results were eligible. These times and the profile identify work before eligible publication and materialization as the priority. RocksDB write amplification, separate commit round trips and per-partition queue service demand remain open.

The unprofiled four-thread run measured p99 84 ms to producer acknowledgement, 3.12 s to ingress progress, 9.52 s to router progress, 9.76 s to context progress on the context subset and 17.68 s to full route completion on the scheduled clock. These are cumulative visibility distributions with different populations and clocks as defined above. The one-, two- and four-thread W03 trials all accumulated backlog during their L1 offer. JFR increased the observed four-thread route p99 from 17.68 s to 18.82 s on this comparison. The sampling-off run also accumulated backlog and drained at 354.2 routes/s versus 371.7 with sampling in the adjacent WARN control. Variability prevents assigning an isolated profiler or sampler cost to either difference.

In the partition sweep, the same two-thread W03 workload drained all route obligations at two partitions. At one partition, 5,904 obligations remained at the deadline. At four partitions, all 9,975 routes completed with 31.86 s of post-offer drain. Neither the one- nor four-partition run produced eligible quote results. These measurements establish that partition and thread increases alone did not meet the full-path gate. They are single-node observations under shared host load.

The four measured internal topics carried 128.83 MB of value bytes for 13.07 MB of source values over the same phases, or about 9.9 times the source payload. The W03 WARN repeat sampled 91.38 CPU seconds and 296.7 MiB peak RSS in the broker, 114.53 CPU seconds and 375.8 MiB in the worker and 45.14 CPU seconds and 255.9 MiB in the driver. The worker reported 188 garbage collections and 726 ms of aggregate collector time. Local worker state occupied 21.8 MB after stop. The operating-system measurements on the original W01 and first W03 runs targeted the Windows Java launcher shim. Those CPU and memory samples are excluded.

The four-thread JFR trial recorded 788 worker execution samples, with 662 attributed to Streams-named threads. HashMap, method-handle linkage and Jackson parser frames appear among the reported leaf classes. Allocation samples weighted byte arrays at 1.26 GB and hash nodes at 538 MB over the recording. These weights are statistical allocation estimates over the whole run. Broker samples showed replica and collection paths. Broker JFR FileWrite events totaled about 648 ms across 27 thresholded events. These events sample longer operations and leave block-device throughput unmeasured.

The W01 SQL read verified 30 eligible child prefixes and found one exact-cut candidate across expiries. The term-structure function returned zero compatible slices for that candidate. Retain the existing exact-cut guard. A full-path term-structure throughput and correctness measurement needs a coherent multi-expiry prefix and context.

| PostgreSQL 14.10 group | Rows/s | Commits/s | Group p50 / p99 | WAL for 960 chain rows |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 248.9 | 248.9 | 2.95 / 25.87 ms | 1,886,096 B |
| 8 | 448.9 | 56.1 | 16.37 / 31.52 ms | 1,852,856 B |
| 16 | 659.2 | 41.2 | 23.09 / 47.70 ms | 1,850,424 B |
| 32 | 555.6 | 17.4 | 51.85 / 111.41 ms | 1,849,224 B |

The native Windows SQL fixture measured 960 ordered chain materializations with synchronous commit and the existing indexes. Group 16 had the highest observed write rate in these trials. Group 32 increased tails and reduced throughput. These are chain-only, single-client comparisons. W01 additionally measured mixed committed chain and child projection. Qualification requires batching mixed output with lag bounds and retry correctness, including partially available parent/child revisions. WAL includes the local cluster's other activity during the sample. The historical 10.2A measurements used a different PostgreSQL 16.16 Docker/WSL profile.

W04's immediate cold starts failed in two bounded trials. A diagnostic with broker logs recorded startup rejection while the killed worker still held group membership. The benchmark supervisor then separated owner release from restart. In the successful follow-up the prior membership emptied after 35.2 s of replacement-side polling, and the new worker reached UP 48.8 s after interruption. It restored 14,182 changelog records, reconciled all 1,279 acknowledged route obligations and observed 37 chain and 222 contract rows in SQL. Out-of-order candle correction processing produced four realized-volatility successors. Chain output was partial or unavailable in this recovery workload, with zero eligible quote obligations completed. The fixture preserved duplicate rejection, immutable identities and source fences. Timed managed rate/calendar changes, missing-predecessor HTTP recovery and a competing live owner still need workload evidence.

### 10.2B.2 handover

| Finding | Source and supporting evidence | Proposed investigation and acceptance |
| --- | --- | --- |
| B1-F01 · P0 | `ShadowTopology.ShardOwner.dispatchAutomatic`, `CausalCutControl.Admission` and `BrokerCutAttestor`. The first L1 W03 run produced 540 admissions with 28 distinct cut IDs and 529 unavailable attestation attempts. | Prototype bounded coalescing of equivalent automatic admissions and progress-aware retry while preserving explicit cuts, certified supersession, private authority and closed source fences. Prove that no required successful cut or correction is lost after ownership transfer. Compare repeat attempts, age since eligible input, and committed analytical coverage under identical pressure. Requires current Kafka only. |
| B1-F02 · P0 | `ShadowTopology.Ingress`, `Router`, `ContextOwner` and `ShardOwner`. The same W03 run consumed about 15,026 inputs over all phases and emitted 33,545 shard-input and 67,302 progress records. | Measure repeated representation and writes before trialing bounded reuse or stage fusion. Compare traffic, state and CPU per acknowledged source. Require equivalent identity, disposition, retained barriers, EOS abort and restored-prefix evidence. Stage fusion has higher recovery risk than reducing duplicate encodes. |
| B1-F03 · P1 | `ShadowChainProjection` chain and contract listeners. Independent grouped chain materialization and full-path tests have distinct timing boundaries. | Use bounded JDBC grouping with commit and prefix lag limits only if mixed parent/child tests show improvement in WAL or transaction overhead. Preserve immutable conflict handling, parent/child ordering and observed-prefix withholding. |
| B1-F04 · P2 | The 10.2A Rust/C++ probes preserve ordinary absolute prices while losing nonzero time value near numerical boundaries. | Keep Java as the reference worker. Require measured stable kernel parity, fully priced eligible output and a total-path benefit before testing native integration or a Flink migration. Run any codec proof against the complete internal schema and fixtures. |
| B1-F05 · P1 | `ShadowRuntime.start` and `initializeEmptyInputs`. The immediate fresh-state restart was rejected during the broker startup checks while the previous group still had members. | Measure startup rejection causes, owner release and resume time. Verify delayed startup retry in the serving supervisor against an isolated cluster, while protecting committed offsets and strict retained-input checks. Include authority restoration, transaction abort and mixed projection before accepting a recovery objective. |

For B1-F01, the 512 repeated requests in the first W03 trial give a 94.8% ceiling on request reduction if every repetition were redundant. Some retries advance causal progress, so treat this as a bound on an estimate and independently reconcile each successful cut. Implement this as a moderate-complexity change to the existing worker and validate restart and corrected-cut ordering. For B1-F02, reducing repeated progress or routed values could reduce broker, allocation and storage cost. Estimate the benefit only after quantifying avoidable bytes with identical terminal outcomes. Start with a reversible encoding experiment, keeping the existing router and state format as the rollback. For B1-F03, smaller commit count can improve capacity while increasing commit age. Test bounded groups of 1, 8, 16 and 32 under the same deadline and restore profile. Keep the single-row path available. None of the three investigations requires another datastore. Defer EOS removal, separate serving infrastructure and whole-engine replacement.

Start measuring the p99 5 ms source-to-ingress, 20 ms ingress-to-shard, 50 ms analytical Kafka and 250 ms SQL objectives at their declared boundaries. The fixture schedules automatic cuts at a three-second cadence and checked work can wait for causal progress across durable hops. An all-source 50 ms contract needs a cadence and commit strategy that preserves causal completion. Report eligible-cut service time and schedule-to-output time independently until that strategy is measured. Test 1, 5 and 10 million independent financial calculations per minute separately from the L1–L6 source traffic ladder.

## 10.2A experiments and capacity

The G3 source and test baselines are recorded in the [tracker](../11-roadmap/EXECUTION_TRACKER.md#prompt-102a-architecture-investigation). The experiments leave serving code, Kafka authority and MBDC unchanged. All observations below come from bounded synthetic loads. No tier is qualified.

### Current data path and invariant catalogue

MBDC publishes provider-qualified normalized observations. `MbdcObservationDecoder` validates canonical bindings, tick and candle schema, clocks and numerical domains. `ShadowTopology.Ingress` serializes the admitted observation into the journal and writes progress. `Router` reads the journal, checks source event identity and deduplicates using persistent `SEEN` state. Options go to their shard. Spot and futures go through `ContextOwner`, which reads and maintains owned context and encodes once per change before fan-out. `ShardOwner` validates membership and retains bounded quotes, candle sequences and barriers. `CausalCutControl` attests source and internal prefixes. `ChainCutCoordinator` evaluates coherent captures and emits linked chain and contract revisions. `VolatilityCutWork` applies the separate candle/window policy. `ShadowChainProjection` reads committed outputs, materializes immutable PostgreSQL facts and advances observed-prefix progress. Eligibility is independently fenced by scope, epoch, lease and revision.

| Invariant | Required equivalence and baseline check |
| --- | --- |
| Identity and time | Preserve producer topic identity, coordinate, provider-qualified observation, exchange, market, receive, availability and knowledge clocks, exact contract expiry and civil Asia/Kolkata session boundaries. See `ShadowFoundationTest`, `TimestampDomainAlignmentTest` and G3 strict rate/calendar regressions. |
| Causal state | Preserve original market cut, eligible knowledge boundary, frozen input lineage and closed source/context/shard prefix. Missing retained edges, epoch or progress fail closed. Retain fail-closed source offset checks after restore and after discarded input. |
| Corrections | Preserve ordered candle sequences, calendar contradiction handling, strict effective rate retrieval, scoped predecessor-linked withdrawals and closed restored IV-sample lineage. Retain correction authority separately from ordinary quote ordering. |
| Math and outputs | Keep deterministic exact quote identity, option side, model choice, units and numerical statuses. Preserve independent Decimal tolerances, Greek conventions, arbitrage bounds, tick-size conditioning and cross-expiry eligibility. Publish chain and contract revisions together under their existing Kafka commit. |
| Recovery and downstream | Exactly-once Kafka task offsets, state and associated output, including restarts and ownership transfer. Preserve immutable SQL event IDs, conflict detection, latest projection, monotonic prefix proof and current lease fences. Kafka durability and SQL completion have separate lag budgets. |

### Ingress measurements

Windows 11, native Oracle HotSpot 21.0.9, Intel i7-1355U with 10 physical and 12 logical cores, 6.5 MiB L2 and 12 MiB L3, 15.7 GiB visible RAM, NVMe SSD. Available host RAM at initial inventory was about 1.05 GiB. Native benchmarks ran directly on Windows. PostgreSQL ran under Docker Desktop/WSL2, which reported 12 logical CPUs and 7.60 GiB available to the engine. Other workloads shared the host. The Kafka fixture used one in-process KRaft broker, two partitions/Streams threads, replication and transactional min ISR 1, two spot routes, RocksDB and EOS v2 with the QFAE 50 ms commit interval. CPU and allocation counters include the broker and driver. This local topology does not establish distributed replication capacity.

| Experiment | Events | Offered source/s | Committed shard outcomes/s | Distinct ingress coordinates/s | Complete by offer end | p50 / p95 / p99 / p99.9 (s) | Drain (s) | Outside retention |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| Profiled L1 | 2,000 | 999.2 | 89.1 | Uninstrumented | 0 shard outcomes | 42.53 / 43.26 / 43.41 / 43.44 | 42.87 | 1,806 |
| Unprofiled L1 | 2,000 | 989.0 | 209.7 | 104.8 | 0 | 16.31 / 17.34 / 17.40 / 17.43 | 17.05 | 1,886 |
| WARN logging L1 control | 2,000 | 987.7 | 587.2 | 293.6 | 0 | 4.73 / 5.09 / 5.13 / 5.18 | 4.79 | 1,886 |
| Lower-rate control | 3,000 | 250.1 | 248.9 | 124.5 | 102 | 11.70 / 14.17 / 14.73 / 14.76 | 12.11 | 2,782 |
| L2 burst | 6,000 | 4,848.1 | 564.1 | 282.1 | 0 | 14.97 / 19.47 / 19.91 / 19.91 | 20.03 | 5,784 |

The test offered against the wall clock and observed read-committed stage progress. In the instrumented runs, every source offset had two distinct committed shard routes with zero unexpected outcomes. A coordinate reaching both ingress obligations includes legitimately rejected or outside-history route outcomes. Production completion additionally requires a terminal policy outcome for all mandatory analytical work and any required SQL prefix. No analytical worker or SQL writes participated in these load measurements. G3 saw 6.14 s p99. The repeat with WARN logging saw 5.13 s p99 versus 17.40 s in the default unprofiled run. The comparisons suggest logging/host effects, without isolating the causal magnitude. All runs accumulated backlog. An actual sustainable capacity bound was not established.

For unprofiled L1 the stage p50s observed from source submission were 5.96 s at ingress, 10.65 s at router, 15.38 s at context and 16.31 s after both shard outcomes. Their p99s were 9.32, 14.17, 16.92 and 17.40 s. These are cumulative visibility distributions with polling and queueing, so subtracting percentiles does not yield stage service cost. Mean measured decode was 1.11 ms per input, whereas the only cold context lookup took 0.10 ms. A source body averaged 841 bytes, journal body 1,636 bytes and all corresponding committed progress bodies 2,115 bytes per source. The spot fixture adds one context record and two routed records per source, then store and changelog writes. The first four topic paths and distinct routes were reconciled. Changelog bytes, per-key RocksDB I/O/data copies, commit counts and exact partition queue wait are unmeasured.

JFR over the profiled offer/drain interval yielded 778 execution samples, including 327 Streams-task, 324 broker and 75 driver samples. Task leaf stacks included Jackson (70), Kafka (64) and method-handle linkage (46). Allocation sample weights included task byte arrays (99.8 MB), hash nodes (48.1 MB) and strings (32.8 MB). The process allocated 778 MB during the profiled harness measurement, with 274 ms reported GC. The separate JFR filter recorded embedded-broker monitor, file and client socket stalls. These are summed durations across threads and include pre/post measurement activity within the filter. They do not imply a specific wall-clock contribution. Unprofiled L1 measured 722 MB process allocation and 227 ms GC. The confirmed critical path is before numerical valuation. Jackson work, durable topic/fan-out amplification and commit/queue latency are supported contributors. RocksDB waits, OS pressure and broker transaction share need controlled isolation before estimating savings.

### Numerical, transport and projection results

One warmed single-thread Java run measured 8.04M prepared BSM/Black-76 prices/s, 2.42M price-plus-eight-Greek evaluations/s, 640k Brent inversions/s and 275k three-inversion groups/s. IV iterations at p50/p95/max were 6/14/18. Per-operation allocation was 0.02/248/344/1,032 bytes in the same order, with batched latency measured separately from individual request latency. A later wall-clock run on the shared host measured 0.69M/0.12M/410k/206k for the same workloads, with markedly higher upper tails. The 128-result combined-shock attribution groups in that run measured 1.39M individual results/s and 298 µs group p99. A 60-bar realized-volatility window measured 5,489/s and 577 µs p99. Surfaces measured 7,437/s at 10 strikes and 2,293/s at 100 strikes, with p99 922 µs and 1,139 µs, excluding inversion. Concurrent chain and individual-contract throughput, the separate parity and scenario fan-out paths, and solver function evaluations remain separate measurement gates.

The matched scalar price probes use fixed inputs, 12,000 warmup groups, 8,000 measured groups, three rotated process orders, and 534 reference cases from the independent Batch 2 Decimal oracle. Median prepared throughput at batch 512 was 9.12M Java, 19.07M Rust and 15.85M C++ prices/s. Batch p99 varied across repetitions at 287–363 µs Java, 96–148 µs Rust and 166–199 µs C++. Both native probes used the scalar host math library. Maximum absolute pricing errors were 5.57e−12, 4.83e−12 and 4.83e−12 INR/unit in the same order. All passed the exploratory ordinary-price and status comparison. At almost coincident coordinates, one or more native prices rounded a nonzero tail to zero (maximum relative error 100%, near-zero absolute error about 3.5e−16). The production Java narrow-width path preserved it. The observed cancellation is a precision regression against the stable production algorithm. Native selection requires the same stable boundary algorithm, full model/status equivalence and a measured end-to-end advantage including data exchange. Native measurements cover scalar single-thread pricing only.

A fixed-layout little-endian codec and Jackson round-tripped the same synthetic instrument, coordinate, clocks and bid/ask. It used 69 versus 208.7 bytes per event and allocated 192 versus 2,038 thread bytes/event. Measured warm run rate ranges were 0.44–7.50M and 48–59k round trips/s respectively. Large within-process variance precludes an end-to-end speedup estimate. The binary probe checks version and length. It omits full schema evolution, provenance and optional fields. Measure internal representations against exact production observations before changing contracts.

Scalar Java 21 FFM downcalls into both compiled libraries exercised reviewed scalar arguments and verified the ATM result against an independent value. In two passes on a small near-ATM batch, Rust reached 8.17–16.39M calls/s and C++ 12.42–16.72M/s. Batch p99 for 64 calls was 5.5–73.5 µs and 5.4–22.1 µs respectively. These timings include the scalar call and kernel on a different fixture from the CLI experiments. They do not isolate the crossing cost or measure production packing, variable queueing, buffer copies or error translation.

On disposable PostgreSQL 16.16 with synchronous commit and fsync on, 1,200 chain materializations at one row per transaction measured 59.5 and 129.6 commits/s across repeats (p99 37.07 and 28.06 ms). An ordered group of eight measured 263.9 rows/s and 33.0 commits/s, with p50/p99 of 28.83/63.39 ms per transaction. WAL advanced 2,354,696 bytes in the one-row run (1,962 B/chain) and 2,312,920 in the grouped trial (1,927 B/chain). The probe calls the same materializer repeatedly within a JDBC transaction. It includes latest/index writes and asserts immutable counts and latest identity. It does not test multi-row SQL statements or forecast projector lag. Match child cardinalities, mixed reads, prefix lag, pool pressure, concurrency and replay before recommending a batch size.

### Workloads and qualification

The [W01–W05 fixtures](#pre-102a-qualification-workload) distinguish configured and synthetic coverage. This phase exercised the hot-spot fan-out component of W03, W04 correction/recovery at regression scale, and projection/valuation separately. G3 supplies integrated NIFTY/BANKNIFTY correctness evidence. A warmed populated W01 cut-to-SQL benchmark, wider expiry/strike distribution, paced corrections and parallel pinned historical read remain unqualified. Actual broker frames, external timestamps and request rates require authorized upstream measurements. Synthetic source/s does not imply a broker claim.

For each test tier record 1,000/5,000/10,000/25,000/50,000/100,000 source records/s (0.06M/0.3M/0.6M/1.5M/3M/6M per minute) and independent broker, internal, disposition, numerical, output and SQL denominators. Warm for five minutes, then require 30 minutes of sustained reconciled eligible work with stable memory, no positive backlog trend at the offered rate and controlled drain and recovery. Compare each declared resource envelope. Instrument independent stage latency, CPU/alloc, read/write counts, commit age, per-partition backlog, unique source completion and pause-to-restore distributions. Broker, source and SQL bytes are separate counters.

Initial p99 engineering objectives are <1 ms decode and state processing, microsecond-level individual price/Greek and IV calculation, <5 ms active contract computation, <20 ms bounded chain computation, and <50 ms source offer to last mandatory read-committed analytical result. The first two use worker entry-to-exit, the next two exclude transport but include work queued at that worker, and the final objective includes routing, capture, scheduling and Kafka commit. Record actual cohort, policy and durability. The live path uses multiple durable hops with a configured 50 ms commit cadence. The measured ingress visibility alone already exceeds the proposed 50 ms budget. Track scheduling/commit and calculation separately, and only approve a revised end-to-end latency objective after component and full-path experiments. Budget SQL commit-to-prefix separately, with the same accepted source and output identities.

| Deployment profile | Experiment and limiting resource |
| --- | --- |
| Local | Share the measured 10-core/16 GiB workstation. Use private namespaces and bounded trials. Keep adequate free RAM for broker, RocksDB, PostgreSQL and Windows; report pressure. L1 unqualified. |
| Dedicated single node | Trial 16 physical cores, 64 GiB RAM and local NVMe. Separate broker/projector process counters. Sweep partitions and two to eight task threads while measuring skew, estimated retained bytes by store, broker disk and per-commit visibility. These are test allocations, with no modeled rate asserted. |
| Multiple workers | Fix broker replication and SQL profile; compare one, two and four equal workers on the same non-hot-key distribution. Measure fast and slow partition, state working-set replication, rebalance/restore and parent-child backlog with the same input log. Shared underlyings may cap speedup. |
| Distributed | Separate broker, workers and projection resources, with isolated pinned historical reader budgets and restored-state acceptance. Size from the limiting stage at measured utilization. Prove checkpoint retention, traffic and recovery behavior before deciding hardware count/cost. |

For a representative workload, provision a stage from measured service demand and skew. At arrival rate R and average k mandatory stage records/source, budget R × k stage records/s and byte rate R × k × mean payload, multiplied by actual replication and measured network resend. Reserve enough partition capacity for the hottest key, budget state on observed retained entries plus write amplification, and use measured WAL/row × projected rows/s. For scale illustration, at 1,000/s the measured 2,115 progress bytes/source alone imply about 2.12 MB/s of value payload before replication and Kafka framing. At 100,000/s that is about 211.5 MB/s on the same synthetic fan-out, so byte amplification matters even if computation scales. These are conditional estimates and exclude future coalescing and workload mix changes. Scale only after testing CPU, memory, storage and failure headroom.

[Reproduction commands](TESTING_STRATEGY.md#102a-benchmark-reproduction) · [Candidate decision](TECHNOLOGY_DECISIONS.md#102a-architecture-decision)

## Pre-10.2A qualification workload

The G3 embedded-Kafka regression smoke submitted 2,000 records at 1,000.1 source records/s and measured 487.4 committed shard dispositions/s, about 243.7 source equivalents/s for the fixed two-route fixture. The run measured 6.14 s p99 and 1,516 outside-history dispositions. Benchmark conditions varied from F2. This measures short-burst ingress and does not establish sustained rate or end-to-end analytical throughput.

This workload is a handoff for measurement once the [mandatory correctness gaps](../quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md#mandatory-remediation-and-disposition) close. The current authority stays private. The scope includes ordinary input, automatic chain scheduling, retained corrections, cross-expiry reads and projection. The F2 2,000-source burst offered **997.0 source records/s**, committed **296.2 shard dispositions/s** and measured **11.38 s p99** ingress visibility. Two routes per input make the rate roughly 148 source equivalents/s in that controlled test only. 1,880 dispositions were outside bounded quote history. The fixture did not measure full analytical completion or sustained eligible workload. See the [F2 closure](../11-roadmap/EXECUTION_TRACKER.md#f2-closure) and `ShadowLoadTest`.

MBDC's adaptive configuration covers NIFTY and BANKNIFTY, benchmark aliases including India VIX, at most three option expiries and two futures expiries per underlying, 48 options per underlying and a 150-instrument total selection ceiling. Manifest, token budget and actual available strikes can reduce that coverage. Measure observed feed distributions from an authorized sanitized trace or publish deterministic fixture frequencies until such data is available. These are test cohorts, without subscription changes.

| Workload | Inputs and inclusion | Required output and pressure measurement |
| --- | --- | --- |
| W01 current core | Two spot indices, VIX context where distinct, four futures, two option expiries per underlying, 12 eligible CE/PE pairs across those expiries per underlying. Include additional configured options up to 48 legs per underlying to cover current cap. Use scope-defined complete fixtures and measured burst/skew. | Source-to-journal and source-prefix; CE and PE contracts, chain PCR, valuations and eligible IV and Greek outputs; projection of both parent and children. |
| W02 wider scope | Three maturities where evidenced, three option expiries, two underlyings. Sweep configured 48 and synthetic 84/128 instrument reference cohorts separately. Wider strike slices are explicit synthetic manifests. | Distribution by route/expiry, subset completeness, lease renewals, calculation cost per contract and fan-out on shared inputs. |
| W03 clustered live | Controlled base mix 75% option changes, 10% underlying, 10% futures, 5% candle/context records. Follow steady load with blocks of option quote bursts and a hot underlying/futures trigger case. Quantify skew, dropped/rejected inputs, coalescing and queue depth. | Individual option refresh and affected chain recomputation, broker-to-source conversion, source-prefix proof and unaffected-scope checks. Preserve contract writes for accepted revisions. |
| W04 correction and recovery | Repeat ordinary mix with valid/stale/duplicate candle correction, managed rate correction, missing predecessor and fail-closed withdrawal, task reassignment, restart and bounded projection lag. Freeze evidence boundaries; declare correction frequency separately from quote mix. | Time to fence current eligibility; time to successor and SQL visibility; committed state and restored offsets; no incorrect reactivation or invented replacement. Include exact-cut two- and three-expiry constituent effects. |
| W05 historical/live contention | Run W01/W04 with separately budgeted bounded pinned replay or an equivalent deterministic archive reader stress driver. Actual Prompt 11 bulk processing remains deferred. | Measure live latency and lag, queue and CPU/disk isolation, backfill rate, replay revisions and a resource ceiling where live authority remains correct. |

| Counter | Definition and observation point |
| --- | --- |
| Broker messages/s | Provider frames/callbacks received, including multi-packet frames. Count control/reconnect traffic separately. |
| Normalized source records/s | Committed Kafka ingress records after decoding/normalization. Report ticks, candles, corrections and reference events separately. Primary ladder denominator. |
| Kafka internal records/s | Journal, routing/repartition, context, work and changelogs by topic and bytes. Keep retries visible. |
| Shard dispositions/s | Committed terminal route outcomes. Split accepted, evicted, stale and outside history. |
| Completed source records/s | Distinct ingress coordinates with all expected dispositions and required source-prefix progress. Report correlated mandatory analytical work separately. |
| Financial calculations/s | Counts by kernel and valuation/leg. Record IV solver evaluations/iterations, chain runs, attribution repricings, realized windows and expiry assembly separately. |
| Analytical output records/s | Read-committed chain, contract, volatility, withdrawal and lifecycle records, by family. Report eligible fraction and semantic reconciliations. |
| SQL projection rate | Immutable rows and transactions/s, committed batch sizes, current-view freshness and observed-prefix lag. |

Qualification ladder uses **1,000, 5,000, 10,000, 25,000, 50,000 and 100,000 normalized source records/s**. For the initial sustained floor, propose a five-minute warm-up and 30-minute steady window plus bounded drain and controlled recovery, repeated for W01, W03 and W04. Record versions, seed, available/eligible counts, offered and completed rates, backlog slopes, exact offsets, visibility p50/p95/p99, correction-to-fence time, elapsed drain and recovery. Qualification requires reaching the offered floor at steady-state completion, no growing backlog or unaccounted work, reproducible eligible results, bounded resource use, and documented latency/recovery budgets agreed before the formal run. Existing per-leg freshness constraints remain separate from the benchmark latency budgets. Upper tiers are comparative targets gated by cost and resource headroom. “Millions of calculations/minute” means measured kernel/valuation throughput with a stated mix and concurrency, independent of source throughput.

Observed local host inventory during the audit was 10 physical cores, 12 logical processors, 15.7 GiB RAM and 138.2 GiB free on the workspace volume. Capture actual service/container CPU and RAM allocation, JVM heap and GC, RocksDB working set/changelog retention, disk read/write and WAL throughput, database indexes/write amplification, Kafka partition balance, network bytes and serialization allocations. Compare isolated kernel, Kafka paths and full application runs on equivalent evidence. The current coordinator limits include 16 concurrent cuts per owner, 32 retained replacements and 256 KiB per frozen replay capture, so budget exhaustion and withheld replacements are workload outcomes to measure. Profile the existing deployment before any technology decision.

## Prompt 10.1-R2B smoke

Two isolated 2,000-record ingress runs each offered about 1,000 source inputs/s. They completed 465.1 and 514.6 input equivalents/s at two dispositions per input, with 2.47 and 1.80 seconds p99 and a drain after offered load stopped. The managed reference fixture separately exercises the durable scheduling, withdrawal retry and Kafka admission path at correctness-test scale. These runs do not establish sustained calculation or reference refresh capacity.

## Prompt 10.1-R2A ingress smoke

`mvn -o -Dtest=ShadowLoadTest -Dqfae.shadow.load-test=true test` ran sequentially against the starting revision and R2A checkout on the same Windows host while the MBDC regression was active. The test submitted 2,000 synthetic inputs, each routed to two shards. This fixture excludes analytical calculation and SQL projection. Both runs drained all expected dispositions. Run-to-run contention prevents attribution of the difference to the correction implementation.

| Measurement | Starting revision | R2A |
| --- | ---: | ---: |
| Submitted input/s | 994.7 | 998.8 |
| Completed input equivalents/s | 286.5 | 321.5 |
| Visibility p50 / p95 / p99 / p99.9 (ms) | 4,512 / 5,237 / 5,275 / 5,312 | 4,020 / 4,581 / 4,703 / 4,734 |
| Outstanding shard dispositions at last submission | 3,988 | 3,925 |
| Drain after last submission (ms) | 4,970 | 4,219 |
| Process CPU / GC (ms) | 38,031 / 117 | 37,610 / 126 |
| Allocated bytes | 674,602,064 | 673,167,576 |

The sustained 1,000-input/s gate remains unqualified. Targeted correction tests confirm bounded window fan-out; this run supplies no sustained correction-load measurement.

## Prompt 10 qualification evidence

The matched fixture used Java 21.0.9 on Windows (Core i7-1355U), one isolated in-process KRaft broker, two Streams threads, and one source partition carrying 2,000 synthetic spot records. Each source record fans out to two shards. Completed input equivalents are committed shard dispositions divided by two for this specific fixture. Both runs verify individual source offsets and disposition counts. A disposition includes a record explicitly outside bounded quote history. This fixture excludes chain computation, contract output and SQL projection. The pinned MBDC selection code defaults to NIFTY and BANKNIFTY, ten baseline strike wings and a 150 selected-subscription budget. Those defaults do not attest a deployed subscription universe or provider throughput.

| Metric | Rename baseline | Fan-out encoding reuse |
| --- | ---: | ---: |
| Offered ticks/s | 1,000.0 | 999.0 |
| Committed shard dispositions/s | 663.2 | 783.0 |
| Completed input equivalents/s | 331.6 | 391.5 |
| Submit-to-visible p50 / p95 (ms) | 3,347.01 / 4,324.09 | 2,614.26 / 3,213.75 |
| Submit-to-visible p99 / p99.9 / max (ms) | 4,397.55 / 4,430.02 / 4,435.17 | 3,266.53 / 3,287.25 / 3,290.53 |
| Outstanding dispositions at the last submission | 3,751 | 3,280 |
| Drain time (ms) | 4,031.18 | 3,106.60 |
| Process CPU (ms) | 37,750 | 29,765 |
| Process allocated bytes | 702,623,504 | 677,477,904 |
| Aggregate JVM GC time (ms) | 144 | 103 |

JFR `profile` recordings cover the combined isolated test runs. Of 218 baseline Streams-thread execution samples, 55 had the send frame, 49 the encoder, 25 the decoder and 23 the route frame. Of 133 optimized samples, 29 had the send frame, 36 the encoder, 20 the decoder and eight the route frame. Inclusive counts overlap. The main identifiable removable cost was encoding the same `Routed` payload once per shard. The task now encodes once and retains the original route keys, context version, processor coordinate and Kafka sends. The new `qfae.shadow.route.encode` timer reports counts and time by stage. The assertion verifies one context serialization for each unique fixture input.

JFR also sampled producer and transaction-client work. These samples do not isolate broker commit duration, RocksDB write amplification, disk, network or a dominant end-to-end cost. Retain Java 21 and Kafka Streams for this increment. Native arithmetic and alternate stream engines have no matched workload evidence here. The unchanged numerical oracles cover financial behavior; this burst does not qualify the analytical worker, SQL projection, or the sustainable 1,000-record/s target.

The 5,000/s offered-rate attempt submitted 6,000 records at 4,270.7/s, with 449.1 shard dispositions/s (224.6 input equivalents/s), 25,208.03 ms p99 and zero unexpected dispositions. All 12,000 dispositions were outstanding at the last submission. Drain took 25,317.70 ms. It verified 6,000 route encodes. The load generator itself reached less than 5,000/s and the service accumulated backlog, so L2 failed qualification. Higher tiers and multi-instance scaling were not tested.

The PostgreSQL 16 disposable loopback fixture measured 1,200 single-row projection transactions on one JDBC connection after 64 warm-up writes. It confirmed 118.6 commits/s with p50/p95/p99/p99.9/max of 6.959/16.667/21.655/27.817/29.752 ms. WAL insert position advanced 1,848,472 bytes during the measurement. It verifies immutable row count and latest projection and excludes Kafka consumption, connection-pool concurrency and backpressure. Enable `qfae.chain.projection-benchmark-count=1200` when running `ShadowChainProjectionPostgresTest` against the approved disposable loopback test database.

The longer L1 trial submitted 12,000 records at 999.0/s. It completed 382.3 shard dispositions/s (191.2 input equivalents/s) with 50,368.44 ms p99 and no unexpected dispositions. At the last submission 22,360 dispositions were outstanding. The 50,770.75 ms drain confirms that the matched short-burst improvement falls short of the sustained target. No sustainable end-to-end capacity has been qualified.

Reproduce the matched fixture with `mvn -o -Dqfae.shadow.kafka-test=true -Dqfae.shadow.load-test=true "-DargLine=-XX:StartFlightRecording=filename=qfae-profile.jfr,settings=profile,dumponexit=true" verify`. Use `jfr print --json --stack-depth 45 --events jdk.ExecutionSample,jdk.ObjectAllocationSample qfae-profile.jfr` and filter Streams-thread samples. Optional load parameters are `qfae.shadow.load-rate` and `qfae.shadow.load-count`. Keep JFR files outside publication.

## Prompt 9 controlled comparison

The isolated KRaft fixture used Java 21.0.9 on Windows with 2,000 synthetic ticks, one source partition and fan-out to two shards. It verifies committed counts and measures visibility from submit to the last shard disposition. It does not exercise analytical workers or SQL projections under load.

| Metric | Starting revision | Prompt 9 run |
| --- | ---: | ---: |
| Submitted source ticks/s | 999.5 | 999.9 |
| Committed shard dispositions/s | 486.2 | 1,054.1 |
| Completed tick equivalents/s | 243.1 | 527.1 |
| p50 / p95 visibility (ms) | 6,094.13 / 6,619.22 | 1,717.34 / 1,921.73 |
| p99 / p99.9 visibility (ms) | 6,731.93 / 6,754.82 | 1,972.29 / 1,994.78 |
| Maximum visibility (ms) | 6,759.40 | 2,000.66 |
| Process CPU (ms) | 34,234 | 22,828 |
| Dispositions outside bounded quote history | 1,088 | 806 |

A preceding post-change run reported 497.2 shard dispositions/s and 5,945.65 ms p99. The range of observed results precludes attributing the full change to a single optimization. The instrumented run found one cold context read (0.05 ms) and 2,000 source decodes (205.56 µs mean). There were 996 committed shard dispositions at the last submission, leaving 3,004 outstanding. Drain took 1,794.48 ms. Process allocation was 702,885,520 bytes and GC was 72 ms during the measurement. Process counters include the private broker and test client. The baseline was uninstrumented for these counters.

Task-local context reuse removes a repeated persistent previous-quote read from the hot path. Reverse quote selection avoids deserializing older rows after finding the newest eligible cut input. Worker and projection timers support separate stage measurement. These runs establish neither a dominant CPU bottleneck nor a language or native-code limitation. Sustained throughput, stage-level CPU attribution, analytical publication and SQL-projection throughput remain open.

A higher-load run used 6,000 ticks at 1,498.0 submitted/s, with 1,110.8 committed shard dispositions/s (555.4 completed tick equivalents/s) and no unexpected dispositions. Visibility p50/p95/p99/p99.9 was 5,751.62/6,927.93/7,018.71/7,080.92 ms, with a 7,081.01 ms maximum. There were 1,187 dispositions by the last submission, leaving 10,813 outstanding. Drain took 6,797.92 ms. The run recorded 58,781 process CPU ms, 1,890,653,592 allocated bytes, 230 ms of GC and 5,880 dispositions outside bounded quote history. This larger burst also fell below sustained arrival capacity.

The final combined verification repeated the 2,000-tick fixture at 995.5 submitted ticks/s, 912.4 committed shard dispositions/s and 2,507.69 ms p99 visibility. The run recorded 878 dispositions at the last submission and 2,374.84 ms of drain time. The sustained 1,000 source records/s gate remains unmet.

## Batch 4 milestone measurement

The legacy isolated two-shard fan-out workload submitted 2,000 synthetic ticks at 1,000.4/s. All 4,000 shard dispositions committed at 796.3/s, equivalent to 398.2 completed input ticks/s with fan-out two. Visibility p50/p95/p99/p99.9 was 2.77/3.03/3.11/3.13 seconds. The run used 26.25 process CPU seconds and counted 1,202 dispositions outside the bounded quote history. Backlog developed. The fixture measures ingestion and routing and does not exercise the new cut worker or V7 projection under load. New-path allocation, throughput, queue behavior under load, stage bottlenecks and production capacity remain unmeasured.

## Adversarial review measurements

The combined opt-in Maven run used Java 21.0.9 HotSpot on Windows and an Intel i7-1355U. It used the existing warmups and workloads described below. Prepared price, combined price and Greeks, and IV had 9.76M, 2.90M, and 620k operations/s respectively. Single-IV group p50/p99 was 204/371 µs over 128 inversions. Thread allocation was 0.02, 248.02 and 344.06 bytes/op respectively. The previous release reported 640k IV/s and 304.06 bytes/op. These single-run figures do not establish a throughput trend.

| Workload | Operations/s | p50 / p95 / p99 / p99.9 (µs) | Bytes/op |
| --- | ---: | ---: | ---: |
| 60-bar completed window | 5,526 | 162 / 321 / 809 / 2,558 | 20,536 |
| 10-strike surface | 14,572 | 45 / 66 / 217 / 754 | 16,182 |
| 100-strike surface | 2,394 | 390 / 742 / 1,548 / 9,000 | 158,368 |

The 60-bar and 100-strike fixtures measured lower throughput and more allocation than the Prompt 7 figures below. The new checks retain additional revision and solver lineage. Isolated reruns varied, so the measurements do not identify the cause or magnitude of a sustained service regression.

The final isolated Kafka fixture submitted 2,000 ticks at 999.6/s. It committed all 4,000 shard dispositions at 759.4/s, including 1,742 outside bounded quote history. Visibility p50/p95/p99 was 2.96/3.37/3.42 s. A preceding successful fixture at 993.5 submitted ticks/s measured 114.6 dispositions/s and 33.11 s p99. Each tick fans out to two shards, and completed observation throughput is half the disposition rate. Neither run sustained the arrival rate. Stage-level CPU attribution, production throughput, broker interruption, and the full latency targets remain unverified.

## Prompt 7 bounded calculation harness

Run `mvn -o -Dtest=PointInTimeVolatilityTest,PointInTimeSurfaceTest -Dqfae.batch3.benchmark=true test`. The harness warms each of three workloads for 1,500 calls, samples 2,000 calls on one HotSpot thread and measures thread allocation. The realized test includes slot indexing and revision selection for 60 completed bars. The surface tests construct and diagnose slices at 10 and 100 strikes from precomputed quote valuations. They exclude IV inversion and downstream scheduling.

The shadow load counts every committed shard disposition. Source-UUID repartitioning can send an older quote behind newer updates for the same instrument. The test now quantifies quotes outside the retained window separately. Sustained arrival and tail-latency service gates remain open.

Final Windows Java 21.0.9 fixture on the i7-1355U host:

| Workload | Operations/s | p50 / p95 / p99 / p99.9 (µs) | Bytes/operation |
| --- | ---: | --- | ---: |
| 60-bar completed window | 9,668 | 103 / 145 / 367 / 1,368 | 19,960 |
| 10-strike surface | 11,858 | 73 / 139 / 415 / 868 | 15,868 |
| 100-strike surface | 2,656 | 270 / 618 / 1,287 / 9,526 | 150,687 |

The final isolated shadow run submitted 995 observations/s and committed all 4,000 shard dispositions for 2,000 journal records. It drained at 391 shard dispositions/s, with 1,810 outside the bounded quote history and p99 visibility of 8.72 s. The prior Batch 2 fixture measured 372 shard dispositions/s and 8.78 s p99 before separate reporting of outside-history observations. These short runs establish correctness for the observed dispositions and give no sustained capacity or stable performance improvement claim. Correction-specific cost, per-stage bottleneck attribution, GC, heap and disk profiles remain unmeasured.

## Batch 2 local numerical benchmark

Run `mvn -o -Dtest=EuropeanKernelLoadTest -Dqfae.batch2.benchmark=true test`. Java 21.0.9 HotSpot on Windows, Intel i7-1355U, one measured thread, default Surefire JVM settings. The mixed set contains 512 prepared call/put BSM and Black-76 inputs, varied strikes and vols, and ordinary and intraday maturities. Each workload uses 600 warm-up groups and 600 timed groups. Allocation is measured with the JVM thread counter. Timings cover groups and include nested model work. The three-IV workload counts one group of three inversions as one operation.

| Workload | Ops/s | Group size | Group p50/p99 microseconds | Allocated bytes/op |
| --- | ---: | ---: | ---: | ---: |
| Prepared price | 3,387,326 | 512 | 127.60 / 472.90 | 0.02 |
| Price and eight Greeks | 2,338,029 | 512 | 214.30 / 354.40 | 248.02 |
| Single IV inversion | 640,318 | 128 | 167.30 / 401.30 | 304.06 |
| Three IV trials | 182,527 | 128 | 604.60 / 1891.60 | 912.06 |

IV iterations p50/p95/max were 6/14/18. Thread CPU times were 78.1, 125.0, 93.8 and 359.4 ms in table order. These are isolated workload measurements from the final run, with a pooled pricing distribution and a mixed JIT warm-up profile. A before/after comparison, JMH forks, GC, heap and single-request p99 remain unmeasured. These rates exclude live shard state, quote selection and transport. Service capacity and the 1–60 million/minute scenarios retain independent acceptance gates.

## Prompt 5.1 load evidence

Each isolated run sent 2,000 synthetic spot inputs through one hot source partition with two shard targets, two Streams threads and a single local Kafka 3.7.1 broker. Counts from the read-committed verifier were 2,000 journal records and 4,000 shard updates per run with zero unexpected dispositions. Rates for completed observations divide the drain-inclusive shard rate by two.

| Requested ingress/s | Actual submitted/s | Shard updates/s | Fully fanned-out observations/s | p50 / p95 / p99 / p99.9 / max visibility (s) | JVM CPU seconds including broker |
| ---: | ---: | ---: | ---: | --- | ---: |
| 1,000 | 1,000 | 647 | 323 | 4.02 / 4.11 / 4.15 / 4.19 / 4.19 | 36.9 |
| 5,000 | 4,715 | 563 | 281 | 5.91 / 6.56 / 6.72 / 6.72 / 6.72 | 38.3 |
| 10,000 | 9,510 | 271 | 136 | 10.34 / 14.34 / 14.54 / 14.54 / 14.54 | 80.7 |
| 25,000 | 11,292 | 244 | 122 | 13.86 / 16.07 / 16.21 / 16.21 / 16.21 | 91.8 |

End-to-end latency runs from producer submission to committed shard progress on both partitions and includes queueing, Kafka transactions and the verifier's poll. These are short bursts, with sources averaging 841 bytes and journal records averaging 1,613 bytes. The run did not achieve the requested 25,000/s submission rate. All runs built backlog and failed the sustained-arrival gate. Live deployment sizing, consumer lag time series, transaction-only overhead, memory, disk and restore-time distributions remain unmeasured. Each run also verified that an expired committed source position causes a failed restart with the offset intact.

The final combined regression repeated the 1,000/s case at 999.7 submissions/s and 351.7 shard updates/s, or about 176 fully fanned-out observations/s. Its p99 was 9.38 s. The difference between the two short runs is evidence of variability in the local fixture.

## Batch 1 resource envelope and evidence

**IMPLEMENTED.** Default one thread (maximum eight), 250 records per poll, 50 ms Kafka commit interval, 32 quotes per shard-local instrument (maximum 64), one-hour source-ID retention (configurable), and seven-day candle-version state eligibility. Manifest limits are 8 MiB, 10,000 bindings, 1,024 sessions, 2,048 placements, 64 context targets per underlying and 20,000 conservatively counted shard-state keys. Upstream declarations are 16/8/8/8/4 partitions for ticks/1m/5m/15m/corrections. Deployments must verify actual values.

**ESTIMATE.** Compute the provisioned data-topic cap as the sum of `retention.bytes × replica count` across all topic partitions. Runtime startup defaults to a 4 GiB cap for the five shadow data topics. Kafka segment overshoot, internal changelogs, S1 areas and local RocksDB have separate budgets. Journal growth begins at ingress rate × serialized journal bytes × retention seconds. Context growth also multiplies by actual configured fan-out. A proposed 48-hour window is workload-dependent. Observe the disk and retention horizon against worst lag ahead of activation.

**MEASURED, isolated fixture.** On Windows and Java 21.0.9 with an Intel i7-1355U (10 cores, 12 logical processors, 15.7 GiB RAM), the opt-in runtime used one embedded Kafka 3.7.1 broker at RF1 and two Streams threads to handle 2,000 synthetic spot observations on one hot input partition with fan-out to two shard partitions. Submission was 999 events/s. All 2,000 journal and 4,000 shard-progress records arrived with zero unexpected dispositions. The drain-inclusive shard-progress rate was 357/s, equivalent to about 178 fully fanned-out observations/s. The mean wire sizes were 841 bytes for the source and 1,613 for the journal. Submission to read-committed visibility on both shards measured p50 8.61 s, p95 9.06 s, p99 9.22 s, p99.9 9.23 s and max 9.24 s. Aggregate JVM CPU time including broker was 69.8 s. The workload drained with backlog and fell short of sustained processing at the arrival rate.

The first trial exposed full-quote-history serialization on every update. The revised owner writes one bounded per-observation row and evicts the oldest row when necessary. The measurements above use the revised storage layout. Test warm-up and broker/processor resource sharing limit cross-run comparisons. [Load test](../../src/test/java/com/qfae/ingestion/shadow/ShadowLoadTest.java)

**NOT VERIFIED.** Sustained capacity, larger bursts, pure processor latency, heap/off-heap/disk growth, broker transaction overhead, changelog amplification, restore distributions and shared broker overhead remain open. Run the benchmark independently before choosing buffer, retention or scale settings. No financial kernel runs in this workload.

All capacity numbers in this document are planning estimates and acceptance targets. No workload benchmark was executed during Prompt 4. Existing reported tests/live traces are insufficient for a throughput SLA. [Prior evidence](../archive/SERVICE-2-IMPLEMENTATION-STATUS.md) · [HLD profiles](HIGH_LEVEL_DESIGN.md#deployment-evolution)

## Workload equations

Count ingress broker events `E`, state accepts `U`, evaluated contracts `V`, solver calls `I`, Greek vectors `G`, output events `O`, persisted rows `P`. Count each vector and solver as one operation and count solver internal evaluations separately. Model across multiple hot underlyings. Illustrative assumptions:

- 90% of ingress events update state, 40% are option changes and 50% of those admit local pricing work. Add 2,000/s bounded context-triggered evaluations across active underlyings. `U=.9E; V=.2E+2000; I=.5V; G=V; O=.1V; P=.5O`. Distinct instruments depend on subscription sets and repeated updates; report separately. Bid/ask/mid all-side publication can multiply solver work by three for that cohort.
- CPU service demand assumptions, per event/result: 8µs ingest/routing/state, 3µs shared model pricing, 24µs per IV solve (includes iterative evaluation), 2µs Greek vector incremental, 10µs output encode and admission. `CPU=(8E+3V+24I+2G+10O)/1e6/.65` cores at 65% planned utilization. This simplified compute envelope excludes broker/storage/GC/coordination and surfaces; use those as separately allocated server resources. If measured processing cost triples, compute-core estimate triples. Add profiler measurements for JIT, cache eviction, lock waits and alloc/GC.
- Example record sizes before compression: S1 source 600 B, S2 observation 450 B, combined routed/changelog 300 B per E (optimistic average to validate), compact output 1,200 B. Byte/s baseline `600E+450E+300E+1200O`; this sums one stream copy per path. Add read consumers, replication, context/control fan-out, checkpoint traffic, index/headers and lag replay. Storage uses S2 writes only, `(.75E+1.2O)×22,500/10^6` decimal GB at nominal 375-minute accounting session and RF1 pre-compression. Calendar actual minutes can exceed this example. With RF3 and compression ratio .5, multiply by 1.5 for replicas before headers/indexes. No own new table takes that volume automatically.

| E/s | V/s | I/s | G/s | V+I+G | O/s | Illustrative cores | Path MB/s | S2 log gross GB/session |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 2,200 | 1,100 | 2,200 | 5,500 | 220 | 0.07 | 1.61 | 22.8 |
| 5,000 | 3,000 | 1,500 | 3,000 | 7,500 | 300 | 0.14 | 7.11 | 92.5 |
| 10,000 | 4,000 | 2,000 | 4,000 | 10,000 | 400 | 0.23 | 13.98 | 179.6 |
| 25,000 | 7,000 | 3,500 | 7,000 | 17,500 | 700 | 0.50 | 34.59 | 440.8 |
| 50,000 | 12,000 | 6,000 | 12,000 | 30,000 | 1,200 | 0.95 | 68.94 | 876.1 |
| 100,000 | 22,000 | 11,000 | 22,000 | 55,000 | 2,200 | 1.84 | 137.64 | 1746.9 |

At 5k ingress, `4500` accepted state updates and `150` query rows/sec at the chosen sampling policy. At 400 B/row, 150×22,500×400=1.35 GB/session of payload before row/index/WAL overhead. Using 1.5–3× for hot storage yields ~2–4 GB/session; measure WAL and compression separately. For 750 sessions, a 150-row/s historical analytical cohort is ~2.53B rows. At 80–200 compressed B/row, ~203–506 GB and ~1,510–3,770 files of 128 MiB if well packed, before metadata and small-file loss. This intentionally high all-session example motivates explicit cohorts/timeframes/output policies. Halving sampling frequency roughly halves projected storage. Count by expiry/asset scope and data completeness. Redis cache estimate 5k instruments × 4 families × 2 KiB ≈39 MiB payload plus overhead/replication; cap initially ~128 MiB in A, benchmark key/value actuals.

### Compute-only pressure bands

Compare a hypothetical mix of 1 price + 1 vector + 1 IV per group (29µs) and the separate worst case all-IV (24µs each). Do not infer ingress capacity from this table. Effective compute cores at 65%, excluding infrastructure.

| Calculations/min | Per sec | Cores, mixed | Cores, IV-only |
| ---: | ---: | ---: | ---: |
| 1,000,000 | 16,667 | .25 | .62 |
| 5,000,000 | 83,333 | 1.24 | 3.08 |
| 10,000,000 | 166,667 | 2.48 | 6.15 |
| 30,000,000 | 500,000 | 7.44 | 18.46 |
| 60,000,000 | 1,000,000 | 14.87 | 36.92 |

1k and 5k ingress are initial pilot/load gates, not measured subscription rates. Verify live recordings and peak cohorts first. 10k and 25k are burst/regression scenarios; 50k/100k are stretch and accelerated replay research, not initial production promises. Preserve prior 16.7k/50k event/s targets as future acceptance scenarios separate from analytical operations. The older reported partial runs do not establish these loads on the frozen commit.

## Fan-out, partitions and recovery

Let two active underlyings each have N contracts distributed across expiries and the same effective spot update rate f. Naive pricing and Greek vectors each cost `2Nf`; IV also costs this much under a full inverse-reprice policy. At 29µs per triple, 100k triples/s cost ~4.46 planned compute cores and 1M costs ~44.6, before ingress, transfer, state and output. If every option result emits 1,200 B, they respectively require 120 MB/s and 1.2 GB/s of uncompressed publication alone.

| N per underlying | f=10 Hz V,G,I each | f=100 Hz each | f=500 Hz each |
| ---: | ---: | ---: | ---: |
| 100 | 2,000 | 20,000 | 100,000 |
| 500 | 10,000 | 100,000 | 500,000 |
| 1,000 | 20,000 | 200,000 | 1,000,000 |

At N=500/f=100, 100k contracts × 256 B touched per evaluation is 25.6 MB/s optimistic payload traffic (layout, cache misses and copies increase practical memory traffic). Packing many expiries on one underlying owner overloads one task. A two-tier plan dedicates selected chains to 4–16 shards (measure), broadcasts only eligible reference/context deltas per distinct affected shard, and caps each shard's latest budget. Example: 2 × 8 shards × 100 context/s = 1,600 context deliveries/s; at 240 B ≈384 kB/s before replication. Coalesce derived latest slots, initially 100ms for approved cohorts, with independent option-quote triggers and no coalescing of admitted journal facts. 2×500 at 10 eligible slots/sec yields 10k context evaluations/s if all admitted; a global cap of 2k in the planning model therefore requires a rotating priority budget and explicit incomplete/latest coverage. Never publish those rates as full universe coverage. Calculate surface batches independently, serialize commit and result ownership, and promote approximate Taylor paths only after measured error/band and later exact check.

Partition sizing `P ≥ ceil(r × hotSkew / testedPartitionServiceRate)` plus independent broker bytes/sec and requested worker concurrency. Example at 25k ingress, worst hot partition twice average and 4k/s measured capacity assumption ⇒ ≥13 partitions; 16 initial executes median case but must be tested. At 100k ⇒ ≥50 and candidate 64, plus explicit epoch and partition map migration. Measure actual skew by input/topic and stage, max shard service rates, hot expiry+strike distribution and chained context pressure. Because first-stage input partitions are frozen, S2 cannot scale that stage beyond available upstream source partitions by adding downstream partitions.

Memory envelope illustration: 5k live contracts ×64 updates ×256 B ≈82 MB raw snapshots; state index, context, candles, queues, local store caches and heap overhead can multiply this. Budget 2–4 GiB S2 JVM/container in A including off-heap and buffers, and warm state disk separately. Tune after histograms. With replay generation rate λ and catch-up µ, restore-to-current estimate = state bytes/restore throughput + lag records/(µ−λ). Example 1 GB at 100 MB/s ≈10s plus 60k/(8k−5k)=20s, ignoring rebalance/IO/commit detection; if µ≤λ drain never finishes. Disk log plus state-store restore traffic is part of acceptance, and cold prefix loss causes explicit unavailable state. Configure capture retention longer than measured outage/catch-up budget or hold release.

## Latency objectives and measurement design

Targets below apply to Profile B, 16 physical cores/64 GiB/NVMe, 6 live cores, in-region/LAN same-host broker first benchmark, 5k ingress/s, declared mix above, warmed JVM, Kafka end-to-end separate from isolated compute. Measure p50/p95/p99/p99.9/max and backlog for each class, with event-validity and load bucket tags.

| Class / timing boundary | Planning p50 / p95 / p99 / p99.9 | Max/queue policy |
| --- | --- | --- |
| Quote-derived in-memory calculation after alignment | .02/.10/.25/1 ms | Record actual max; actor queue p99 ≤10ms under accepted load |
| BSM/Black-76 kernel | 3/10/25/100 µs | Record tails by input regime and execution mode |
| Complete Greek vector after aligned input | 5/15/40/150 µs | Shared intermediates validated independently |
| IV solve per valid side | 25/100/250/1000 µs | Report iterations, no guessed result on cap/stop, prevalence by regime |
| Cross-instrument snapshot select/validate | .05/.25/1/3 ms | Excludes waiting for new inputs, deadline/missing metrics separate |
| Option-chain cut request to eligible merged result | 50/150/300/750 ms | Absolute 1s cutoff initial; report partial and missing generations |
| Surface job admission through result | 150/500/1000/3000 ms for ≤200 valid IV points | Measured queue+compute; cap jobs/iterations by policy, emit failure |
| S2 source-consumed observation through analytical Kafka commit | 35/85/150/300 ms for eligible contract-local outputs | Record actual max and availability; encompasses stage transactions; report per-stage queue. Initial p99 lag age ≤250ms steady, <5s after planned burst, verify. |
| Committed S2 result through S3 broker consumption/availability | 20/75/200/500 ms pilot objective, independent S3 deployment gate | Measure consumer lag, S3 durable write and serving separately |
| Historical chunk | Measure p50/p95/p99/p99.9/max start through sealed part; p95 planning ≤60s at ≤50k eligible rows on 4 cores | Document skew, overlap and object-store time. Throughput min acceptance based on agreed cohort/time budget. |

Broker→S1 receipt and S1 publish/append→S2 poll measured independently with clock uncertainty and instrument provenance. No S2 control over exchange or network. S2 queue wait, align, serialized state/compute latency, commit, then S3 sink times are recorded separately. Use meaningful load windows and sampling, separate error/timeout populations and record max including rebalance. Do not add individual p99s and claim pipeline p99. Sub-ms pure/in-memory work is a test objective independent of transport/durability. Tune Streams commit p99 vs durable recovery and staged latency, never disable durability invisibly.

## Resource control and experiments

Paused/backpressured source partitions keep polling via framework. Bound queues, task-local dirty state, context fan-out and engine CPU per role. When behind, preserve source observations and required correction work, shed optional refits/refresh latest cadence before dropping outputs. Mark latency/service degradation and exact affected windows. Pool quotas, DB connection limits, object bandwidth, historical concurrency and disk reserve isolate workloads. Shut down cleanly with bounded drain/fencing; a transaction abort rolls work into durable retry. Virtual threads may assist blocking REST/object calls only with semaphores and measured carrier behavior.

JMH kernel cases BSM, Black-76, all Greeks, IV, skew/surface, batch/scenario, with result consumption, representative chain, expiry/volatility tails, valid and nonconvergent cases, multiple forks/warm-ups/alloc stats. JFR for heap, GC, off-heap, lock and flame graphs. Integration workload uses deterministic source fixtures and recorded anonymized/synthetic mix with agreed ground truth. Test 30-minute sustained, 60-second burst, 6-hour soak and simultaneous historical. Baseline vs optimized Java, then optional SIMD/Rust across same tolerances, topology, role limits and hardware as in [ADR 19](TECHNOLOGY_DECISIONS.md). Production-scale claims require real brokers/sinks and repeatable tails, historical measurements and failure gates.
