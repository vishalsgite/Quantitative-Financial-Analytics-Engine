# Pipeline observations

Matched harness on Windows 11 10.0.26300, i7-1355U, 10 cores / 12 logical, 16,453,064 KiB visible and 2,708,024 KiB free at intake, 512 GB NVMe SSD. Java 21.0.9, 880 MiB heap ceiling and six visible CPUs, UTC, JFR profile settings, GC log, native memory tracking summary. System.nanoTime is the interval clock. The initial performance counter frequency was 10 MHz. The deterministic 1 ns tests use integer coordinates.

One embedded Kafka 3.7.1 KRaft broker, RF 1, two partitions per shadow topic, two Streams threads in one JVM, exactly_once_v2, 50 ms commit, max 250 poll records, two transaction and offsets partitions. Streams-managed persistent RocksDB stores and changelogs with unchanged library options. Quote capacity 32. One hot input partition, two required shard decisions per observation. The independent read_committed observer and broker share that JVM. No SQL in this routing workload. No competing generated workload. Later repeats had two idle disposable PostgreSQL containers. Host scheduling and cache temperature were uncontrolled.

With identical timestamp instrumentation, the fixed R1 profile had 289 samples at RocksIterator.seek0 and 297 native samples attributed to ShardQuoteStore.put. The first candidate had one seek sample. Previously every full-history insertion opened a range iterator just to get the oldest key. Replicated hot inputs multiplied this cost. The bounded ordered key page removes most seeks. Router also forwarded a freshly encoded equivalent journal after decoding it. Repartitioning the validated bytes avoids that copy while retaining the fingerprint, record key check and both durable routes. No price object is shared across tasks.

The fixed before profile attributed about 6.29 GB of weighted allocation samples to ShadowTopology.read. Map/Jackson operations and the independent observer were prominent. The original baseline had one cold context lookup, one context route encode per input, 83 ms sampled monitor contention and 10 ms sampled file writes. These are sampled durations across threads, not disk service time. Context fanout already shared one encoded payload. The fixed candidate still emitted about 57 MB of shard progress records. Deduplication, progress, transaction commits, evidence bodies, observer checks, SQL projections and proof enforcement are unchanged. There is no measurement isolating a causal contribution for each optimization, SQL throughput, per-store read amplification, broker-only network latency or peak native memory. See checks/trials.tsv for CPU time, allocation, GC, end-state disk sizes, exit NMT commitment and per-stage observer context in retained raw runs.

## Candidate variance and attribution

The four fixed R2 p99 completion lags in milliseconds were 2558.25, 2217.16, 2452.35 and 2951.26. The moving results were 2579.84, 2283.62, 2301.53 and 3185.22. The corrected R1 controls were 62993.89 and 63499.23 respectively. Trial four used the f935c95a packaged classpath. It reported 2,560 and 1,314 unfinished identities at 60 seconds, down to zero by the gate, with p99 poll-return to validation delays of 16.685 and 16.693 ms. On the final indexed worker the three further p99 lags in ms were 3049.63, 3217.22, 3693.40 for fixed time and 3258.05, 3621.71, 3174.79 for advancing time. Each trial started in a fresh process. The clock of a Kafka consumer cannot establish an earlier broker-only commit timestamp.

The timeline files record the emission schedule, actual send start and return, market time, poll time and validated completion of each of the three deliveries by source offset. The final observer uses the later of all required events. Per-stage time is also sampled by instrumented counters in the test. Inspect the matching JFR and GC files locally. Native allocations, RocksDB cache behavior and physical I/O are not completely described by sampled events or by the exit footprint. No durable log, transaction, prefix proof or consumer was removed to improve these measurements.

## Causal prefix reader under the mixed offer

The first mixed certified trial used f935c95a and failed while all 60,000 inputs reached their required routes. Only the proof reader had to seek repeatedly between disjoint groups of partitions to attest explicit requests. Its Kafka fetch wait defaulted to 500 ms while the tail and gap poll slices were 75 ms. The consumer could have an empty fetch outstanding after switching partitions.

I measured intervals between consecutive seeks to the last fixed shard tail on that reader after the offer. The baseline had 60 intervals, median 524.5 ms and range 513–547 ms. In a scratch build changing just fetch.max.wait.ms to 75 on this reader, 110 intervals had median 98 ms and range 87–195 ms. These are log timestamps, separate from monotonic completion measurements. The first observer stopped at the first failed lifecycle check, so interval counts differ. No estimate of remaining failed IDs follows from either count.

After that single change, the 192 independent proofs took 64.886 s in total across the whole run. The slowest took 6.006 s. The 384 retained-start queries took 18.680 s total and 192 shard tail scans took 1.459 s. Other stage timers include waits for new broker commits and can overlap nested timers. The final implementation retains all fences, explicit duplicate checks, original poll slice and existing transaction boundaries. Lower empty-fetch waits trade extra idle fetch requests for timely proof. No proposal to shorten waits on general market consumers follows from this experiment.

## Mixed worker, alternating instruments

The matched recordings use [profile-mixed.py](checks/profile-mixed.py). Only the worker JVM was recorded, with JFR profile settings for 30 s starting 24 s after startup. Both runs included the unmodified proof reader and simultaneous SQL transfer. The broker, SQL server and independent reader were separate processes. The before and after workloads had the same ordered 11-member input and request schedule, actual time pacing, 390 MiB worker heap and two visible worker processors.

| JFR observation | 8d791cac | fb0369a7 |
|---|---:|---:|
| Sampled allocation weight, all leaves in bytes | 9,597,645,696 | 6,404,445,608 |
| Sampled allocation weight under ShardQuoteStore.put | 3,048,242,736 | 92,551,376 |
| Native samples under ShardQuoteStore.put | 76 | 22 |
| Worker CPU milliseconds through shutdown | 123,687 | 126,343 |
| Final route from scheduled start, seconds | 75.653 | 64.417 |
| Certified outcomes observed before stop | 42 then failure | 192 of 192 |

The rotating workload exposed a different issue than a single hot symbol. Before the correction ShardQuoteStore.oldest accounted for 3,002,468,360 sampled bytes, and the RocksIterator.value0 leaf across stores accounted for 2,411,912,336 bytes. These measures overlap. After the correction neither appeared in the top 40 of those views. The [iterator-open regression](09-FINANCIAL-RETENTION.md) directly confirmed the 672 to 3 change.

JFR weights are estimates and worker CPU includes different amounts of completed work. No inference that the total CPU time decreased is warranted. These measurements do not quantify all outside processes or make the underlying provider clocks authoritative.
