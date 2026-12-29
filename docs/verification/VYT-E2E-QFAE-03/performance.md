# Local performance and resource costs

All workloads use synthetic data. The certified automatic population, the burst, the certified mixed stream and the local math probes are independent trials. The application readbacks verified the assigned partitions up to their captured end offsets. No continuous live lag sample or network throughput is inferred from the local method counts.

## Actual application

At a two-second cadence with the original **25-second** deadline all seven scheduled cuts completed. The maximum market-to-calculation age was 1.477029 s versus 1.389991 s in QFAE-02. Option-to-calculation ages on eligible valuations were 1.797615 to 2.000934 s. Twenty Dhan inputs yielded 20 distinct delivery IDs, 72,401 bytes of Kafka UTF-8 value text, 64,006 stored bytes of evidence and 43,912 of JSONB body. Original values exclude Kafka protocol, keys and compression overhead. These are 20 provider records even though they include many book levels.

[SQL cost queries](checks/resources.sql) use stored PostgreSQL timestamps. Percentiles use discrete observations. Small samples make the last three columns equal. SQL storage time is the recorded materialization instant. Acknowledgement and independent readback were verified separately.

| Elapsed milliseconds | N | p50 | p95 | p99 | p99.9 | Max |
|---|---:|---:|---:|---:|---:|---:|
| Dhan broker stamp to input insert | 20 | 16.756 | 77.235 | 117.151 | 117.151 | 117.151 |
| Market cut to chain calculation | 7 | 641.799 | 1477.029 | 1477.029 | 1477.029 | 1477.029 |
| Chain calculation to SQL | 7 | 180.717 | 313.869 | 313.869 | 313.869 | 313.869 |
| Market cut to chain SQL | 7 | 822.516 | 1712.920 | 1712.920 | 1712.920 | 1712.920 |

QFAE-02 maximum calculation to chain SQL was 317.632 ms. In the new rehearsal PostgreSQL reported 155,648 B chain, 237,568 B contract, 311,296 B input evidence and 32,768 B input positions including indexes and TOAST. The latter two relations include notices. Five chains and 18 contracts were intentionally unavailable. Only the two complete chains and their eight contracts qualified.

## Routing, recovery and financial work

Both [routing launches](routing.tsv) kept the R2 fixed and advancing control with a 60-second offer at 1,000/s and a 90-second post-offer allowance. Each reconciled 60,000 identities and 120,000 required shard decisions with no unexpected outcomes or missed deadlines. At least one replica was outside protected history on 26,100 fixed and 21,037 advancing observations. The retained dispositions are counted separately from financial eligibility.

| Measure | QFAE-02 fixed | QFAE-03 fixed | QFAE-02 advancing | QFAE-03 advancing |
|---|---:|---:|---:|---:|
| p99 seconds | 2.619 | 2.804 | 2.240 | 2.779 |
| Fully checked at 60 s | 58,127 | 58,153 | 58,567 | 59,749 |
| End seconds | 62.311 | 61.973 | 61.378 | 60.455 |
| Peak pending pairs | 2,681 | 2,875 | 2,345 | 2,904 |
| Process allocation GB | 17.97 | 17.61 | 18.33 | 18.57 |
| CPU seconds | 125.516 | 84.172 | 130.922 | 93.594 |

The observed tail and peak queue increased. Completion, CPU and drainage improved on these launches. The route path does not run the new source policy. The raw tables retain the slower observations. Mean source and journal bytes were 841/1,649 fixed and 846/1,659 advancing. NMT reported 566.7 and 581.6 MB committed at exit. The retained RocksDB SST sizes were 7,306,091 and 8,569,947 B. File sizes after shutdown do not measure peak disk usage.

The interrupted fixed-clock run restored 1,056 inputs, 3,552 route progress records and 192 requests after 90 acknowledged dispatches. Worker interruption and projection reassignment left 96 terminals, 384 linked contracts, no capacity refusals and zero eligible documents, as expected for uncertified requests. Offer-to-committed p99 was 12.999 s versus 14.490 s before. First offer through SQL took 15.676 s versus 17.030 s.

The [certified mixed run](mixed.tsv) retained the explicit **58-second** deadline and the prior scalar workload. Its 60,000 inputs, 65,455 shard decisions and 201,820 required stages all reconciled. At 60 s, 59,830 inputs were complete. The peak outstanding count was 6,723. All 192 physical requests resolved to 96 eligible chains and 384 eligible contracts. There were no refusals. All 96 appeared before offer end. This control does not qualify automatic 25-second scheduling at this load.

| Metric | QFAE-02 | QFAE-03 |
|---|---:|---:|
| Routing p99 s | 5.327 | 6.776 |
| Committed cut p99 s | 19.827 | 17.797 |
| Maximum market to calculation s | 26.014 | 22.430 |
| Maximum market to observer s | 26.063 | 22.542 |
| First offer to complete SQL s | 51.518 | 45.066 |
| Worker CPU s | 110.484 | 82.906 |
| Worker GC total ms | 1,114 | 461 |
| Largest pre-GC heap sample MiB | 101 | 129 |

The mixed state tree retained 181,723,662 B, of which 181,615,543 B were SST files. Cold replay matched all 480 financial outputs. Independent checks covered 1,152 premiums and IVs and 9,216 sensitivities, with maximum absolute premium and IV errors of 4.672e-11 and 2.450e-14 and maximum scaled Greek error of 7.813e-16. The series checks included 376 attributions, 376 OI changes, 304 volume increments, 72 resets, 96 basis and 76 volume-PCR checks. Eight IV histories yielded 344 available comparisons and 40 with insufficient history. Maximum absolute rank error was 1.375e-8.

## Paired worker costs

The [four JVMs](cost.tsv) ran the same QFAE-02 ClockCost and DatedCost controls in forward then reverse order. Each cell is the median across six rounds per revision, with the original half-round warmup per operation. Nanosecond clock resolution, tiered compilation and host load affect these short samples. Process CPU cores equal CPU time divided by elapsed time, including compiler and GC threads. Allocations are calling-thread bytes. Each Greek call evaluates all eight derivatives.

| Operation | QFAE-02/s | QFAE-03/s | QFAE-03 median / p95 ns | Bytes/call | CPU cores |
|---|---:|---:|---:|---:|---:|
| BSM price | 8,871,491 | 9,173,360 | 100 / 100 | 24 | 2.39 |
| BSM eight Greeks | 6,551,303 | 6,013,228 | 100 / 200 | 200 | 1.30 |
| BSM IV | 1,571,399 | 1,379,857 | 600 / 800 | 456 | 2.29 |
| Black-76 price | 9,315,460 | 8,374,223 | 100 / 100 | 24 | 1.87 |
| Black-76 eight Greeks | 5,998,124 | 5,587,262 | 100 / 200 | 200 | 1.97 |
| Black-76 IV | 1,734,641 | 1,492,207 | 500 / 700 | 456 | 2.16 |
| Curve pair | 3,205,493 | 3,253,217 | 300 / 350 | 415 | 1.80 |
| Scalar six-leg worker | 2,068 | 1,487 | 542,750 / 1,249,650 | 482,302 | 1.92 |
| Pricing input resolution | 2,827,131 | 3,061,867 | 300 / 400 | 400 | 1.77 |
| Dated fixed F six-leg comparison | 1,314 | 1,394 | 618,600 / 1,055,200 | 639,232 | 1.92 |

The short scalar median fell 28.1% even though both final rounds were faster on QFAE-03. The [longer scalar-only launches](warm.tsv) had medians of 3,742 and 2,832 calls/s after four warm rounds. The launch order reversed which revision was faster. All 50 packaged classes under com/qfae/pricing were byte-identical. We therefore isolated the effect of executing the two different workers on a common JVM.

The [alternating comparison](paired.tsv) used two isolated class loaders in one JVM, a common GC budget and synchronous JIT compilation. After eight warm pairs, all 16 measured pairs alternated which package ran first. QFAE-02 and QFAE-03 median rates were 3,776.8 and 3,727.8 six-leg cuts/s respectively. The median within-pair ratio was 0.991. Median p95 was 412.75 microseconds in both, with 472,530 and 472,378 allocated bytes per cut. The last pair included a slow baseline round of 2,276.09/s. No round was discarded. The large difference between separate launches did not reproduce under the matched control. Preserve the separate-JVM results when sizing startup and short sessions. The evidence does not establish a material sustained calculation regression attributable to the new code.

## Provider operations

The [complete provider table](provider.tsv) gives p50, p95, p99, p99.9, maximum, process CPU, allocation, GC count and heap after each operation. These loops are synchronous. They have no Kafka queue. The independent application and route workloads above measure persistence, broker progress and pending work separately. The provider probe recorded 295,003,093 B committed by native memory tracking at exit including 160,432,128 B committed heap.

| Operation | Measured iterations | Operations/s | p99 ms |
|---|---:|---:|---:|
| Admitted Kite option to configured frame | 5,000 | 7,472 | 0.333 |
| Dhan reference decode and typed evidence | 10,000 | 23,794 | 0.132 |
| Synthetic qualified Dhan six-leg pricing | 1,000 | 1,019 | 2.017 |
| Upstream hybrid decision to typed fields | 10,000 | 74,776 | 0.050 |
| Simultaneous synthetic prices, selection and difference | 10,000 | 28,345 | 0.086 |
| Displayed two-sided L5 | 2,000 | 27,569 | 0.085 |
| Displayed L20 including L5 | 2,000 | 9,579 | 0.231 |
| Displayed L200 including L5 and L20 | 2,000 | 3,537 | 0.860 |
| Vendor convention, valuation and mismatch scenario | 1,000 | 11,748 | 0.270 |
| Authorized synthetic fallback | 10,000 | 27,721 | 0.133 |
| Transition alongside independent pricing | 1,000 | 1,218 | 1.660 |
| Deserialize decision and idempotently replay | 5,000 | 10,358 | 0.273 |

The decode loop cycles the 20 synthetic JSON trees. No parse error or unexpected promotion occurred. The synthetic pricing loop starts with certified test frames. Its independent transition companion does not change the pricing inputs. The two-sided book operations each measure one ordered snapshot with full quantities per side. At 200 levels the measured allocation was 1.33 MB per call. This is a sizing constraint for future sustained capacity, not a guaranteed packet or order rate. The first table writer expected 11 jobs after adding the twelfth measurement. The corrected writer checks exactly the 12 named jobs and kept the original logs.
