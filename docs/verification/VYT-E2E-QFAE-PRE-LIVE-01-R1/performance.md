# Matched R1 smoke measurements

[ReplayAudit](checks/ReplayAudit.java) runs identical published synthetic settlement bytes in fresh processes. The order was baseline, R1, R1, baseline. Java 21, two active processors per JVM, 620 MiB heap, 6,270,712-byte result, fixed PostgreSQL connection on loopback and new schema each time. Each operation has five warmups. JVM thread counters measure CPU and allocated bytes for the calling thread, excluding PostgreSQL and Kafka. The host was shared with other local validation, including parts of Maven and the calendar witness. Two repetitions cannot isolate thermal or system effects. [All samples by trial](checks/replay.txt) give n, throughput, median, p95, maximum, CPU and allocation.

| Operation | n per trial | Baseline p50 ms | R1 p50 ms | Baseline ops/s | R1 ops/s |
|---|---:|---|---|---|---|
| Serialize | 30 | 79.14, 66.14 | 58.10, 85.69 | 12.49, 14.19 | 16.59, 10.32 |
| Reconstruct | 16 | 350.61, 285.64 | 175.57, 262.96 | 2.74, 3.43 | 5.08, 2.93 |
| Already projected retry | 25 | 3.69, 5.22 | 5.81, 6.76 | 256.82, 183.64 | 168.06, 140.29 |
| Earlier view | 20 | 70.75, 78.97 | 73.97, 86.29 | 13.37, 10.78 | 13.16, 10.97 |

Serialization allocated 32.51 MB/op in baseline and 31.91 MB/op in R1. Rebuild allocated 124.41–124.86 and 122.69–122.89 MB/op respectively. Retries used 3,440 bytes each on both builds. Each trial rejected ten altered deliveries, accepted two exact deliveries and retained one result, one projection and 30 audit attempts. There is an additional sibling-state update on a newly completed revision and a partial head index in V31. Already projected retry execution does not run the sibling update. Its measured median increased in both R1 trials. R1 also had one 233.10 ms serialization p95. Keep both observations for matched quiet testing. The sample does not isolate a software regression or establish an improvement.

The independent [historical timing control](history/README.md) holds the reader population fixed. It observed a baseline p50/p95 of 3.292/4.338 ms against 3.004/4.280 ms on the fresh candidate. This uses a different payload and path from the full result reads above. Crash and replacement timings are separate in [packaged results](checks/packaged.txt). The 96 queued private histories exercise a larger historical batch. They are not automatic cut obligations. The historical launcher timeout bounds the test process. It cannot be substituted for a financial deadline.

No changes were made to the scheduler, submissions or calculation budgets. The original 25 s automatic and 58 s explicit limits still govern the load fixtures. [R2](R2.md) preserves all original controls, workload identities, misses and clock limitations. No production rate, forward-looking performance, replicated-site recovery or useful one-minute prediction budget follows from the smoke results.


## Second measurement after the other R1 workloads exited

The [reverse sequence](checks/quiet.txt) used R1, baseline, baseline, R1 under the same JVM settings. Other work on the host was uncontrolled. The same positive data and operations were used. An additional [selection, grid and tail witness](checks/BranchCost.java) times 4,000 price decisions after 1,000 normal selections and 100 whole fits for each grid and tail. The delayed branch retains more reviewed evidence and a usable price in R1. Its old fast rejection is not equivalent work.

| Operation | Baseline p50 ms | R1 p50 ms |
|---|---|---|
| Eligible selection | .1197, .1120 | .0592, .0676 |
| Paired surface fit | 4.877, 4.982 | 4.401, 3.101 |
| Dispersed tail fit | 5.542, 5.802 | 3.725, 3.754 |
| Serialize | 71.22, 45.78 | 34.82, 46.22 |
| Reconstruct | 221.81, 218.34 | 209.54, 222.69 |
| Already projected retry | 5.09, 4.00 | 5.21, 5.35 |

The retry difference persisted at smaller magnitude. All four retry trials used 1.25 ms thread CPU/op and 3,440 bytes/op. Each projection stayed singular. This path reuses the existing projected-check transaction. Retain SQL wait and host scheduling as R2 measurements. The numerical smoke fit had ES 0.005758754490897025 and 0.005758754490897033 respectively. Do not infer a speedup from runs with different host pressure.
