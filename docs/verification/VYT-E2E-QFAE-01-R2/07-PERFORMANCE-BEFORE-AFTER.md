# Matched sustained runs

**PASS for the existing 60 + 90 second gate.** Each 1,000/s run scheduled 60,000 sends. All seven trials of each variant verified 60,000 journals, 120,000 distinct required shard decisions, no unexpected decisions and zero identities unfinished at 150 seconds. Each 300/s run required 18,000 and 36,000 respectively. These are observations, not trades or option valuations.

| Workload | R1 report drain s | R1 rerun original observer s | R1 with corrected observer s | R2 drains s |
|---|---:|---:|---:|---|
| 300 moving | 5.845 | 1.512 | — | 0.351 / 0.479 |
| 1,000 fixed | 117.355 | 62.222 | 62.543 | 2.214 / 1.859 / 1.884 / 2.490 / 2.175 / 2.128 / 1.598 |
| 1,000 moving | 117.807 | 65.612 | 62.902 | 1.883 / 0.380 / 1.793 / 1.367 / 1.830 / 2.099 / 1.961 |

The earlier failures remain failures. This host did not reproduce that deadline miss on unchanged code. Under corrected observation R1 checked 35,339 fixed and 34,020 moving identities in the first 60 seconds. The candidate checked 57,758 / 58,207 / 58,440 / 57,440 / 57,446 / 57,638 / 58,363 and 58,017 / 59,740 / 58,812 / 58,686 / 58,726 / 57,935 / 58,085 respectively. Eventual drain cannot prove continuous 1,000/s processing. Planned offer times were spaced 1 ms apart and the real send loop caught up after delays. Submission, poll and validation were all measured. The rounded offered rates, one-second bin ranges, measured completion horizon, p50, p95, p99, p99.9, maximum, observer p99 delay and peak pending counts are in [every trial](checks/trials.tsv). Drain starts at last submission, while the gate uses the original planned end. Startup and fixture prebuild precede the timer. No exclusion of cold first events, late transactions or validation. The later retention-floor exercise is outside the offer. Recording per-offset evidence to disk after validation did not defer calculation or consumption.
