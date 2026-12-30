# R2 reproduction and review

Use disposable synthetic data and local dependencies. Retain original evidence read-only. Begin with the [R1 instructions](../VYT-E2E-QFAE-PRE-LIVE-01-R1/retest.md) and the [exact workloads](../VYT-E2E-QFAE-PRE-LIVE-01-R1/R2.md). The external archive has scripts, the captured command parameters and individual checks. Regenerate the scratch classpath against local Maven dependencies. No Maven settings, home paths, credentials, running state, Kafka segments or executable JAR are distributed.

1. Verify the archive against its external SHA-256 and verify SHA256SUMS-root.txt. Keep it immutable. Copy checks into a separate short path. Set the local QFAE clone and read-only PRELIVE-836 asset locations in setup.py. Use the R1 archive's offline Python dependencies. The trial namespaces b, a, f, g are separate clones for original, R1, tested candidate and the next-day repeat. Require a clean source fingerprint before any trial. Use a new output root for every repetition.
2. Recreate the original offline PostgreSQL 17 fixture for the trigger/outbox suite and a disposable TimescaleDB 2.31 / PostgreSQL 16 database for qfae_chain_test. This run used loopback 57316 and 57317. Run checks/verify.py against each new candidate clone using build with a fresh log name. It constructs the same Maven clean verify command from the original build.py. Verify the classpath in candidate/args references only that build and local dependencies. Never run on an existing database. Bind all brokers locally. Use the worker configuration in the exported Backlog.java for each selector, one KRaft broker, separate schemas and state roots. Keep producer clocks, fanout and transaction configuration unchanged.
3. For an in-window synthetic rerun, use the corresponding all-day synthetic reference with two configured dated expiries and the original carry domain. For a later date generate matching synthetic terms, qualified calendars and raw templates before the run. Never set the OS clock or backdate observations. The tested Dec 31 extension adds four session windows to the Dec 30 template. Use ownership/rollover.py for that exact change. If original expiries or terms are no longer applicable, rebase through the original synthetic fixture builder and document the difference.
4. Use the commands below from the external scratch workspace after staging fixtures. Each call writes an independent plan before the offer. Do not overlap quiet trials, unrelated builds or oracle work. The runner ignores active provider profiles. Use a clean environment. The affinity wrapper affects only a new research JVM and its launcher. Check actual CPU mask and priority in the usage rows. A supplied mask must reflect the machine being tested.
5. For timing reviews use strict.py, devices.py, pressure/bykey.py and pressure/exact.py. The last one is only for the two explicit successful audit copies. Check mixed.tsv and input.bin against the independently prepared roster and frequencies. Binary fields are big-endian signed 64-bit send, ACK, journal-observed and routing-observed nanosecond deltas plus optional QFAE knowledge epoch milliseconds. The legacy control has four fields. Usage rows contain Unix seconds, sampled background CPU and per-process threads, CPU ms, working and peak KiB, fault count, cumulative read/write bytes, affinity and priority. Reconcile lifecycle attempts separately from distinct financial keys. Do not trust a terminal exit alone.
6. Follow ownership/report/retest.md and market/final-evidence/README.md for barriers and paired price, halt, replay and model controls. Include pressure/report/supplement/README.md. Recreate R1 and candidate probes with ownership/delay.py from each build. Reproduce cache and byte boundaries with pressure/budget.py against the private packaged worker. Recreate the JFR diagnostic separately using the test1_jfr selector. It cannot replace a non-profiled control.

```text
python -B setup.py b a f
python -B verify.py f build clean
python -B profiles.py candidate b
python -B profiles.py candidate a
python -B profiles.py manual a off test1_jfr
python -B profiles.py manual a 0xc00 test1_mask
python -B profiles.py manual a off test1_c1
python -B profiles.py candidate f
python -B profiles.py manual f off quietOne quietTwo repeatFinal
python -B profiles.py isolated f 0xc00
python -B profiles.py manual f off again480 sustained chain96 chain240 chain480 large48 wide96
python -B nextday.py g
python -B timerlane.py g
python -B strict.py ledger b a f g
python -B devices.py ledger
python -B pressure/bykey.py b a f g --output numerical
python -B pressure/exact.py f --trial repeatFinal --trial auditFinal_bound --output distinct
python -B pacecheck.py g
python -B finaleval.py reconcile
```

The rejected C1 trial, initial affinity launcher error, first interrupted database precision assertion, staging retries and original eligibility assertions remain visible. Original script checks that count all later outputs can report failure on legitimate subsequent exclusions. Preserve each result and demand exact independent key, payload and numerical evidence. The 25 s calculation clock and 58 s explicit clock have no reset. The SQL clock is the independent read bound. The chain-only observer gives no all-child deadline certification.
