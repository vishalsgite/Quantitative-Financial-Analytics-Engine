# Private history successor acceptance

**Q2-HIST-19 passed in the isolated PostgreSQL and Kafka fixtures.** The original failure remains in the frozen campaign. The baseline was QFAE `9e4316135d2fc0ce334be487c02ecf3c704a1bc2` with MBDC `6bc1fb9537c72c5a9665abd0a3ebd56eb7ed47cb`. These controls used Java 21.0.9, PostgreSQL 17.0 on loopback, separate temporary schemas, single-broker KRaft and synthetic approvals. The focused overlay compiled the history implementation on the pinned regression test classpath. The full candidate build is tracked separately.

## Failure and correction

In [the original and candidate runs](pinned.txt), position 0 established the first result at K. Corrections at positions 1 and 2 checkpointed against that same predecessor. Position 1 won and position 2 was quarantined. A later withdrawal and its retry followed. The loser could not produce a second result, but V28 retained its capture as STAGING. Both readers ranked that row ahead of the authoritative successor. K+2 was hidden in the staggered run. K+1 and K+2 were hidden with equal timestamps. The failure survived cold readers despite intact Kafka and SQL payloads.

HistoryWorker now records the winning result, closes the winner and supersedes every competing STAGING sibling in the same per-series transaction. The comparison includes view and exact predecessor, including null for competing roots. Admission and finalization use the same transaction lock. A new stale admission fails its predecessor check. A previously staged loser remains identifiable without its local export and cannot resume after a winner commits. A checkpoint holds a shared lock on its own capture while storing the slice receipts. A concurrent retry of a completed digest returns its persisted bytes. No capture, checkpoint, audit record or financial result is deleted. The retention ceiling still counts superseded captures.

HistoryWorker.asOf and AnalyticalRead.head share one selection rule. Exclude only proven superseded captures, then rank at the requested knowledge time **before** checking the winning state, projection, bytes and acknowledgement. Private analytical delivery uses the same head and rechecks it at receipt. Knowledge cuts supplied by jobs must have microsecond precision and a successor must advance the cut. Earlier consumer queries truncate down. An abandoned or quarantined capture with no proven winning sibling remains fenced. No timeout or transport audit alone releases it. Reconcile the cause and retry the exact approved digest or supply a valid competing successor against the last authoritative predecessor.

Stop older writers and readers before applying V31 after V30. Resume with the matching candidate. V31 can also be exercised directly after V28 on isolated history-only schemas. It retires only STAGING rows without their own result and with a matching COMPLETE sibling whose recorded predecessor agrees with its durable result. The partial index supports as-of selection. Original delivery positions and earlier as-known results stay intact. Do not roll back to an older reader that ranks terminal rows.

## Evidence

- [Lifecycle and restart](lifecycle.txt) contains one fresh run and a populated upgrade. Each run used nine command positions for seven captures, two competing losers, five accepted revisions including withdrawal and later replacement, five unique read-committed Kafka outputs at 0/2/4/6/8 and five matching SQL projections. Each v2 receipt was acknowledged twice and persisted once. These small synthetic parents had no v2 numeric values. The separate MBDC control exercised 323 values per qualified revision.
- The pre-upgrade writer ran from the frozen classpath through publication. V31 left five original captures, five attempts, 52 checkpoints, two results and two projections byte-equivalent by per-row SHA-256 of PostgreSQL JSONB text after omitting only capture state. Both losing states changed and the genuine next correction remained STAGING. The old reader missed the winner at K+1 second plus one microsecond. Both candidate readers returned it.
- Child exit 81 interrupted an enclosing transaction holding an uncommitted finalization. Exit 82 stopped after durable finalization before send. Exit 83 followed a committed Kafka result before SQL projection. Exit 84 followed the withdrawal projection commit before its consumer offset commit. New JVMs recovered without republishing the lost acknowledgement. The two recovery cycles after exit 83 took 10.751 and 10.757 seconds including JVM startup. This is process-failure evidence on one broker, with no replicated or power-loss claim.
- The reverse-order test held independent sessions across both transactions. Eight reader pairs withheld the affected head during staging, uncommitted finalization, delivery lag and uncommitted projection. Four pairs returned the accepted later-microsecond winner after projection, including after an attempted stale admission. The earlier root remained available.
- HistoryLifecyclePostgresTest passed all three focused tests with the PostgreSQL gate enabled, including parallel writers, tied corrections, duplicate replay, missing losing export, migration and pending withdrawal. A local SQL head timing sample over 50 reads after 10 warmups gave 3.292 ms median and 4.338 ms p95 for the baseline, 3.004 ms and 4.280 ms for fresh candidate on the original query population. Thread allocation was 342,484 and 342,485 bytes/read. These small observations do not establish a throughput gain.

## Related targeted controls

| Case | Result and scope |
| --- | --- |
| Q2-HIST-04 | [Passed](archive.txt). One byte changed the approved close from 102 to 103 without altering the 105-row metadata inventory. The real worker quarantined the corrupted export before capture or projection. An independently approved successor changed close/volume/OI from 102/1000/0 to 105/1100/7 and retained the original earlier bytes. |
| Q2-HIST-18 | [Passed](archive.txt). The first read of A reached an absent page 2. The upstream exporter then published B. A cold retry still required the original hash. Substitution of B page 2 was rejected. Installing A page 2 and explicitly replaying the request succeeded with the original archive. |
| Q2-HIST-24 | [Partial](overlap.txt). Two delivery IDs carried the 25033 price in the closing second. There was one selected price and one underlying minute contribution. Conflicting same-position evidence withheld the PRICE field while qualified archive rows remained intact. The archive contains bars and cannot establish an individual execution identity shared with a live trade. |
| Q2-SET-20 | [Passed for private history and private provider stream](overlap.txt). Separate schemas, topics and consumer groups received identical command digests. Five ordered parent hashes matched exactly across both paths, including conflict, correction and withdrawal. The independent seed comparison verified 840 minute-row instances across 105 rows, four populated versions and two processing modes, including source ID, canonical identity, provider token, interval and OHLC/volume/OI. The paths share the worker. This does not prove equivalence to unrelated live tick aggregation. |
| Q2-REC-19 | [Passed for private review](review.txt). Two pending decisions were present when V31 committed. Exit 86 interrupted the first calculation before its database commit. Reopening the retained schema and a separate cold JVM preserved the pending state without approval. Seven evidence relations compared by row fingerprints. Only the isolated independent reviewer could enable corrected outputs. |
| Q2-SET-16 | [Passed in private revision processing](review.txt). Withdrawal at source offset 2 arrived after calculation and before sealing. Two overlapping windows were unavailable immediately and after delivery. The independent window stayed available. Nine distinct private revisions were reconciled to nine broker offsets and nine SQL wires. The prior-cut recalculation delivered after withdrawal retained its earlier knowledge cut and was never current or live-eligible. A raw historical wire alone is insufficient to establish current eligibility. |

## Reproduction

Use fresh scratch directories, a disposable PostgreSQL database named `qfae_chain_test` on loopback and Java 21. The harnesses require the isolated local test role to create schemas and a temporary non-login review role. Run the repository test from its root with a disposable loopback JDBC URL in `$url`.

~~~powershell
mvn test "-Dtest=HistoryLifecyclePostgresTest" "-Dqfae.chain.projection-test=true" "-Dqfae.chain.jdbc-url=$url"
~~~

For the independent probes copy the adapters here to scratch. Prepare Java argument files `baseline.args` and `candidate.args` with `-cp` and the quoted absolute test classpath for each build including resources. Prepend the matching absolute scratch directory `baseline` or `candidate` to its classpath. Put the candidate migration SQL resources on its classpath. For the review probe list migration filenames in `migrations`, one filename per line, and copy the repository synthetic `src/test/resources/revisions/history.ndjson` to that relative location in scratch. The workers terminate only their own disposable child processes.

~~~powershell
$pkg='com.qfae.ingestion.shadow'
javac -proc:none '@baseline.args' -d baseline HistoryBoundary.java
javac -proc:none '@candidate.args' -d candidate HistoryBoundary.java ConcurrentRead.java ReviewUpgrade.java
foreach ($phase in 'upgrade','fresh') {
    java -Xmx350m -XX:ActiveProcessorCount=2 '@candidate.args' "$pkg.HistoryBoundary" $phase $url . baseline.args candidate.args
}
java -Xmx270m -XX:ActiveProcessorCount=2 '@candidate.args' "$pkg.ConcurrentRead" $url
java -Xmx330m -XX:ActiveProcessorCount=2 '@candidate.args' "$pkg.ReviewUpgrade" $url candidate.args
~~~

The archive controls also require copies of the original independent PRE-LIVE-01 `metrics/HistoryAdapter.java`, `metrics/OverlapWire.java` and synthetic fixture generator `metrics/history.py`. Follow that package's Reproduce instructions to generate `ApprovalSource.java` and synthetic `0/seed.json`, `1/seed.json` in a fresh fixture directory. Point only the copied HistoryAdapter at the new isolated test port. Prepare `m.args` for the pinned MBDC test classpath with the absolute scratch `mbdc` directory first. Set `$archive` to the new archive directory created by archive.py. The original db and tie reproduction uses the complete generated fixture directory including its `all` store.

~~~powershell
javac -proc:none '@m.args' -d mbdc ApprovalSource.java OverlapWire.java
javac -proc:none '@baseline.args' -d baseline HistoryAdapter.java
javac -proc:none '@candidate.args' -d candidate HistoryAdapter.java ArchiveAdapter.java OverlapCompare.java
foreach ($cp in '@baseline.args','@candidate.args') {
    foreach ($mode in 'db','tie') {
        java -Xmx360m -XX:ActiveProcessorCount=2 $cp "$pkg.HistoryAdapter" $fixture $mode
    }
}
python -B archive.py $url $fixture m.args candidate.args
java -Xmx260m -XX:ActiveProcessorCount=2 '@m.args' com.marketdata.historical.qualified.OverlapWire $archive
java -Xmx340m -XX:ActiveProcessorCount=2 '@candidate.args' "$pkg.OverlapCompare" $archive $url
~~~
