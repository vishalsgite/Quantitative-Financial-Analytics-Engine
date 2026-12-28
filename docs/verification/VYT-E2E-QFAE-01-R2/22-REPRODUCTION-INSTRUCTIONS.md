# Reproduction

Use a dedicated offline machine with a warm Maven cache, Java 21, Maven, Python 3.12 with mpmath, NumPy and SciPy, Docker and a new scratch root outside all checkouts. Start without broker credentials or ambient application settings. Use loopback and disposable databases only. No active exchange access is necessary. Make a fresh scratch directory for each attempt. Keep the first failed logs. Run commands separately and inspect each exit status.

## Packages and data

1. Match [the six recorded revisions](checks/intake.json) with QFAE advanced to the implementation in this report. Use the unchanged MBDC and BSS packages. The [previous driver setup](../VYT-E2E-QFAE-01-R1/17-18-REPRODUCTION.md) defines the PowerShell variables, read-only MBDC day package, BSS JAR, synthetic combined.jsonl and handoff directory. The additional review fixture is the original synthetic review.json for ReviewWitness. These local captures are prerequisites for the retained-capture tests only. Fresh producer runs build their own synthetic inputs.
2. Use the **Maven clean verify command** from that setup without changing budgets, with the two QFAE databases on a disposable TimescaleDB PostgreSQL 16 instance. For the analytics_trigger_test database use a separate synthetic PostgreSQL 17 instance whose server address is loopback as seen by the server itself. Do not point disposable test roles at a shared installation.
3. Set $tmp to a fresh absolute external directory, $mbdc and $day to their absolute roots and $jar to the resulting QFAE JAR. Use the previous variables $d for R1 checks, $v for the original checks, $chain and $app for the two test JDBC URLs. $pgPort is the disposable TimescaleDB port. Use test-only authentication. Run from the QFAE root. Set JAVA_HOME to a JDK 21 directory containing the actual java executable. The restart driver cannot use a launcher shim.

```powershell
$x = 'docs/verification/VYT-E2E-QFAE-01-R2/checks'
python -B "$x/fingerprint.py"
python -B "$x/evidence.py"
python -B "$v/verify.py" "$tmp/cert" $combined $handoff $app $jar
$cp = "$tmp/cert/args"
python -B "$x/schema.py" r2_ledger dailyr2 | psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p $pgPort -U postgres -d qfae_chain_test
python -B "$x/supplement.py" "$tmp/extra" $cp $chain $review $handoff r2_ledger dailyr2
psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p $pgPort -U postgres -d qfae_chain_test -c 'SET search_path=r2_ledger' -f "$d/overlap.sql" -f "$x/parents.sql"
```

## Shared application and independent observations

```powershell
python -B "$x/sessions.py" $mbdc $day "$tmp/session"
python -B "$x/bridge.py" $mbdc $day $bssJar "$tmp/shared" $app
$records = "$tmp/shared/review"
python -B "$tmp/shared-driver/financial.py" $records
python -B "$d/revisions.py" $records
python -B "$x/lifecycle.py" $records "$tmp/effects.tsv"
python -B "$x/members.py" $mbdc $day $bssJar "$tmp/members" $app
python -B "$x/process.py" Members "$tmp/options" "$tmp/members/review" $cp
python -B "$tmp/members-driver/financial.py" "$tmp/members/review"
python -B "$d/revisions.py" "$tmp/members/review"
python -B "$x/fields.py" $records $combined $handoff "$tmp/session/schedules.jsonl" "$tmp/fields.tsv" "$tmp/members"
python -B "$x/process.py" ColdContracts "$tmp/cold" $records $cp
python -B "$x/process.py" SwitchWitness "$tmp/switch" $records $cp
python -B "$x/process.py" HotCuts "$tmp/hot" $records $cp
python -B "$x/bridge.py" $mbdc $day $bssJar "$tmp/cadence" $app automatic
```

After the automatic run, take the generated cadence schema from its observer.log. In a fresh psql session, set search_path to that schema and export the following statement with -qAt to a UTF-8 file outside Git. Pass that file as the second argument to the cadence check. It verifies every early and complete SQL body against Kafka and repeats the independent pricing oracle at the scheduled cut.

```sql
SELECT payload::text FROM shadow_chain_observation
UNION ALL SELECT payload::text FROM shadow_contract_observation;
```

```powershell
python -B "$x/cadence.py" "$tmp/cadence/review" "$tmp/automatic-sql.jsonl"
```

For the additional six-member control, check the sole body returned by the following statement from its own bridge schema against the generated members/review/gap.json using decoded JSON equality. The fixture gives the gap a synthetic last observation time and leaves the unknown count null.

```sql
SELECT body FROM shadow_input_evidence WHERE kind='COVERAGE_UNCONFIRMED';
```

For the separate cold SQL observer use a fresh psql connection to qfae_application_test. Set search_path to the generated bridge schema from observer.log. Run the R1 checks/cold-read.sql to compare the 42 knowledge and seal probes and predecessor joins. The producer test creates an isolated master and waits for the next supported fixture minute. Wall time varies. Use R1 continuous.py directly in a new scratch directory for the older fixture-certified control. Its independent financial.py expects only the original packet sizes.

### Optional wide derivative check

Run the original members control first. Use fresh scratch names for the wide run. The extra argument changes only the packet builder for the two synthetic options and the associated explicit wire expectations. Keep all controls previously run without this option.

```powershell
python -B "$x/members.py" $mbdc $day $bssJar "$tmp/wide" $app wide
python -B "$tmp/wide-driver/financial.py" "$tmp/wide/review"
python -B "$d/revisions.py" "$tmp/wide/review"
python -B "$x/process.py" Members "$tmp/widemembers" "$tmp/wide/review" $cp
python -B "$x/process.py" ColdContracts "$tmp/widecold" "$tmp/wide/review" $cp
python -B "$x/lifecycle.py" "$tmp/wide/review" "$tmp/wide-effects.tsv"
python -B "$x/fields.py" $records $combined $handoff "$tmp/session/schedules.jsonl" "$tmp/fields-wide.tsv" "$tmp/members" "$tmp/wide"
```

## Worker and source recovery

```powershell
python -B "$x/extensions.py" "$tmp/more"
python -B "$x/process.py" Backlog "$tmp/original" $records $cp overload
python -B "$x/process.py" Backlog "$tmp/death" $records $cp overload "$tmp/more"
python -B "$x/process.py" Backlog "$tmp/overlap" $records $cp overlap "$tmp/more"
foreach ($mode in 'overload','overlap') {
    $run = New-Item -ItemType Directory -Path "$tmp/projected-$mode"
    python -B "$x/projected.py" $run.FullName $records $cp "$tmp/more" $chain $mode
}
python -B "$tmp/more/broker.py" "$tmp/broker" $cp $chain
python -B "$tmp/more/broker.py" "$tmp/prefix" $cp $chain archive
python -B "$x/custodian.py" "$tmp/archive" $cp
```

projected.py adds two concurrent private SQL listeners to the generated unpaced driver. It takes only the isolated loopback JDBC URL for qfae_chain_test. It creates and removes one fresh schema per run and never writes to other schemas. The same captures and expected leg logic apply. Confirm exactly two replaced projection owners, the 96 and 384 SQL counts and all payload and linkage assertions. One Kafka partition per output topic in these two controls. Retain UTF-8 stdout and stderr for the extended overload, extended overlap, projected overload and projected overlap runs separately. The summary takes these four log paths in that order.

```powershell
python -B "$x/work.py" "$tmp/work.tsv" $lossLog $joinLog $projectedLossLog $projectedJoinLog
```

For the separate 60,000-observation mixed run use its own new directory and retain all output in a UTF-8 log. Never redirect output into the expected empty work directory. The advancing clock is anchored to the prior synthetic frame and the isolated wall elapsed time, with no host clock change. The producer offers the ordered eleven-token roster at 1 ms intervals. First and later-expiry cuts in the first 48 seconds each use duplicated requests after the independent observer has checked the required source prefix. The cut expiry stays at market time plus 58 seconds.

```powershell
$mixed = New-Item -ItemType Directory -Path "$tmp/mixed"
python -B "$x/mixed.py" $mixed.FullName $records $cp "$tmp/more" $chain
# Save the preceding combined output as UTF-8 to $mixedLog
python -B "$x/mixed_report.py" $mixedLog $mixed.FullName
```

Use [clocks.sql](checks/clocks.sql) under the same fresh bridge search path as the cold reader. The automatic variant also replaces the Redis process of the specific test container, checks its changed server identity, and requires a new last-expiry PE key after fixture restart. This procedure never enumerates unrelated containers.

For the additional combined database and broker interruption use the archive command on a **dedicated** synthetic PostgreSQL 17 instance. Supply $chain for its qfae_chain_test database. The scratch parent must hold its freshly initialized data directory named triggerdb and a direct.json containing the synthetic loopback port as a string in the port field. Initialize it with test-only access on a private machine, loopback-only listen_addresses and the disposable analytics_trigger_test database alongside qfae_chain_test. Set QFAE_R2_ISOLATED_PG_BIN only for this execution to that installation's binary directory. The guard refuses other users' client connections, unrelated databases, different directories or non-loopback service. It uses pg_ctl immediate restart between the initial broker termination and recovery, with a server-instance recheck. Omit that variable for intact-DB controls. Never point it at a user-managed installation.

The generated extension operates on external copies only. The two broker modes use a single local KRaft process per cycle and terminate only those instances. Keep archive pins independently. Never grant local recovery scripts production credentials.

## Wall-clock prefix and financial qualification

Use the fresh same-day bridge fixture and generated backlog driver from above. Check the effective instrument and calendar versions before use. Work runs on UTC instants from the actual host clock within the isolated synthetic eligibility window. Out-of-window captures are unsuitable. Do not change the host clock. Each mode needs its own previously unused directory. Keep logs outside Git. Run sequentially, preserving process failures before proceeding to the next trial.

```powershell
$mode = "overload" # use restart for the worker interruption control
$run = New-Item -ItemType Directory -Path "$tmp/certified-$mode"
$log = "$tmp/certified-$mode.log"
python -B "$x/certified.py" $run.FullName $records $cp "$tmp/more" $chain $mode *> $log
if ($LASTEXITCODE) { throw "Inspect the trial before running comparisons" }
python -B "$x/mixed_report.py" $log $run.FullName certified
python -B "$x/marks.py" $run.FullName $records
python -B "$x/process.py" ColdSeries "$tmp/history-$mode" $run.FullName $cp
python -B "$x/series.py" $run.FullName contracts
```

Use Python 3.12 with mpmath for the numerical checks and PowerShell 7 for UTF-8 redirection, or capture the command's merged output directly in a UTF-8 file. The certified harness compiles its observers against the same package-extracted class path as the original bridge. It starts the real listener outside the Streams worker. Each submission needs its own certified outcome. A single transaction may reuse exact same-scope position evidence. Check the broker proof count independently of the certificate count. Use the final controls against the classpath from f935c95a to exercise the old 500 ms fetch setting. Never import a later application grant to fill a missing prefix.

## Matched one-minute benchmark

Use a new directory $runs. No other active generated workload should compete for the host. The argument file starts with the test and build paths or JAR-extracted classes from that checkout and its Surefire dependencies. For the unchanged control extract 422e0658 into a separate scratch directory with git archive. Compile its tests there and use that checkout as the working directory and its own classpath for base300moving, base1000fixed and base1000moving. For the timer-only control use R2 ShadowLoadTest and DeadlineWitness on the R1 production classes. Name these time1000fixed and time1000moving. The original script adaptation is limited to the old source. The R2 test has its own moving-clock flag and checks exact generated market times.

```powershell
python -B "$x/trials.py" $runs $cp fix300moving fix1000fixed1 fix1000moving1 fix1000fixed2 fix1000moving2 fix1000fixed3 fix1000moving3 fix1000fixed4 fix1000moving4 fix300moving2 fix1000fixed5 fix1000moving5 fix1000fixed6 fix1000moving6 fix1000fixed7 fix1000moving7
javac -d $runs "$x/Profile.java"
foreach ($trial in Get-ChildItem -LiteralPath $runs -Directory) {
    java -cp $runs Profile "$($trial.FullName)/profile.jfr" | Set-Content -Encoding ascii -LiteralPath "$($trial.FullName)/profile.txt"
}
python -B "$x/reconcile.py" $runs "$tmp/trials.tsv"
```

Each trial has a new state directory, fixed synthetic initial event time and counter schedule. The raw receipts are local TSVs with a published digest. Regenerate the timing statistics rather than comparing randomized IDs across runs. Numeric comparisons with finite differences, LP and SLSQP use the unchanged original and R1 oracle programs. No generated class files, scratch manifests, access material or broker logs belong in the repository.

## Additional observers

Run the following after both certified workloads have been independently reconciled. Supply log and directory pairs from the same runs. The summary checks the positions, sharded work, admission count, calculation ages, dispatch and observation clocks. It publishes timing aggregates and digests. Retain the original per-record data privately.

```powershell
python -B "$x/summary.py" "$tmp/mixed-summary.tsv" pairedRecovery "$tmp/certified-restart.log" "$tmp/certified-restart" pairedSteady "$tmp/certified-overload.log" "$tmp/certified-overload"
```

For the supplementary option OI check, use a fresh automatic cohort, verify SQL with the cadence query above and point the members reader at the corresponding review directory. Supply the initial members run, the separate wide control and this final clock control to the field scanner in that order. The clock control changes the configured OI source for CALL only. No credentials, permissions or upstream code changes are required.

```powershell
python -B "$x/members.py" $mbdc $day $bssJar "$tmp/clock" $app automatic
python -B "$x/process.py" Members "$tmp/clock-members" "$tmp/clock/review" $cp
python -B "$x/cadence.py" "$tmp/clock/review" "$tmp/clock-sql.jsonl"
python -B "$x/fields.py" $records $combined $handoff "$tmp/session/schedules.jsonl" "$tmp/fields-extended.tsv" "$tmp/members" "$tmp/wide" "$tmp/clock"
```

For comparisons with previous controls, use the exact build input revisions in [source custody](02-BASELINE-AND-FINGERPRINTS.md). The exploratory reader and first interrupted experiments are historical controls. The table of successful mixed runs is supplemented by the [failed trials](04-DEFECTS-AND-REPRODUCTIONS.md). Never count a run with an incomplete terminal reader as passed.

## Mixed profile and adverse runs

Repeat the overload command using [profile-mixed.py](checks/profile-mixed.py) with a fresh empty directory, omitting the mode. Only the synthetic worker gets an extra JVM flag. JFR starts 24 s into worker startup and records for 30 s. Inspect the recording with the same Java profile reader as the one-minute trials.

```powershell
$profile = New-Item -ItemType Directory -Path "$tmp/workerprofile"
python -B "$x/profile-mixed.py" $profile.FullName $records $cp "$tmp/more" $chain *> "$tmp/workerprofile.log"
java -cp $runs Profile "$($profile.FullName)/state/first.jfr"
```

Reproduce the before counts by compiling the new alternating-symbol test on 8d791cac in separate scratch, with the new two-page constructor test omitted from that earlier compilation only. The production control retains one page there. Keep every test enabled on the candidate.

For an adverse mixed attempt use [failures.py](checks/failures.py) with a new output TSV and triples of trial label, captured log and external run directory. It checks masks, source order, timestamps and publication counters where retained. It only accepts a run with the specific observed prefix failure. The [failed runs](checks/failed.tsv) retain incomplete outcomes. There is no replacement by a later trial.

## SQL field observer

After the third QFAE boot of the wide run, export from its own private schema via a fresh psql session with -X -qAt and ON_ERROR_STOP. Keep raw records in the local audit directory only. The query uses the wide run's search path, without joining any other schema.

```sql
SELECT jsonb_build_object('id',event_key,'wire',wire,'body',body,'evidence',evidence)::text
FROM shadow_input_evidence ORDER BY event_key;
```

```powershell
python -B "$x/readback.py" "$tmp/wide/review" "$tmp/readback.jsonl" "$x/../12-FIELD-VERIFICATION.tsv" "$tmp/checked-sql.tsv"
```

The observer uses the six broker review records and the single separately acknowledged gap written after that capture. It joins all 20 Dhan deliveries to their original inputs. An early draft incorrectly expected the later gap in the six-message pre-gap capture. Compare the generated field IDs, nulls and match counts to [the field digest](checks/checked-sql.tsv). The field scanner also emits an additional TSV beside its output for new leaves, including controlled hybrid settings, outside the original register.

For the [numerical ledger](checks/numerics.tsv), save the successful stdout of mixed_report.py, series.py, marks.py and the ColdSeries invocation separately for each certified trial. Use a fresh output file. Pass those paths in the order shown below with the same label used in summary.py. Repeat the five arguments for each additional trial. The report cross-checks all error thresholds before storing any measures.

```powershell
python -B "$x/numeric_results.py" "$tmp/numerics.tsv" indexedRestart $routeLog $seriesLog $markLog $coldLog
```

The evidence check joins those rows to the original trial by its coordinate digest. The two indexed modes use the same controls as the preceding paired modes on the newer JAR. indexedProfile adds the worker recording. Use the original R1 fixture and profile scripts on their specified versions when comparing earlier trials.
