# Reproduction and forensic checks

Use only fresh local schemas, KRaft directories and synthetic exports. Do not set provider credentials. Commands assume Java 21, Maven with the pinned offline dependencies, Python 3.12 with assertions, the [QFAE-12 oracle dependencies](../VYT-E2E-QFAE-12/run.md) including QuantLib and jsonschema 4.25.1. Use a shell without application overrides. Run from the QFAE root. Keep source, raw logs and disposable databases separate. All scripts stop on assertion failure unless explicitly collecting distinct experiments.

## Build and custody

1. Use [QFAE-13 setup](../VYT-E2E-QFAE-13/run.md) for disposable TimescaleDB/PostgreSQL at loopback 57282, independent trigger/outbox database at 57281, and synthetic R2 control inputs. The MBDC sibling must have the reviewed JAR, test classes and Surefire reports. Its checking harness compiles in scratch. No live process is needed. The qualified source hashes are in [acceptance](README.md).
2. For the unchanged measurement use an independent checkout at c5fa9c60b9b3fa7d6d244a9b0d06759ae8cea425. Run its identity script. For the candidate use the implementation named in acceptance. Run clean verify against only the disposable fixtures. The private database credentials are supplied to Maven locally and excluded from evidence. The same pre-existing live skip is expected. Check the staged or committed source before running the regression ledger.
3. Use a fresh scratch parent with enough room for multiple disposable Kafka logs. Never use a state directory or group shared with an installed application.

```powershell
$c = 'docs/verification/VYT-E2E-QFAE-13-R1/checks'
$prior = 'docs/verification/VYT-E2E-QFAE-13/checks'
$r = 'docs/verification/VYT-E2E-QFAE-01-R2/checks'
$work = Join-Path (Get-Location) 'build/reproduce-13r1'
New-Item -ItemType Directory -Path $work -ErrorAction Stop
$url = 'jdbc:postgresql://127.0.0.1:57282/qfae_chain_test'
$env:QFAE_MARKET_DATA_BASE_URL = 'http://127.0.0.1:1'
$env:MAVEN_OPTS = '-Xmx380m -XX:ActiveProcessorCount=2'
$settings = @('-Duser.timezone=UTC','-DargLine=-Xmx560m -Duser.timezone=UTC -XX:ActiveProcessorCount=2',
    '-Dqfae.shadow.kafka-test=true','-Dqfae.chain.projection-test=true',"-Dqfae.chain.jdbc-url=$url",
    '-Pequivalent-work-codecs','-Dbench.smile-test=true','-Dqfae.batch2.benchmark=true',
    '-Dqfae.batch3.benchmark=true','-Dqfae.shadow.load-test=true','-Dqfae.shadow.load-rate=1000',
    '-Dqfae.shadow.load-count=2000','-Disolated.outbox.repository.confirm-disposable=true')
foreach ($role in 'trigger','outbox') {
    $settings += @("-Disolated.$role.repository.test=true",
        "-Disolated.$role.repository.jdbc-url=jdbc:postgresql://127.0.0.1:57281/analytics_trigger_test",
        "-Disolated.$role.repository.username=$env:FIXTURE_USER",
        "-Disolated.$role.repository.password=$env:FIXTURE_PASSWORD")
}
mvn -o -B @settings clean verify
if ($LASTEXITCODE) { throw 'Regression failure' }
python -B "$c/regression.py"
python -B "$c/rehearse.py" "$work/packaged"
python -B "$c/identity.py" "$work/packaged/candidate"
python -B "$c/numerics.py" "$work/packaged" $original10Scratch $original12Scratch
```

The last command needs the earlier QFAE-10 baseline directory and packages and the original QFAE-12 libs and before.log. See their original procedures. Keep assertions enabled. Use [the queued control](../VYT-E2E-QFAE-13/run.md#queued-controls) with this candidate. Set the probe directory to `$work/packaged/candidate`. For the old book and takeover witnesses invoke the new script by absolute path **from the baseline checkout**, with a fresh scratch destination and `--before`. The script selects that checkout's QFAE package and uses the unchanged MBDC publisher. The deliberately short timeout is a failure injection. A fast assignment may beat the injection. Report the actual outcome. Do not classify an exit as a false success without absent projection.

[rehearse.py](checks/rehearse.py) reuses the actual MBDC SQL producer and published V13 fixture generator. NativeBook then serializes synthetic observations through the packaged journal. A separate child JAR runs the history worker and the CLI witness. Recovery interrupts the worker after Kafka commit while a disposable projection lock is held. Recover without resending. Replay the position rewind and verify no new financial effects. Exact bytes, as-known views and rolled-back acknowledgement gaps are asserted. All observations, digests, roots and generated keys are synthetic.

## Capacity

Use the published [mixed setup](../VYT-E2E-QFAE-13/run.md#routing-and-financial-obligations) for the fixture and R2 extensions. Redate only synthetic inputs using the original helper and keep the same day for A/B. Set `$fixture` to the directory containing fixture.json and the normalized feed. Keep the control's 11-token roster, timezone, clocks, shard assignments, 25 s automatic and 58 s explicit deadlines.

```powershell
$cp = "$work/packaged/candidate/args"
python -B "$r/extensions.py" "$work/more"
$env:PROFILE = 'compressed'
$env:WITNESS_INSTANCES = '2'
$env:CADENCE = '2'
$env:SLOTS = '48'
python -B "$c/capacity.py" "$work/two" $fixture $cp "$work/more" $url auto1000 2>&1 |
    Out-File -Encoding utf8 "$work/two.log"
python -B "$c/audit_marks.py" "$work/two" $fixture 1000 2 48
python -B "$c/report.py" $work $fixture | Out-File -Encoding utf8 "$work/episodes.tsv"
python -B "$c/ledger.py" $work "$work/episodes.tsv" $fixture
```

Use Python stdout bytes or UTF-8 without BOM when saving TSV. Record each driver exit code. Each episode needs a unique directory name and matching log. Use the slots, cadence and rate in [episodes](episodes.tsv) with slots equal to half the planned chain count. For automatic runs set the mode to auto followed by the intended rate. Set HOT=1 only for the 23-position weighted ATM cycle. OBSERVE_SECONDS extends the independent post-offer reader to a maximum of 32 seconds without changing financial deadlines. Default three seconds is the minimum observation tail. A deadline or outstanding observer can extend it further. Check both SQL counts and reader assertions. Do not equate snapshot counts with full payload verification.

For automatic controls unset PROFILE unless testing the candidate settings. Earlier instrumentation trials used WITNESS_POLL, WITNESS_BATCH and WITNESS_PACK in the driver before putting an equivalent bounded profile in the application. No WITNESS override is needed for the final compressed variant. Use mode `restart` with one active worker and one replacement for the interrupted trial. Use EXPLICIT_AUDIT=1 and PROFILE=compressed for the additional fixed-time readback before the original assertions. Both physical submissions per command remain mandatory. The audit wait is outside calculation and includes the last 58 s deadline. It cannot qualify any late result.

For JFR, record the selected disposable worker with JDK Flight Recorder profile settings, retain the UTC interval and worker assignment, and pass the recordings to [profiles.py](checks/profiles.py). JFR allocation weights are estimates. For the separate depth measurements compile the unchanged V13 DepthWitness in the probe directory and run with 1500, two processors and a 300 MiB heap. See [test scope](verification.md) for numerical totals and failure-injection observations.

## Read the evidence

The run names label measurement order, not permission states. single, two, standard2 and loss use the original package. memo, batch, poll and packed episodes are intermediate profiling comparisons. auto480, two480, five240, ten96, slow48, ten1000 and sustained exercise the instrumented performance path. pairFinal, oneFinal, hotATM, hotRepeat, high480, quietOne, quietTwo, match480, twenty1000, interruptFinal and auditFinal use the packaged application classes and opt-in transport. quietOne and quietTwo mean lower contention, without CPU isolation. hotRepeat and twenty1000 used OBSERVE_SECONDS=32.

For any new explicit readback save the stdout and exit code of `python -B "$c/audit_explicit.py" "$work/auditFinal" $fixture` to marksauditFinal.log. A nonzero outcome remains a failure. For each automatic row save the output from audit_marks.py to marks followed by its episode name and .log. Run `python -B "$c/marks_table.py" $work "$work/episodes.tsv"` after the episode report. The three error columns are absolute price, absolute IV and Greek error divided by max(1, absolute reference). A successful subset oracle does not qualify a missing business key. The full 96-chain gate still needs all 384 contract outputs.
