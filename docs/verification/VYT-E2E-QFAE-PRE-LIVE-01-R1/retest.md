# Repeating the R1 checks

Work in new, short, isolated Windows paths. Keep the 836 kit, recovered evidence and both Git revisions read-only. Each invocation needs fresh schemas, topics and outputs. The adapter fixtures assume Java 21, Python 3.12 with the versions specified in [the math checks](math/README.md), the QFAE-10 scientific packages and QFAE-12 QuantLib overlay, the Maven dependencies of both revisions and a loopback-only environment. The extra harnesses use no real session. They need the original offline test adapters, the package and the six-service fixture manifest. No FE process needs to run.

## Identity and clean regression

1. Run the kit's check_kit.py and validate_results.py on the preserved results with --final. From the preserved evidence root run checks/verify.py. Compare every member of recovery-SHA256SUMS.txt to the recovered archive, including all evidence-package files. Reconcile IDs with the original CSV and the separate R1 dispositions.
2. Use fresh local clones of the pinned QFAE sources. The production and test inputs are the files under .mvn, src, and pom.xml in relative path order with LF-normalized bytes. Hash each with SHA-256. Hash the concatenation of lowercase digest, two spaces, forward-slash path and LF. No build dependency from a later revision is substituted.
3. Create disposable PostgreSQL databases at the original harness locations. The run used 127.0.0.1 port 57281 for analytics_trigger_test (PG17) and port 57282 for qfae_chain_test (PG16 with TimescaleDB). Confine test authentication to the isolated environment. Use the original evidence-package/checks/build.py flags with the equivalent-work-codecs profile, including chain projection, both isolated repositories, embedded Kafka, load, batch and smile controls. Configure the disposable market URL to loopback port 1. Run the following from a fresh workspace per checkout containing q, raw and the preserved build adapter. The build adapter clones q into second, so use second for the resulting classpath or equivalently run its Maven invocation directly in the isolated clone. Compare the full multiset of (class, method, outcome) in TEST-*.xml with evidence/tests.tsv. Verify each non-directory BOOT-INF/classes entry against target/classes before using the JAR.
4. Use the same local MBDC sibling as the original manifest via a read-only reference. Form quoted JVM argument files with the test-classes, classes and dependency classpath from each build. Keep paths absolute. Follow the check-specific instructions in [history](history/README.md), [OI](history/units.md), [clocks](clock/README.md), [sessions](clock/sessions.md) and [math](math/README.md). The external bundle contains the R1 runner scripts for the original host layout. Set their local root and classpath references for a different host. No deployment settings belong in this repository.

## R1 external runner sequence

The harness directory is separate from the Git tree. In its fresh copy, ledger.py sets the original run root, the writable scratch root and the checkout used for fingerprinting. Recreate the old offline layout with the original kit, its evidence-package as out, q at the original revision, publisher/args and candidate/args at their original classpaths, and metrics/wire containing the compiled original Overnight, ProjectConflict and FieldAccept witnesses and their frozen synthetic inputs. The original raw committed bytes are required for the preserved conflict pair. Use an empty subdirectory with q at R1, out/checks and out/metrics copied from the original package, raw and stamps empty, the disposable dependencies in libs and a local reference to MBDC. The source status and every completed external command are recorded separately. Run once per empty directory.

~~~powershell
python -B build.py release
python -B regression.py release
python -B suite.py prep prices tamper gen raw fields edge gap notice REGULAR DECLINE extra curve fit close
python -B probes.py extra overnight math
python -B probes.py benchmark
python -B pack.py prep
python -B midnight.py launch1
python -B pack.py pack1 packday1 packstressday1 packlong1
python -B probes.py days
python -B suite.py cold numbers
python -B suite.py combined metrics fe
python -B quiet.py prep
python -B quiet.py
~~~

The independent tests can run sequentially. Do not infer success from suite.py termination. It continues after individual failures. Inspect exit codes, expected files and assertion outputs. The baseline duplicate-strike probe prints INTERIOR_ONLY. The candidate negative control must reject with INVALID_OR_DUPLICATE_STRIKE. The distributed runner in the bundle checks the specific rejection. To repeat the baseline overnight comparison, run edge.py base1 from the outer working directory with the baseline args and preserved raw pairs. For the new candidate, each of eight JVMs runs both revisions, one process creates inputs and seven subsequently read them. Compare complete byte arrays and require decoding to agree with the original. Test changed value, knowledge, revision, authority and provenance both before and after the initial SQL projection. Use the bundled Midnight adapter or its generating script with the original paths/Probe.java helper. The packaged test requires three separate worker exits and verifies every output against a read-committed Kafka consumer and SQL. A regenerated legacy byte order different from the persisted one must still conflict. Replay retained bytes for the same digest.

The numerical reference driver uses the preserved checks/run.py, which adjusts sibling and Python import paths only. The 10–12 drivers retain their original tolerances and point-in-time fixtures. For DAY and long session checks, compare the selected ordered financial rows with the matching original JSONL, then run the independent premium, timing and jump calculations. The runner calls the assertion portion of longgrade.py and stops before its original campaign result writer. Keep original ledgers immutable. Review [R2](R2.md) separately for the unmodified load obligations.

## Interpreting failures

An intentionally short takeover may terminate with unfinished work. Confirm the failure status and durable pending work, then require independent completion without resubmitting the command. Verify permanent rejection of an oversized payload and compare accepted original, corrected and withdrawn outputs by digest. Confirm missing output cannot become current through an older revision. A recovery or replay pass at this boundary does not certify one-minute operational availability. Re-run on an independent host before operational acceptance.
