# 17–18 · Regression and configuration rehearsal

Java 21 on Windows, offline Maven cache, Python 3.12 with mpmath, SciPy and NumPy for independent controls only. Use clean environments without broker credentials. Run commands at repository root. Supply fresh disposable loopback PostgreSQL with database qfae_chain_test and qfae_application_test, a separate isolated analytics_trigger_test instance and disposable test-only credentials. Both role creation and schema creation are used. Do not point at a shared cluster. The packaged MBDC harness additionally requires Docker with the isolated images from MBDC 10A-R1. Keep all scratch paths outside checkouts.

```powershell
$d = 'docs/verification/VYT-E2E-QFAE-01-R1/checks'
$v = 'docs/verification/VYT-E2E-QFAE-01/checks'
$chain = "jdbc:postgresql://127.0.0.1:$pgPort/qfae_chain_test"
$app = "jdbc:postgresql://127.0.0.1:$pgPort/qfae_application_test"
$db = "jdbc:postgresql://127.0.0.1:$otherPort/analytics_trigger_test"
mvn -o -B "-Duser.timezone=UTC" "-DargLine=-Xmx560m -Duser.timezone=UTC -XX:ActiveProcessorCount=2" `
 "-Dqfae.shadow.kafka-test=true" "-Dqfae.chain.projection-test=true" "-Dqfae.chain.jdbc-url=$chain" `
 -Pequivalent-work-codecs "-Dbench.smile-test=true" "-Dqfae.batch2.benchmark=true" "-Dqfae.batch3.benchmark=true" `
 "-Dqfae.shadow.load-test=true" "-Dqfae.shadow.load-rate=1000" "-Dqfae.shadow.load-count=2000" `
 "-Disolated.outbox.repository.confirm-disposable=true" `
 "-Disolated.outbox.repository.test=true" "-Disolated.outbox.repository.jdbc-url=$db" `
 "-Disolated.outbox.repository.username=postgres" "-Disolated.outbox.repository.password=$synthetic" `
 "-Disolated.trigger.repository.test=true" "-Disolated.trigger.repository.jdbc-url=$db" `
 "-Disolated.trigger.repository.username=postgres" "-Disolated.trigger.repository.password=$synthetic" clean verify
$jar = (Get-ChildItem target/*.jar).FullName
python -B "$v/verify.py" "$tmp/cert" $combined $handoff $app $jar
python -B "$d/continuous.py" $mbdc $day $bssJar "$tmp/bridge" $app
python -B "$d/financial.py" "$tmp/bridge/review"
python -B "$d/revisions.py" "$tmp/bridge/review"
python -B "$d/projection.py" "$tmp/extended" "$tmp/cert/args"
python -B "$d/broker.py" "$tmp/kraft" "$tmp/cert/args" $chain
python -B "$d/broker.py" "$tmp/kraftArchive" "$tmp/cert/args" $chain archive
python -B "$d/realized.py" "$tmp/rv" "$tmp/cert/args" $chain
python -B "$d/advancing.py" "$tmp/moving" "$tmp/cert/args" 18000 300
mvn -o -B "-DargLine=-Xmx880m -Duser.timezone=UTC -XX:ActiveProcessorCount=6" "-Dtest=ShadowLoadTest" `
 "-Dqfae.shadow.load-test=true" "-Dqfae.shadow.load-count=60000" "-Dqfae.shadow.load-rate=1000" test
```

For the external MBDC scratch **day**, follow the [MBDC 10A rehearsal](https://github.com/vishalsgite/Market-Broker-Data-Cluster/tree/938fa0aad44da4fac7c3e92a353e0bb0a0c5a383/docs/verification/VYT-E2E-10A/rehearsal). Use its extracted packaged classes and test classpath. Supply the [BSS package](https://github.com/vishalsgite/broker-session-service/commit/a1627817bb70687baaa6c0c75440fd03292a1cab). Only the supplementary verify.py run needs the synthetic combined and handoff files from the [previous checks](../VYT-E2E-QFAE-01/checks/). continuous.py generates fresh input from the enlarged master. It compiles temporary witnesses in the external path, copies the SQL migration inputs there and starts a child with the upstream archive review fixture. Keep the original package classes and test dependencies on the supplied classpath. File signals carry only coordination data, including review identifiers. Each application reads financial notices from Kafka. The application and fixture traffic stay local. The new broker.py starts and kills only its own child process. After the continuous check, use a fresh psql connection to qfae_application_test, select the generated bridge schema from observer.log as search_path and run cold-read.sql. Expect 42 comparisons, zero wrong, 11 eligible, then zero pending, 17 decisions, 17 positions and zero wrong.

Compile additional Java checks against the generated cert/args with javac -proc:none -encoding UTF-8 -d pointing to the cert directory. Run with java @args from that directory using the com.qfae.ingestion.shadow package. ColdCuts takes the absolute bridge/review path. HotCuts takes that path plus a new test state directory. Backlog takes bridge/review, a new scratch state directory and the absolute path to the compiled cert/args with the check classes on its classpath. Run a second time with a separate state path and fourth argument overload for the saturation check. Use another fresh state path and fourth argument overlap for the two-worker loss, reassignment and later rejoin check. It terminates only its own worker children. RequestFixture takes an example destination. Its optional second argument supplies the far ATM premium. Use 6 and 4.5 separately for the term cases. Run structures.py with the 6 case input, packaged JAR and new scratch directory to exercise fourteen additional signed sets. Run coordinates.py with the same three arguments and a different new scratch directory for the two-coordinate controls. Execute that example through the candidate JAR with -Dloader.main=com.qfae.ingestion.shadow.ResearchBatch -cp followed by the JAR, org.springframework.boot.loader.launch.PropertiesLauncher, input and new output. Compile RoleWitness and BrokerWitness together. Run RoleWitness with the chain URL against only the disposable instance. It creates a random schema and five temporary NOLOGIN session roles, starts a local KRaft broker, exercises restricted grants and cleans up those roles. LedgerWitness takes the MBDC handoff directory, chain URL and fresh test schema with the migration subset in BrokerWitness. Run overlap.sql in a separate test transaction with the same search path. Use SwitchWitness from the prior checks in the default package on bridge/transitions.tsv. GridWitness runs from repository root with the chain URL and its disposable schema migration list extended through V26. For the daily case, apply those same migrations to a new daily-prefixed schema, then run DailyWitness from repository root with the chain URL and schema, redirect stdout to a UTF-8 file, and supply that file to daily.py.

The final candidate clean run took 4 min 52 s. Surefire reported 84 suites, 274 occurrences, 273 passed, zero failures and errors, one skip. Comparison by exact class and method identity preserved all 259 prior occurrences and their results. The existing live-dependent loadsActualService1CandlesAndComputesRealizedVolatility remains skipped. Additions comprise WindowParityTest (7), RevisionQueueTest (3), SpecialistSessionTest (2), ShadowFoundationTest (1) and ResearchBatchTest (2). ProjectionProofTest additionally exercises an archived prefix inside an existing occurrence. Focused load and packaged results are separate. No production configuration was changed. The earlier clean run before adding the strict term calculation had 272 passes and one live skip. The short final 2,000-event gate had 1,831 journaled and 962 paired at last submission and all 2,000 paired after 0.611 seconds of drain. Full sustained results are separate in section 12.
