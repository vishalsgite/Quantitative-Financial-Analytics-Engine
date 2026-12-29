# Reproduce on private disposable resources

Use [QFAE-06 gates](../VYT-E2E-QFAE-06/run.md), [QFAE-07 classpath](../VYT-E2E-QFAE-07/run.md) and [QFAE-09 example instructions](../VYT-E2E-QFAE-09/evidence.md). Run at the QFAE repository root. Use Java 21, two active processors, UTC, Maven offline with populated cache, isolated PostgreSQL 17 trigger and outbox test database and PostgreSQL 16 with TimescaleDB for chain and application tests. Loopback only. Embedded KRaft is started by tests. Strip live service environment variables. Set market-data, external Kafka and Redis addresses to unused loopback ports. Never use an operational database. These flags allow disposable test schemas.

```powershell
$env:MAVEN_OPTS = '-Xmx380m -XX:ActiveProcessorCount=2'
$env:QFAE_MARKET_DATA_BASE_URL = 'http://127.0.0.1:1'
$env:KAFKA_BOOTSTRAP_SERVERS = '127.0.0.1:1'
$env:REDIS_HOST = '127.0.0.1'
$env:REDIS_PORT = '1'
$gates = @('-o','-B','-Duser.timezone=UTC','-DargLine=-Xmx560m -Duser.timezone=UTC -XX:ActiveProcessorCount=2',
 '-Dqfae.shadow.kafka-test=true','-Dqfae.chain.projection-test=true',"-Dqfae.chain.jdbc-url=$isolatedChainJdbc",
 '-Pequivalent-work-codecs','-Dbench.smile-test=true','-Dqfae.batch2.benchmark=true','-Dqfae.batch3.benchmark=true',
 '-Dqfae.shadow.load-test=true','-Dqfae.shadow.load-rate=1000','-Dqfae.shadow.load-count=2000',
 '-Disolated.outbox.repository.confirm-disposable=true')
foreach ($kind in 'outbox','trigger') {
 $gates += @("-Disolated.$kind.repository.test=true","-Disolated.$kind.repository.jdbc-url=$isolatedTriggerJdbc",
   "-Disolated.$kind.repository.username=$fixtureUser","-Disolated.$kind.repository.password=$fixturePassword")
}
mvn @gates clean verify
if ($LASTEXITCODE) { throw 'verification failed' }
$base = 'docs/verification'
$here = "$base/VYT-E2E-QFAE-10/checks"
$old = "$base/VYT-E2E-QFAE-09/checks"
$risk = "$base/VYT-E2E-QFAE-08/checks"
$adv = "$base/VYT-E2E-QFAE-07/checks"
python -B "$here/regression.py"
```

The chain fixture uses a local trust connection to qfae_chain_test as expected by HistoryRehearsal. Provide a fresh scratch directory $scratch, fresh $probeDir, packaged $jar and classpath argument file $argsFile with -cp and one quoted classpath containing $probeDir, target/test-classes, extracted BOOT-INF/classes and test dependencies. For the unmodified baseline, run only Findings.java using the baseline JAR and its original tests in a separate clean build. Keep all synthetic captures and process logs in ignored scratch. For the candidate use the following from the same tested build. Use a fresh directory per rehearsal. The example file argument is optional.

```powershell
$out = "$scratch/verified"
$matched = "$scratch/baseline"
$package = 'com.qfae.ingestion.shadow'
$flags = @('-Xmx550m','-XX:ActiveProcessorCount=2',"@$argsFile")
java @flags "$package.HistoryRehearsal" $out $jar $isolatedChainJdbc analytics
java @flags "$package.HistoryRehearsal" $matched $jar $isolatedChainJdbc exchange
javac -proc:none "@$argsFile" -d $probeDir "$here/Findings.java" "$here/StudyProbe.java" "$here/Causality.java" "$risk/GreekProbe.java" "$old/ExchangeProbe.java" "$adv/Horizons.java"
java @flags "$package.Findings" | Set-Content -Encoding ascii "$scratch/testcandidate.log"
java @flags "$package.Causality"
java @flags "$package.StudyProbe" $scratch
java @flags "$package.GreekProbe" $out
java @flags "$package.AdvancedTest" $out
java @flags "$package.Horizons" $out
java @flags "$package.ExchangeProbe" $out $exampleFile
python -B "$adv/volatility.py" $out
python -B "$risk/greeks.py" $out
python -B "$old/exchange.py" $out
python -B "$here/reference.py" $scratch $out $matched
```

Check every exit status. Python assertions must be enabled. Tested with Python 3.12, TA-Lib 0.8.4, NumPy 2.6.0, SciPy 1.18.1, pandas 3.1.2, statsmodels 0.15.0, ARCH 9.0.0 and mpmath 1.3.0. Use one BLAS thread. The packaged application limits, request and observational data are created by StudyTest.job and HistoryRehearsal. No live market input or external account is needed. The ledger compares every earlier test by exact class and case name. Hash sorted relative paths in src, .mvn and pom.xml using SHA-256 after replacing CRLF with LF. Each ledger row is lowercase file hash, two spaces, relative path with forward slashes, then LF. Hash the UTF-8 ledger. The source hash excludes this documentation and the probe classes.
