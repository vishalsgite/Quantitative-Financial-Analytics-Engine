# 20–21 · Recovery and packaged qualification

## Persistent boundaries

F.4/F.4R lost 16 normalized, 3 chain and 42 contract positions that an independent reader had witnessed committed. Those 61 remain unresolved. The broader 97 SQL-only records are a different population. Do not add them or reconstruct offsets. See the [original qualification](../../11-roadmap/NIFTY_F4_F4R_QUALIFICATION.md).

ProjectionProof now fences the SQL owner before verification, obtains Kafka topic identity, requires a zero start, replays read_committed to the claimed prefix and compares the ordered digest and SQL position. Offsets can skip aborted records and control batches. SQL ahead of broker end, a different topic incarnation, a changed prefix, lost beginning or acknowledged data absent from SQL blocks assignment. A crash after SQL commit can leave group progress behind. Resume only at the independently proven SQL successor. The owner lock and projection write share one transaction. Verification is per assignment. It cannot detect an unwitnessed missing tail beyond all surviving proofs or turn a broker acknowledgement into a power-loss guarantee.

ProjectionProofTest uses a disposable Kafka log, PostgreSQL and JVM exits 71 inside the SQL transaction and 72 after commit. It verifies rollback, successor restart before group acknowledgement, stale writer rejection, physical duplicate versus one logical effect, prefix faults and topic replacement. The original and next-day worker calculation agree. A scoped gap notice suppresses an overlapping head when known locally. ShadowKafkaRuntimeTest covers failed ingress, committed cut work, independent consumers, correction, withdrawal, owner changes and restoration with fresh state. ShadowLoadTest truncates a disposable input prefix and checks a DOWN result without offset reset. No destructive host test or lost-archive reconstruction was attempted.

## Reproduction

1. Use a fresh synthetic workspace. Run the [producer instructions](https://github.com/vishalsgite/Market-Broker-Data-Cluster/blob/938fa0aad44da4fac7c3e92a353e0bb0a0c5a383/docs/verification/VYT-E2E-10A-R1/13-INTEGRATION.md) through ProducerFixture. Preserve producer.jsonl and handoff. Use the same MBDC build and capture script together.
2. Follow [regression](23-25-REGRESSION.md) in the QFAE root. Prepare a separate empty disposable qfae_application_test on loopback with TimescaleDB and synthetic PostgreSQL access. The probe creates and drops a randomly named schema. No real configuration or credentials. Use Python with mpmath 1.3.0, NumPy 2.2.6 and SciPy 1.15.3 for independent verification only.
3. Run the following with new external scratch paths. Passing only the scratch directory runs numerical verification. Supplying the remaining arguments also checks the packaged classes against the build and starts the application.

```powershell
# $day is the fresh external MBDC rehearsal directory from step 1.
$jar = (Get-ChildItem target -Filter *.jar).FullName
$kcp = "@$day/args"
javac -proc:none -encoding UTF-8 -d $day $kcp docs/verification/VYT-E2E-QFAE-01/checks/KiteShapes.java
java "-Duser.timezone=UTC" "-Djava.net.preferIPv4Stack=true" $kcp KiteShapes "$day/shapes.jsonl"
$lines = [IO.File]::ReadAllLines("$producer/producer.jsonl") + [IO.File]::ReadAllLines("$day/shapes.jsonl")
[IO.File]::WriteAllLines("$day/combined.jsonl", $lines, [Text.UTF8Encoding]::new($false))
python -B docs/verification/VYT-E2E-QFAE-01/checks/verify.py $scratch "$day/combined.jsonl" "$handoff" "jdbc:postgresql://127.0.0.1:$port/qfae_application_test" "$jar"
```

The bridge replays producer evidence across isolated clusters. It preserves the Kite values, keys and timestamps. Dhan receipts and SQL notifications use captured JSON reserialization. Delivery coordinates on the second cluster are local. No direct shared production topic, concurrent live brokers or exchange continuity is implied.

## Observed final executions

The producer fixture and three application launches used independent disposable infrastructure. The loopback Kafka startup probe observed an available broker with no registered listeners and withheld readiness. The actual jar then passed readiness on all three worker starts. A committed legacy observer checked publisher and fallback. The private worker recorded ten Kite IDs with five accepted, four CLOCK_UNVERIFIED (one last-trade fallback and three missing) and one BAR_NOT_ELIGIBLE, preserving the corrected close and volume from 102/45 to 103/49. SQL retained 22 Dhan deliveries including three option legs and six specialist sides, plus eight notice identities. An aborted Kafka transaction contributed none.

On the second launch 60 SQL positions covered 30 identities. An abrupt stop after a flushed Kafka batch left 60 positions in SQL. Another batch arrived while stopped. The third worker brought the total to 120 physical positions, four per identity. A fresh read_committed scan compared every coordinate, wire and event key and found one logical observation per original ID, zero missing or duplicate effects. The hybrid selection and calendar were decoded separately. Windows reported the Kafka state-directory POSIX permission warning. Validate the target volume's access controls before deployment.

For the 500 chain cases, run this separate check after verify.py. It uses the same extracted jar classes and a different temporary PostgreSQL schema. Start from the QFAE root with the same scratch path.

```powershell
$cp = "@$scratch/args"
javac -proc:none -encoding UTF-8 $cp -d $scratch docs/verification/VYT-E2E-QFAE-01/checks/GridWitness.java
java -Xmx528m "-Duser.timezone=UTC" "-Djava.net.preferIPv4Stack=true" "-XX:ActiveProcessorCount=3" $cp com.qfae.ingestion.shadow.GridWitness "jdbc:postgresql://127.0.0.1:$port/qfae_chain_test"
```

GridWitness gives the synthetic universes disjoint identities and pins each six-leg capture independently before calculation. It reads all 500 committed inputs twice using the real ChainCutAnalytics worker, advances the calculation clock one day, then checks 1,000 committed output records, two per case. An independently connected JDBC reader verified every full payload, event/revision identity, formula, policy and financial outcome, 500 logical rows and 500 heads. The projector restarted, verified the prefix and returned the same results. Physical offsets include transaction markers. These captures are synthetic qualified cuts, separate from the ten MBDC records that contain no matched option universe. No synthetic option premium was assigned to those ten records.

## Additional identity and turnover controls

Use the same QFAE argument file and a new directory for the Streams state.

```powershell
javac -proc:none -encoding UTF-8 $cp -d $scratch docs/verification/VYT-E2E-QFAE-01/checks/BoundaryWitness.java
java -Xmx174m "-Duser.timezone=UTC" $cp com.qfae.ingestion.shadow.BoundaryWitness "$scratch/streams"
```

BoundaryWitness checks a holiday, 65-minute evening, changed lot, tick and expiration, ambiguous venue collision, equal-clock changes 107 → 211 → 107 with one exact retry and three retained effects. A nearest-spot shift 26000 → 26050 retained four shared legs. Both repricing identities held on these legs. The 5/6 cut was ineligible. Corrected PCR was 2, with five independent refusal conditions. The maximum signed 32-bit OI per leg converted exactly once at 25 units. Settlement minimum was 26000. Unattested or incomplete inputs withheld the aggregate.

## Independent source transitions

In the QFAE root, set $mbdc to the read-only MBDC checkout, $bss to its compatible packaged BSS jar and $transitions to a new external path. Reuse the extracted production classes from both rehearsals. The observer adds output taps to a scratch copy of HybridGatewayTest. The original broker, SQL and committed consumer assertions run unchanged.

```powershell
python -B docs/verification/VYT-E2E-QFAE-01/checks/switch.py $mbdc $day $bss $transitions
javac -proc:none -encoding UTF-8 $cp -d $scratch docs/verification/VYT-E2E-QFAE-01/checks/SwitchWitness.java
java -Xmx144m "-Duser.timezone=UTC" $cp SwitchWitness "$transitions/transitions.tsv"
```

The gateway ran both packaged BSS fixtures, the synthetic master with 30,007 members, the Spring gateway and real disposable storage and Kafka. Its original assertions passed (1/1). The consumer observer first needed the Java time module to compare complete Pick records. With that fixture fix it read 24 decision responses with 10 distinct IDs over 10 phases. The number of reads varies with the await loops. The independent checks use the last successful read at each phase and check temporal eligibility on every response.

The initial 100.25 Kite price and 5,000,000 Dhan OI were followed by suspended price with explicit zero OI. The 101.25 Dhan fallback had no volume. A heartbeat could not establish a counter. Restoration required a new Kite baseline, then distinct delivery with 1,000,000 cumulative volume and the same price. The 5,100,000 Dhan OI update retained receipt-only timing. Replay matched the earlier financial fields with no current authority. Both denial 806 and local withdrawal left Kite price and volume, no Dhan groups and no analytical grant. This proves the serialized handoff using QFAE's production decoder and the capture-time clock. The synthetic exercise did not run a continuous live consumer across all four processes.
