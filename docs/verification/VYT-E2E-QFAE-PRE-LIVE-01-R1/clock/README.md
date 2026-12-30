# Q2-CLOCK-32 and adjacent provider checks

The pinned candidate 9e4316135d2fc0ce334be487c02ecf3c704a1bc2 reproduced a QFAE decision defect. Synthetic times below use seconds relative to a common exchange clock. See [raw results](checks.txt) and [serialized before and after](selection.tsv).

| Input | Baseline | R1 |
| --- | --- | --- |
| PRICE 100 at 0, then 99 at −1 received at 0, then 102 at +1 | 100, WITHDRAW, 102 | 100, RETAINED 100, 102 |
| Three positions in one qualified Dhan capture | CLOCK_REGRESSION | 102 |
| Same capture with eligible secondary Kite 151 | fallback 151 | preferred 102 |
| Previous market cut −1, knowledge 0 | separate historical query | 99 |
| Current 102 after original age budget | STALE | STALE |

## Cause and boundary

ProviderPolicy had two independent vetoes. One veto rejected the entire prefix on a decrease in economic time in physical delivery order. The other withdrew an otherwise eligible predecessor when a smaller economic timestamp arrived separately. A clean exact-generation replay with valid clocks reproduced both without Kafka or database delay. The defect is independent of transaction timing.

A single exact source can now retain its latest continuous exchange PRICE when a later delivery contains an older exchange time. Receipt and knowledge must still be consistent with the delayed delivery. The original negative case in ProviderPolicyTest also reverses receipt time and remains withheld. The highest eligible exchange timestamp wins, with source position ordering equal timestamps. The original late fact survives in the reviewed evidence as LATE_PRICE. Retaining a quote never advances its timestamps. A conflicting retry at the accepted source position stays fenced even after withdrawal. An inactive decision cannot supply a quote. Current grants, field continuity, reference, generation, visibility, original age, expiry and candidate validity remain required. A changed policy or mode cannot inherit an earlier active selection.

The physical observation survives separately in the captured source and canonical history where applicable. A new decision can differ from a batch decision in predecessor, transition and change. A single snapshot has no prior movement. The incremental 100 to 102 change is +2. An exact retry returns the same decision identity. Consumers must deduplicate by identity. This leaves the existing bounded position map and adds at most one active predecessor and one diagnostic per delayed position. Counter and book eligibility retain their own clock rules.

The MBDC private field import evaluates the full supplied prefix. The approved Kite topology already chronologically indexes immutable quotes via ShardQuoteStore and resolves tied clocks using publisher and physical source coordinates. Its admitted provider checks still apply per quote. The reference ledger stores original deliveries and their positions independently. None of these paths promotes Dhan references into live pricing. A missing physical frame number alone cannot establish an instrument gap on a multiplexed feed. Continuity requires independent upstream evidence.

## Scope of supplementary outcomes

| Case | R1 witness | Boundary |
| --- | --- | --- |
| Q2-CLOCK-32 | Offline pass | All six batch permutations, split batches, prior JSON round-trip, original clock and authority guards, 46 explicit MBDC capture/mode comparisons. |
| Q2-CLOCK-33 | Offline pass | Equal-time 100, 101, 100 and the exact retry. Four journal deliveries produced three distinct timeline effects on both shards. |
| Q2-CLOCK-36 | Offline pass for explicit gap evidence | Frames 12 and 14 with missing 13 and continuity withdrawn gave UNPROVEN. Replacement unproven before and after a cold JVM. Explicit successor allowed only the new generation. Old gap delivery gave BINDING_MISMATCH, mixed capture AMBIGUOUS_SOURCE. |
| Q2-CLOCK-40 | Partial | Queued an older 97 as first message after losing hot state at 103. A new state directory restored 103 after rebalancing and processing the late message. No independent continuous alert subscriber during restoration. |
| Q2-AUTH-01, 19, 20 | Offline pass | Changing only provider or restoration predecessor conflicted. Changing issuer was untrusted. The malformed snapshot is atomic. No row in that snapshot is independently trusted. A separate approved root returned identical bytes after all three rejections. |
| Q2-AUTH-21 | Offline pass for reference consumption | Serialized FULL then OI_ONLY then CURRENT_REFERENCE. Raw OI changed 7 to 8, the OI-only event had no price, eligible analytical effects zero. PG17 retained two exact Dhan wire payloads and all three physical positions including redelivery. The hybrid witness ran through its own decoder. |
| Q2-AUTH-23 | Partial | Option OI revocation left inversion and book intact. All five unaffected decisions and 15 historical slices matched. No joined withdrawal of an existing live positioning or PCR publication was demonstrated. |
| Q2-AUTH-24 | Partial | A second JVM still denied 806 on two generations. Explicit restoration admitted the replacement only. No coordinated BSS, provider and QFAE restart. |
| Q2-AUTH-27 | Offline pass for analytical scopes | Same token and separate account grants, prices 100 and 103. No implicit second account grant. Mixing yielded AMBIGUOUS_SOURCE. These are simulated bindings. |
| Q2-AUTH-28 | Offline pass | Grant, denial, replay and stale restoration rejected or stayed denied until the approved successor. Verified after restart. |
| Q2-AUTH-33 | Partial | Same instrument and cut. Fresh 100, expired OI, no usable premium book, a valid specialist bid with expired ask, no paired midpoint and stale vendor delta. No combined downstream PCR publication. |
| Q2-AUTH-37 | Offline pass | Empty issuer decisions with all twelve research families requested. Six provider fields unavailable, zero usable bars out of 120, NO_ELIGIBLE_OPTIONS and no model comparisons, calibrations or densities. |

The reference, analytical import, routing and SQL checks exercise different established interfaces. The ledger uses simulated consumer records in actual PostgreSQL transactions. The routing experiment uses real disposable KRaft, the existing normalized MBDC tick envelope fixture and the production Streams topology. Two poll limits, separate versus grouped producer transactions, an aborted delivery, an actual peer join and departure and clean-directory restoration all preserved the economic selection across both shards. The reader independently enumerated committed journal positions. A cut one nanosecond before knowledge saw no quote. Input event availability was frozen, so the timings here establish no throughput or latency claim. No production credentials, provider rights or approved external market evidence were used.

## Reproduction in fresh scratch

Use Java 21 and the Maven test classpaths for the two QFAE builds, baseline and R1. The focused regression in the service is DelayedPriceTest alongside the existing provider tests. The recorded local focused runner invoked 16 no-argument test methods with assertions enabled. Full regression is covered in the parent record.

For the standalone checks, make a disposable copy of the synthetic QFAE-15 combined boundary fixture generated by [the existing packaged harness](../../VYT-E2E-QFAE-15/checks/packaged.py). Copy its packets directory as local, plus publish.log and wire.log. Do not work against the retained root. Copy [Bridge.java](../../VYT-E2E-QFAE-12A/checks/Bridge.java) and this directory's Java adapters into scratch. Use a separate MBDC classpath with the packaged 6bc1fb9537c72c5a9665abd0a3ebd56eb7ed47cb classes. In the following PowerShell sequence all classpaths include scratch. Put service classes before scratch when switching versions. The SQL step requires the isolated loopback PG17 database clock_test on a reserved test port in 57410 through 57419. It creates a unique schema and installs the candidate's V22 migration. Decommission the disposable cluster after the run.

~~~
javac -proc:none -cp $mbdc -d . ClockPublisher.java
java -ea -cp $mbdc com.marketdata.historical.qualified.ClockPublisher | Set-Content variants.txt -Encoding ascii
javac -proc:none -cp $candidate -d . Bridge.java ClockRead.java ClockAuthority.java ClockScope.java ClockNative.java ClockLedger.java QuoteTimeline.java
$pkg = "com.qfae.ingestion.shadow"
java -ea -cp $baseline "$pkg.ClockRead" | Set-Content pre.txt -Encoding ascii
java -ea -cp $candidate "$pkg.ClockRead" | Set-Content post.txt -Encoding ascii
python verify.py
java -ea -cp $candidate "$pkg.ClockAuthority" grants warm
java -ea -cp $candidate "$pkg.ClockAuthority" grants cold
java -ea -cp $candidate "$pkg.ClockScope" scopes warm
java -ea -cp $candidate "$pkg.ClockScope" scopes cold
java -ea -cp $candidate "$pkg.ClockLedger" scopes $port
java -ea -Xmx448m -XX:ActiveProcessorCount=2 -cp $candidate "$pkg.QuoteTimeline" 1 stream1
java -ea -Xmx448m -XX:ActiveProcessorCount=2 -cp $candidate "$pkg.QuoteTimeline" 64 stream64
~~~

A, B and C represent positions 12, 13 and 14 with values 100, 99 and 102. D and E conflict with B. F is future, G is a second same-time update, W is a withdrawal, O is OI-only, K is depth-only, N is a generation change and X is an account change. A native QUOTE with volume but no price failed producer validation as required. The independent VOLUME fact path is covered in the permanent tests. There is no manufactured native volume-only quote.

Preserved diagnostic history includes a failed initial edit where repeating a same-position conflict changed the decision. Separating the inactive conflict fence from the active quote fixed that case. Test adapter corrections covered a missing constructor argument, a rejected namespace prefix, a stale OI fixture index and a local Java method name collision. The initial report counter expected 44 rows before counting both account variants. The comparator now checks all 23 captures in both modes by exact key. None of these adjustments changed financial tolerances or the original scenario inventory.
