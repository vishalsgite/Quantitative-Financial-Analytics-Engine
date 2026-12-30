# Session discontinuity and split close witnesses

The R1 candidate had normalized build fingerprint `da55c6faf5bc1ae74f5f5c08962cea977fb4a54e53efcb53df408bbb3e1fa4a0`. [SessionProbe.java](SessionProbe.java) uses its compiled classes, the frozen synthetic test envelopes and Kafka Streams TopologyTestDriver with local state. The probe feeds serialized normalized ticks and closed candles through the ingress decoder, journal, router and shard stores, and issues explicit chain requests. Times below use Asia/Kolkata on 8 December 2026. [Recorded checks](sessions.txt) use UTC instants.

## Q2-ID-10

**Offline pass for the same-contract halt and resume.** The instrument is a synthetic NSE NFO call, token 201, strike 25,000, specification same-v1, tick 0.05, lot 65, expiry 15:30. Its canonical UUID, source, binding, terms and epoch remain unchanged. The schedule receives an open-ended HALT at 10:00 and a closed RESUME covering [10:00, 10:13) at 10:13.

| Economic time | Arrival | Observation | Required and observed result |
|---|---|---|---|
| 09:59:58 | same | 100 | Eligible before the interruption |
| 10:00:30 | 10:00:31 | 109 | Journal preserved 109 as OUTSIDE_SESSION |
| 09:59:59 | 10:13:00 | 101 | Eligible for its original time only, knowledge at 10:13 |
| 10:13:00 | same | Fresh spot 25,000 | Zero option legs despite that spot |
| 10:13:01 | same | 104, volume 1,050, OI 460 | New option input with no predecessor or counter change |
| 10:13:02 | same | 105, volume 1,057, OI 462 | Baseline at 10:13:01, volume +7, OI +2 |

The acceptance run used the unchanged policy. An additional sensitivity check extended only the external probe's age and baseline windows to 900 s so the 781 s old quote could still be retrieved. It appeared in outsideSession and remained absent from the leg set. This distinguishes the session check from a coincidental stale-quote exclusion.

## Q2-ID-08

**Offline pass for the split-session data and pricing distinction.** The independent fixture expects [09:15, 15:30) for spot and the expiring option and [09:15, 15:45) for the later call, token 301, expiry 15 December at 15:30. Both options use the same underlying. The driver submitted 390 closed one-minute candles per contract. It required 375 + 390 eligible keys, all matched by canonical ID and start time, plus 15 EXPIRED outcomes on E1. State was joined to the journal by immutable observation ID. Each retained key had the expected instrument, token and timeframe, with exact close, volume and open interest. E2 had premiums at 15:29:59. From 15:30 through 15:44 each of 15 new E2 quotes reached its own cut with an observed leg and no usable spot or calculated premium. E2 bars continued through 15:45.

The first grid adapter tried to read the optional volatility input in StoredBar.latest. That field is absent without an active volatility policy. The adapter failed after processing the grid and was corrected to use observationId and the actual window key. The first launch attempt also used a Windows path with unescaped backslashes in a Java argument file. The relative scratch classpath below avoids that launch error.

## Reproduction and limits

In an empty local scratch directory copy SessionProbe.java and provide the absolute R1 test and main classpath, including test resources and Kafka Streams test dependencies. Use Java 21 and a fresh local state path. In PowerShell, given the release Java argument file containing a quoted -cp line, run the following commands.

~~~powershell
$cp = [IO.File]::ReadAllText($releaseArgs).Split('"')[1]
javac -J-Xmx128m -J-XX:ActiveProcessorCount=1 -proc:none -cp $cp -d session SessionProbe.java
java -ea -Xmx200m -XX:ActiveProcessorCount=1 -cp "session;$cp" com.qfae.ingestion.shadow.SessionProbe "$PWD/session-state"
~~~

These assertions cover local topology behavior and financial abstention for declared synthetic calendars. The schedule was supplied to QFAE. No external calendar delivery, live halt announcement, broker commit, SQL transaction, cross-service corrective history or prefix-certified deployment was exercised here. Keep the original PRE-LIVE-01 inventory unchanged.
