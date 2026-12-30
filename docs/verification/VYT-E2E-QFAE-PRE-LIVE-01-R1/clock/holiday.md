# Q2-ID-07. Earlier expiry with a cached holiday session

**Offline pass for the synthetic contract and calendar requirement.** [ExpiryProbe.java](ExpiryProbe.java) ran against the same release classes as the [session witnesses](sessions.md). [Observed output](holiday.txt) records the two expiry instants in UTC. The original PRE-LIVE-01 inventory remains unchanged.

The synthetic NIFTY call retained its UUID, Kite token 201, strike 25,000, lot 65 and tick 0.05. The E1 master changed from same-v1 to revised-v2 at 09:45 IST on 8 December 2026. Expiry moved from 9 December at 15:30 IST to 8 December at 15:30 IST. E2 retained the 15 December maturity. An old 9 December trading-day record deliberately stayed in the reference index, retrievable under the old binding. It did not match the revised binding.

* The managed refresh validator accepted the earlier recorded trading day against the revised pin once known. It rejected it a nanosecond before the recording time. When the calendar response for the holiday returned the previous trading session, that response could no longer support the old expiry. The older recorded response had supported it before the revision.
* The serialized and reloaded manifest contained dated old and new master intervals. The earlier observation one nanosecond before the switch resolved to the old expiry. At the switch it resolved to the new one. E1 remained open through the final nanosecond before expiry. The exact expiry returned EXPIRED and a new zero-maturity chain request was rejected.
* In the production topology under TopologyTestDriver the 15:29 spot and E1 inputs produced premiums for the revised contract. The closed [15:29, 15:30) candle was the sole entry in the shard candle store. The next minute and the old holiday opening were journaled EXPIRED. Stale requests retaining the old future expiry at 15:30, 15:31 and the holiday at 09:16 all returned COHORT_UNAVAILABLE with zero financial outputs.

These are separate approved gates. ShadowReferenceRefresh checks a pinned expiry against recorded sessions. The topology needs the effective contract entries and exact routed expiry installed in its deployment manifest. The probe did not assert that rejecting the old calendar automatically rewrites a pinned master. It did not exercise a running HTTP poller, database refresh lease, epoch replacement or broker reassignment.

Use the same release classpath setup as [sessions.md](sessions.md), copy both probes to fresh scratch and run from there.

~~~powershell
$cp = [IO.File]::ReadAllText($releaseArgs).Split('"')[1]
javac -J-Xmx128m -J-XX:ActiveProcessorCount=1 -proc:none -cp $cp -d session SessionProbe.java ExpiryProbe.java
java -ea -Xmx200m -XX:ActiveProcessorCount=1 -cp "session;$cp" com.qfae.ingestion.shadow.ExpiryProbe "$PWD/holiday-state"
~~~
