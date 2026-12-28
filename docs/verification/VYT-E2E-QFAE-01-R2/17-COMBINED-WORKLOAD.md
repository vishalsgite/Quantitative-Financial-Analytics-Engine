# Combined financial workloads

**PARTIAL overall.** A through C measure routing. D through K exercise financial calculation, recovery and correction on different populations. No combined rate is inferred by adding them. A journal receipt and two route decisions do not commit a valuation. A valuation requires an eligible obligation, membership and authority.

| Case | Workload | Independent observation | Verdict |
|---|---|---|---|
| A | 300/s advancing, 60 s | 17,937 / 17,924 complete by offer end. All 18,000 and 36,000 routes by deadline | PASS |
| B | Fixed 1,000/s, seven fresh launches | 57,440–58,440 complete by offer end. 60,000 and 120,000 by deadline each time | PASS |
| C | Moving 1,000/s, seven fresh launches | 57,935–59,740 complete by offer end. 60,000 and 120,000 by deadline each time | PASS |
| D | 192 unrestricted physical dispatches | 96 unique calculations and 384 exact option choices. Zero capacity refusals | PASS |
| E | 48 cuts per expiry over six near and two later contracts | 1,056 inputs from 11 tokens with two updates per second. 3,552 committed progress entries. Exact last equal-time inputs | PASS |
| F | Terminate after 572 broker inputs, then after 90 acknowledged dispatches | Six lifecycle records visible at second interruption. All 96 unique results after fresh worker startup, 384 matched choices | PASS |
| G | Two workers, reduce to one, restore to two in the unpaced burst | Group assignments checked for overlap. 96 calculated, 0 refused, 384 matched | PASS |
| H | Competing revision workers, redelivery, history, quarantine and withdrawal | Queue test saw 18 physical messages, 17 IDs. Separate bridge saw 17 IDs and ten specific predecessor withdrawals | PASS for tested causes |
| I | Spot, VIX, future, CE/PE, full books, equal times, OI, resetting volume and reference-only inputs | Price-less Dhan OI and denial could not originate a calculation. Backlog prices, bid quantity, OI, volume and source frame checked | PASS for fixtures |
| J | Packaged cadence, private projection, SQL and committed consumer | Six chain and 24 contract records. Two eligible chains and eight eligible contracts. Independent 24 prices and IVs and 192 Greeks | PASS for rehearsal |
| K | Committed inputs with outstanding work at termination | Verified broker and database restart and cold withdrawal delivery in the proof fixture. Separate worker-loss run covered calculation backlog | PASS for tested interruptions |

## Interpreting the clocks

The [per-trial ledger](checks/trials.tsv) includes p50, p95, p99, p99.9, maximum elapsed time, complete and outstanding identities, CPU, JVM allocation and GC, exit native commitment and state directory bytes. See [profiles](06-PROFILING-AND-ROOT-CAUSE.md) and [benchmark](07-PERFORMANCE-BEFORE-AFTER.md). The 90-second post-offer gate applies to A through C. All sixteen candidate attempts passed the route gate. The earlier R1 deadline failures remain part of the record.

The [extended backlog driver](checks/extensions.py) starts a committed reader before dispatch and times each logical key from its first offer through committed readback. It uses the R1 fixed business clock with advancing market events, paired equal timestamps and 58-second cut deadlines in that clock. Elapsed seconds below include observer overhead. They do not test production clock freshness through equivalent wall delays.

| Operation | p50 | p95 | p99 | p99.9 | Maximum | Total command including setup |
|---|---:|---:|---:|---:|---:|---:|
| Worker death and second replacement | 13.800 | 14.176 | 14.190 | 14.190 | 14.190 | 54.425 |
| Reassignment | 1.722 | 2.517 | 2.649 | 2.649 | 2.649 | 49.356 |

Worker JVMs use two visible processors and a 390 MiB heap cap each. These results include the full expected population. The SQL and revision clocks are reported in [OPS-09](13-OPS09.md). The mixed cases do not establish wall-clock freshness for a continuously replenished 1,000/s financial queue with restarts, adverse reference changes and simultaneous SQL projection. The later certified cohort below adds an elapsed SQL measure and a sampled allocation profile. Peak native memory under a continuously replenished financial workload remains unmeasured.

## Unpaced financial work with concurrent SQL

The [additional driver](checks/projected.py) runs the same dispatch and market population with two concurrent production ShadowChainProjection listeners and both topic proofs. A separate PostgreSQL connection starts observing before any cut is requested. Once output appears it requests listener replacement. Both prior owner IDs must change and both prefixes must be revalidated. The producer and worker continue. At completion, all committed JSON documents are compared by event identity with SQL, including ineligible outputs. An independent relational join checks every selected leg against its contract, chain revision, market and knowledge clocks, formula and configuration hash.

| Case | Committed at replacement signal | p50 / p95 / p99 / p99.9 / max Kafka s | First dispatch to all SQL s | First projection handler to verified SQL s | Overall command s |
|---|---:|---|---:|---:|---:|
| Two worker deaths | 1 | 14.252 / 14.624 / 14.640 / 14.640 / 14.640 | 17.395 | 5.295 | 49.837 |
| Disjoint worker reassignment | 3 | 1.818 / 2.671 / 2.721 / 2.721 / 2.721 | 11.335 | 10.465 | 57.838 |

Each run produced 96 matching chain and 384 contract documents, all 384 links verified, zero surplus rows, zero missing after drain, zero capacity refusals and zero incorrect serving promotions. In the first run the second worker died after 90 dispatcher acknowledgements and ten witnessed lifecycle records. The other run checked seven disjoint assignments with two members, one survivor and two members again. The [raw summary](checks/work.tsv) separates the four supplemented trials.

Elapsed time through independent SQL count and owner verification includes consumer assignment, stoppage, proof, commits and polling. Dividing 480 by the first-handler interval gives about 90.7 and 45.9 observed documents/s through those interruptions. These are end-to-end averages within a diagnostic burst. The final all-field comparisons occurred after that timing marker. No steady-state SQL throughput target has been qualified. The observers found no eligible output or eligible revision target for these uncertified diagnostic inputs. The smaller automatic control separately proves eligible results.

## Mixed offer with certified financial cuts

**PASS on the three final fixtures. PARTIAL for general sustained capacity.** Each one-minute sender used a prospective eleven-member roster, one observation per millisecond, with distinct frame positions for tied exchange times. Spot and the future fan out to both expiries. VIX is separate context. Each option goes only to its assigned expiry. This independently implies 60,000 acknowledged inputs, 60,000 committed journals, 65,455 required shard decisions and 201,820 progress records across all stages. These counts differ from the single-symbol benchmark.

For each of the first 48 market seconds, wait for the expected routes through that second, then submit both expiries twice to the actual admission listener. The feed continues independently. Preserve the original market, knowledge and market-plus-58-second deadline. The final twelve seconds continue the same feed without new due cuts. Rerouting or coalescing those 96 required identities would fail the test. Each run also replaces the two SQL projection owners after observing the first committed output. The production Streams worker supplies the analytical calculation, and a separate reader examines committed Kafka events and a fresh SQL connection. The listener and worker use real clocks and isolated synthetic identity, references and authority. The fixture drives the cut schedule. It does not replace the separate automatic cadence test.

| fb0369a7 | One-second submission range | Complete at 60 s | Peak outstanding | Last route s | Cut p50 / p95 / p99 / max s | Seen by 60 s | Max market to calculation / committed observation s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Uninterrupted | 986–1,013 | 56,004 | 5,558 | 65.710 | 13.251 / 20.761 / 23.498 / 23.498 | 82 | 24.927 / 24.964 |
| Cold reassignment | 988–1,017 | 59,668 | 15,807 | 60.678 | 23.346 / 41.480 / 41.808 / 41.808 | 34 | 48.051 / 48.102 |
| With worker profiling | 986–1,013 | 56,721 | 6,496 | 64.417 | 24.339 / 30.761 / 31.089 / 31.089 | 58 | 34.590 / 34.673 |

Cut latencies use first physical submission to independent committed read. The 99.9th percentile equals the maximum for 96 cuts. Market-to-observer uses scheduled elapsed offsets from the common origin. Calculation age is checked separately using each envelope's own Instants. All 96 were seen before their own market-plus-58 limit each time. All 192 admissions received a certificate from 56 successful position samples per run. No required result remained pending, no capacity refusal, no unexpected position and no duplicate analytical effect were observed. The entire output population per run was 96 eligible private chain documents and 384 eligible contracts. The last SQL observation was 61.377, 61.867 and 61.691 s from first dispatch respectively. Handler-to-readback averages including arrival gaps and transfer were 9.39, 11.91 and 9.83 documents/s. These are elapsed measurements over paced work, with final payload comparison outside the SQL marker.

In the interruption arm, 14,495 inputs were submitted and 12,775 had finished their routes when the process was stopped. The sender advanced to 22,499 before a new group member owned the source, after 8.002 s. Projection replacement started with six committed documents. All remaining requests, including old pending work, were reconciled. The clock continued advancing. [Detailed measurements](checks/mixed.tsv) include p99.9, CPU, GC, pre-GC heap, elapsed times, two independent ledger digests on the final trials, and state size after exit. Missing historical instrumentation stays blank. State bytes include both worker directories for interruption. Pre-GC heap is not peak native commitment.

### Earlier controls and failures

* mixedB used a diagnostic clock. All 96 results and 384 contracts were ineligible. certMixed4 was an isolated reader experiment and eligible1 ran 5431ec45. Both certified 192 physical requests without worker replacement. coldpilot tested initial proof grouping under interruption. pairedSteady confirmed the tightened predicate on 8d791cac. These controls are separate from the three final trials.
* [Four financial failures](checks/failed.tsv) retain every confirmed routing ledger and all available physical counters. certMixed2 ran the original proof reader, recovery1 added an interruption after the fetch bound, pairedRecovery stopped the scoped worker with a one-page index, and mixedProfile profiled that index under steady input. All had a failed financial acceptance check. The original observer stopped early, leaving some terminal outcomes unknown. See [root causes](04-DEFECTS-AND-REPRODUCTIONS.md). No successful run substitutes for an unknown historical outcome.
* The independent [financial checks](16-INDEPENDENT-MATHEMATICS.md) and [cold replay](11-HISTORICAL-EQUIVALENCE.tsv) were repeated for each final trial. Concurrent membership rewrites, review and correction storms and prolonged automatic cadence beyond this session remain unqualified.
