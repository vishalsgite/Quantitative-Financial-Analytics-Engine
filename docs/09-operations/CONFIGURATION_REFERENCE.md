# Existing configuration and verification

## Configuration quick reference

Defaults below come from the [base YAML](../../src/main/resources/application.yaml), [worker profile](../../src/main/resources/application-shadow-worker.yaml) and [startup validator](../../src/main/java/com/qfae/ingestion/shadow/ShadowConfiguration.java). Keep private contract identifiers, broker topic pins and credentials in the operator environment.

| Setting | Default and intended use |
| --- | --- |
| Base/default profile | Legacy serves `analytics.*`; pricing defaults to BSM and legacy skew/trigger settings remain profile-specific. `nifty-first` includes `shadow-worker`, disables legacy live listeners and triggers, and selects `qfae.shadow.deployment-policy=SINGLE_UNDERLYING`. Generic shadow deployments default to `GENERIC`. |
| `qfae.shadow.bootstrap-servers`, `namespace`, `manifest` | Brokers and manifest are required for shadow. Namespace default `qfae-shadow`; worker profile takes `KAFKA_BOOTSTRAP_SERVERS` and mounts `/etc/qfae/shadow-manifest.json` by default. |
| `qfae.shadow.state-directory`, `threads` | Default `./.qfae-streams`; the worker profile uses `/var/lib/qfae/streams`. One Stream thread by default, 1–8 valid. Give every worker a distinct state directory. |
| `qfae.shadow.quote-history`, `dedup-retention`, `topic-budget-bytes` | 32 rows per timeline (1–64), one hour (1 minute–2 days), and 4 GiB byte budget (minimum 1 MiB). Startup checks storage/retention and exact assignment under the named epoch. |
| `qfae.shadow.bootstrap-from-earliest`, `source-topics` | Earliest bootstrap disabled by default. Topics default to normalized ticks, 1m/5m/15m candles and candle corrections. Use unique supported names and pinned topic IDs; follow the empty-input/retained-position checks. |
| Manifest | `epoch`, `partitions`, `strikeBucketWidth`, `placements`, effective `references`, `topicIds`, `autoCuts`, optional `volatilityWindows` and `ivHistory`, and required `liveScope` for NIFTY-first. Exact expiry includes exchange, segment and UTC instant. Automatic cadence is 2–30 whole seconds. |
| Reference and candle evidence | Refresh and candle-evidence are opt-in. Rate freshness defaults to 168 hours, lease to 2 minutes and refresh cadence to 15 seconds. The worker profile defaults reference acquisition off. Enable the intended roles explicitly and keep reference evidence aligned with each cut. |
| External dependencies | `qfae.upstream.market-data-service.base-url` and `api-token` use `QFAE_MARKET_DATA_BASE_URL` and `QFAE_SERVICE1_API_TOKEN`. Use existing Spring datasource/Kafka/Redis keys. The manifest endpoint check precedes epoch pin and does not move source offsets. |
| SQL projector | Opt in with `qfae.shadow.chain-projection-enabled=true` and set `qfae.shadow.chain-projection-topic` to the private chain topic ending in `.v2-chain`. The chain and contract readers use separate read-committed groups. |

## NIFTY-first shadow deployment

Use the following [controlled test](#controlled-nifty-market-data-test) only after the targeted readiness prerequisites are met.

Select `nifty-first` through `SPRING_PROFILES_ACTIVE` or set `QFAE_SHADOW_PROFILES=nifty-first` for the shadow-worker Compose file. The profile brings in `shadow-worker`, whose defaults enable causal cuts and disable legacy live processing. Mount a new private deployment manifest, supply its broker topic pins and prepare its epoch and state using the same procedure as for other exact-domain workers. Choose partitions, strike buckets, expiry placement and worker count independently of the logical scope. Keep the prior epoch and offsets available for rollback under the existing authority runbook.

The pinned manifest requires `liveScope.underlyings`, a map of canonical spot symbols to their authoritative instrument UUIDs. `liveScope.context` uses the same shape for shared benchmarks such as India VIX. Set `liveScope.futures` to match the planned subscription policy. Complete the existing reference entries, exact-expiry placements, automatic schedules and applicable volatility windows for those instruments. The validator rejects missing spot or context evidence, derivatives of disabled underlyings, unconfigured option domains and incomplete or unexpected schedules. Use existing master and effective reference evidence for IDs, symbols, expiries, rates and sessions. Every original source, journal and context partition remains in the proof. VIX keeps its own identity and can supply context to policies that declare that dependency.

Use the existing managed reference configuration for a live qualification. The one-worker profile still defaults to no reference acquisition. Designate a single acquisition role for its epoch and keep the matching reference policy and evidence on all workers. The synthetic rates and carry policies used in the benchmark are fixture inputs.

Mount the same immutable file into MBDC using `docker-compose.nifty-first.yml` and `MBDC_LIVE_SCOPE_MANIFEST_PATH`. Point QFAE's existing Service 1 URL and bearer-token settings at the active gateway. During restricted startup, QFAE reads the authenticated MBDC `/api/v1/subscriptions/live-scope` response and requires its active-gateway flag, restriction flag, matching deployment policy and SHA-256 of the exact manifest bytes. QFAE checks these before its SQL epoch pin and Kafka startup. A historical gateway, missing endpoint, stale pin or differently formatted file prevents startup.

For the controlled test, subscribe to the entire bounded manifest cohort once the primary spot context is available. ATM movement changes analytics within that cohort and does not replace the subscriber set. At exact expiry the gateway drops the expired contract and QFAE stops admitting expiry cuts for that domain. A pre-pinned replacement becomes selectable when its recorded effective and knowledge times permit. For a strike or expiry outside the file, prepare a new coordinated manifest and routing epoch. Keep dynamic membership by analytical cut as a separate design gate.

## Single-underlying deployment preflight

The MBDC overlay sets `marketdata.subscription.selection.universe.deployment-policy=SINGLE_UNDERLYING`. The QFAE profile sets `qfae.shadow.deployment-policy=SINGLE_UNDERLYING` and requires restricted shadow without legacy listeners or triggers. The same mounted JSON must set `liveScope.deploymentPolicy` to `SINGLE_UNDERLYING`. Earlier scoped manifests without the field remain compatible under `GENERIC`.

1. Resolve the primary and India VIX in the current MBDC instrument master. Obtain the canonical ID, provider token, symbol, venue and segment from the recorded provider mapping. Set one primary in `liveScope.underlyings` and exactly `INDIA VIX` in `liveScope.context`. Use its own spot binding. Select NIFTY 50 as the primary for this release.
2. Select the bounded set of CE/PE strikes and futures the operator intends to observe throughout the session. Include only supported effective Kite bindings and one token per canonical instrument. Use recorded contract specs for lot/tick and actual UTC expiries from authoritative evidence in the India trading calendar. Use MBDC's active master and derivative-chain reads, observed contract specifications, verified calendar sessions and latest-applicable rate lookup. [MBDC REST contract](https://github.com/vishal-gite/market-data-service/blob/main/docs/06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md) Use the provider venue and segment without relabeling them. Keep the manifest at or below the gateway policy's 44-option and 48-total default caps and its two expiry caps. If the real instrument master, specifications or calendar evidence are unavailable, stop preparation until they are available.
3. Add matching exact-expiry shard placements and automatic schedules for every pinned option domain. Use original source and private topic UUID pins, approved session windows, actual recorded rate series and carry evidence. Mount identical read-only bytes. Configure one reference acquisition role using the existing managed reference settings, and enable the existing projector with its private chain topic. Give QFAE a separate state directory and verify the expected epoch and retained offsets.
4. Validate merged Compose configuration locally with `docker compose config --quiet` using the repository's documented overlays and local operator variables. No provider connection is needed. Check the gateway's role, policy and manifest digest before starting QFAE. Verify migrations and the shadow worker and projector readiness against the intended local infrastructure. In a later owner-approved session, compare the socket's enrollment and actual market packets against the bounded pinned set.
5. For a future BANKNIFTY qualification, override the primary and spot/benchmark mappings in external MBDC configuration, prepare the corresponding private manifest and deploy it with a compatible epoch using the same artifacts. The 3P fixtures exercise the configuration and manifest paths without live activation.

A valid manifest declares eligible membership. Fresh wire evidence and the full retained causal proof are still required for complete analytics at a cut. Absent or stale member quotes remain visible as missing evidence and are never removed from the expected cohort merely to improve coverage.

## Controlled NIFTY market-data test

This is a future, owner-authorized market-data-only session. The selected topology is one restricted MBDC gateway, one QFAE shadow worker, Kafka and an independent PostgreSQL projector, with Redis and historical services in their existing roles. No order endpoints or automated broker login are part of the run.

### Before opening the feed

1. Complete the [single-underlying preflight](#single-underlying-deployment-preflight). Review the [release ledger](../11-roadmap/EXECUTION_TRACKER.md#controlled-live-test-gates). Review the packet, fixed-cohort and cold-reconnect fixture evidence. Confirm authoritative live reference inputs are prepared and the isolated infrastructure is ready. Agree how expected contracts, eligible revisions and incomplete obligations will be counted before setting thresholds. The prior 48/s zero-eligible case and partial W04 recovery remain candidate workloads.
2. Build the pinned service images, provision isolated broker topics/groups, apply MBDC migrations and QFAE V1–V19, enable the private SQL projector, configure service URLs, storage and secret injection, and verify health and disk/retention budgets. Confirm that no incumbent gateway or shadow worker owns the target live epoch. Record intended application/group IDs and original offsets. Avoid concurrent provider, multi-underlying or performance experiments.
3. From authoritative mappings and reference evidence, prepare one immutable shared manifest with NIFTY 50 and India VIX spot UUIDs, configured futures/options, exact effective expiry instants, strike bucket placement, reference/IV/window policies and topic UUID pins. Cover the intended ATM movement and roll boundary. Inspect the gateway and QFAE configuration and compare the SHA-256 of the mounted bytes. Do not copy real manifests or session values into the evidence bundle.

### Start, observe and reconcile

4. Start one restricted gateway with MBDC's Compose overlay. Wait for the V45 owner claim and the authenticated scope endpoint to report `gateway=true`, `restricted=true`, `deploymentPolicy=SINGLE_UNDERLYING` and the agreed digest. The owner performs the existing Kite browser login manually if required. Do not invoke order routes. Reconcile after the first eligible spot tick if needed and capture the actual active/dispatched set plus observed per-instrument arrivals. Confirm no BANKNIFTY or unsupported identities traverse the live flow.
5. Start QFAE with `QFAE_SHADOW_PROFILES=nifty-first` and the shared file. Verify its DB epoch pin, Streams readiness, projector group assignment, admitted session evidence and effective risk-free rate freshness before recording the observation window. Leave legacy serving authority and Service 3 consumption unchanged.
6. Capture actual packet mode by instrument and verify exchange-time provenance, quote age, OI/volume and depth where required. Compare 2xx health and subscription ledger records with observed frames and Kafka source coordinates. Eligible quotes require actual timing evidence, so a downgraded or incomplete packet must remain ineligible for calculations requiring the absent fields.
7. Reconcile acknowledged source records, dispositions and required routes, certificate outcomes, eligible chain and same-revision child outputs, and SQL materialization/observed prefix. Count partial, withheld and missed obligations separately. Measure offer-window completion, drain, latency percentiles and sample sizes, lag, retries, CPU, memory, GC and state/IO. Record quote freshness, coherent-cut timing and projection visibility separately. The receipt ledger is not a forecast or full exchange-coverage guarantee.
8. Observe an ATM move and a coordinated reconnect. Verify that the pinned strike set stays fixed and that restored instruments, including those skipped while context was cold, receive fresh data. Check an expiry transition only when the window and evidence cover it. Record expected/actual active contracts, correction identity, gateway owner, source positions, restored-prefix continuity and eligible recovery. Report uncovered cases rather than forcing topics or offsets.

### Stop and record

9. Close the observation window and capture final offsets and covered obligations before stopping private readers. Drain projection separately, then stop the controlled gateway under the [MBDC fence and replacement procedure](https://github.com/vishal-gite/market-data-service/blob/main/docs/09-operations/RUNBOOKS.md#single-live-gateway-and-historical-replicas). Retain volumes, topics and offsets. Clear a gateway claim only for a separately authorized, externally fenced replacement.
10. Store manifests, session details and raw data in the approved private location. Share only revision and policy hashes, sanitized operational outputs, bounded aggregate metrics and reproducible fixture descriptions. Keep failed, partial and unobserved gates open.

## Automatic admission and recovery



The existing whole-second `cadenceSeconds` policy accepts 2 through 30 seconds. The benchmark default remains 3. The private admission consumer reads at most four records at once. Automatic attempts have a three-second proof budget and at most four total attempts inside the original 25-second cut deadline. Broker calls receive the remaining proof budget, capped by the normal per-call limit. The wait is budget-aware, subject to OS scheduling and client return overhead. The retry cue can wait up to 600 ms within that budget for group progress before a fresh proof. Explicit requests retain their original deadline. Kafka publication has its own producer limits. The capture stage still checks expiry.

Use `qfae.shadow.cut.publication.committed` for acknowledged certificates, retries and lifecycle results. `qfae.shadow.cut.proof` and the earlier attestation counters describe proof attempts and proposed outcomes. `qfae.shadow.cut.publication.unconfirmed` counts failed publication calls, including ambiguous commit responses. Reconcile broker offsets before interpreting an unconfirmed call as an abort.

The admission identity requires Kafka permission for the existing private topics and the `<namespace>-cut-admission-` transactional-ID prefix. The admission producer can write retries to the private admission topic. The health component exposes active proofs and outstanding records in its current poll. Use per-partition broker lag to monitor backlog outside the listener process.

Startup waits up to 60 seconds for prior group ownership to clear when the existing empty-input bootstrap needs it. It then reruns topic, changelog and retained offset validation. The worker never seeks forward over retained admissions. To deploy this private protocol, stop earlier binaries for the application and admission groups before enabling the new writer. Before rollback, let the shard-input groups consume through the final automatic slot intent and let committed retry records reach a terminal disposition. Keep the existing group IDs, offsets and private ACLs. A deployment that changes a routing or reference fingerprint still requires the documented epoch migration.

For local 10.2B.1 measurements, use the separate [benchmark launcher](../architecture/TESTING_STRATEGY.md#102b1-end-to-end-benchmark). It provisions loopback Kafka with a fresh private namespace and can run the projector against a disposable loopback database. All JVM caps, rates, logging controls, process monitoring and worker interruptions are test settings.

For a G3 private shadow upgrade, publish the compatible MBDC pricing endpoint first. Stop earlier binaries serving the same private shadow group before resuming its documented offsets on G3. The worker reads the earlier head and IV record shape, and current comparisons withhold samples without chain and rate lineage. In-flight daily jobs remain readable; newer jobs carry actual coverage. Deploy one compatible writer generation per private group and keep original changelog offsets and historical analytical records.

## Candle evidence and daily volatility

Set `qfae.shadow.candle-evidence-enabled=true` with shadow and chain cuts enabled. Provision the private `candle-evidence` epoch topic with the routing partition count and pin its UUID in the manifest. Use a new compatible epoch and the existing MBDC service token. The listener retries a temporary HTTP failure up to three times with bounded backoff. An exhausted or unavailable request leaves shard correction state unresolved and retains the result disposition. The worker acknowledges the job only after Kafka acknowledges the reply. Restrict the shard input and evidence topic to internal producers.

A daily policy requires `marketdata.candles.htf` with eligible `ONE_DAY` evidence, exact recorded session bounds and a configured annualization. Import trusted calendar evidence in MBDC first. A missing day or prior candle must never be replaced by a fallback. The ordinary late-tick aggregation path publishes intraday candles and does not emit a verified daily base or daily correction on its own.

## Current scope registration and correction rollout

Apply V17 before running the managed reference writer. Restrict writes to the epoch's `cut-work` topic to the existing capture and managed reference producers. An unacknowledged correction stays on the PostgreSQL withdrawal row and retries in scope order. Once the work record is acknowledged, the Kafka task owns delivery and publishes chain, contract, receipt and state changes under EOS. The `qfae.shadow.cut.reference.reconciled` counter distinguishes applied work from missing retained frames. Historical SQL reads can withhold the old reference before Kafka publication completes. See the [correction contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#managed-correction-replay-and-attribution-lineage).

Apply V18 and deploy compatible MBDC exact-date rate lookup before enabling historical correction discovery. Add calendar watches in a reviewed new daily shadow epoch so existing task offsets and changelog identities remain separate. Graceful shadow shutdown requests consumer-group departure so a surviving instance can take ownership without waiting for the session timeout.

Apply V16 before enabling chain cuts on the updated deployment. Bootstrap enrolls the configured manifest scopes in the active registry when they have no incumbent. Managed admission and current SQL reads require that registry and a fresh reference head. A new epoch does not overwrite an existing registration. The authorized deployment operator must verify isolated restoration and use a compare-and-set update of shadow_scope_authority.projected_scope for the matching namespace and logical scope before activating the successor. Existing historical rows remain available. Only the trusted certified-topic operator or control producer may submit a RevisionAuthority with independently validated evidence. Preserve topic ACLs and source-prefix proof. A missing predecessor requires reconciliation rather than forced replacement. The bounded authority path supports corrections within the retained five-minute market cut.

Deploy the compatible MBDC batch API before enabling managed reference refresh. A specification that disagrees with the pinned manifest withholds eligibility. Verify the upstream observed-as-of version, prepare a revised manifest and provision a compatible successor epoch. The rollout does not automatically adopt a different provider token or membership.

On isolated shadow recovery with explicit `qfae.shadow.bootstrap-from-earliest` authorization, the preflight initializes a previously uncommitted input at offset zero only when the manifest attests its topic ID and the broker verifies both earliest and latest offsets are zero. It leaves existing positions untouched and retains Kafka's `none` reset policy for a resumed group. Broker rejection or a missing position on a used input stops recovery.

## Managed reference refresh

Enable `qfae.shadow.reference-refresh-enabled` only with enabled shadow chain and causal processing and migrations through V16 applied. Provision a fresh shadow epoch after the final producer topic partition layout is established. Changing that layout after startup can leave a changelog incompatible and stop the streams client. Configure the existing MBDC service URL and service API token, an explicit `qfae.shadow.reference-rate-series`, `reference-max-rate-age` (default PT168H), `reference-lease` (default PT2M), and `reference-refresh-ms` (default 15000). Configure a lease long enough to refresh all eligible cohorts under observed HTTP latencies. The opt-in accepts at most 32 scopes and validates up to 128 active option specifications per scope. From the supported NSE derivative segments, the expiry must match the recorded session close. The rate requires a validated continuously compounded INR annual quote in decimal or percent units. Rates under another convention require an approved conversion before use. Dividend yield remains the explicitly configured assumption.

Monitor `qfae.shadow.reference.refresh`, the lease, pending withdrawal age and projection lag. Withdrawal rows are required history and must remain available for retry. A stale or closed reference lease withholds current eligibility during broker or projection failure. Mutable current reference evidence cannot establish historical exchange facts or availability during an outage.

## Candle revision and expiry rollout

Use a fresh, explicitly provisioned shadow epoch for the changed candle admission and volatility head state. Do not reuse a prior epoch's changelog or authorize production publication from this change. The existing candle-retention window also bounds pending correction buckets, with a fixed maximum of 32 pending observations per bucket. Monitor the bounded `qfae.shadow.outcomes` dispositions `DEFERRED_CORRECTION`, `CORRECTION_BUFFER_FULL`, `UNVERIFIED_CORRECTION_PREDECESSOR` and `OUTSIDE_RETENTION`. Gaps that cannot be resolved in retained state require replay from a verified predecessor or operator reconciliation.

Apply V13 for consumers opting into the new `shadow_current_contract` read. It uses the existing immutable projections and does not publish a Kafka expiry event. Keep the V12 observed-prefix contract for consumers that require evidence of a particular Kafka boundary.

## Prompt 9 causal control and live volatility

Apply V12 before enabling SQL projection. The opt-in shadow projection now consumes both the configured chain topic and the corresponding `v2-contract` topic. Keep both topic identities pinned and provision independent read-committed groups. A fresh contract group starts at the retained beginning. Existing contract groups refuse missing or divergent SQL or broker positions, including a committed position below retention. Observed-prefix reads require a projection beginning at offset zero. Treat offsets from a recreated topic as a different evidence namespace. The IV worker sweeps up to 128 keys per task every 30 seconds and retires expired or inactive cache entries after a five-minute recovery grace. Immutable SQL events are not purged by the sweep.

For the contract lifecycle and live midpoint history, start a fresh shadow epoch. Optional `ivHistory` manifest fields are `lookbackSeconds` (default 1800, maximum 86400), `maxSamples` (default 64, maximum 128), and `minSamples` (default 5, minimum 2). The task owns the history and includes it in the changelog. Use the same manifest policy for all workers in an epoch. Apply V10 and V11 before calling their policy-scoped read functions. Keep the existing publication authority and output ACLs.

Deploy the `v2-contract` topic with the other private cut topics in a fresh shadow epoch. Pin its topic UUID and restrict consumers to the approved shadow namespace. It adds one output record per observed option leg. Apply V9 for the latest-revision and fail-closed eligible SQL views. Query those views by scope and calculation policy ID.

Use a fresh isolated epoch. Pre-create and pin the added epoch topics cut-admit, cut-certified, cut-lifecycle, volatility-work and v2-realized with the same placement partition count and finite retention. Confine certified writes to the attestor and its own task fan-out.

Enable qfae.shadow.chain-causal-enabled and submit the cut shape to cut-admit. The attestor runs on a separate bounded consumer. The current implementation commits the outcome and consumed offset in one Kafka transaction. An incomplete proof records its lifecycle outcome without conferring causal eligibility. See [automatic admission and recovery](#automatic-admission-and-recovery).

Manifest autoCuts entries specify underlying, exchange, segment, exact expiry, effective carry, optional quantity evidence and cadenceSeconds from 2 to 30. Eligible quote updates coalesce as optional owner-local dirty slots. volatilityWindows entries specify instrument, intraday timeFrame, 3 to 32 bars and nominal periodsPerYear. Accepted finalized/corrected candles queue bounded affected same-session windows. Apply V7 and V8 before starting the chain projection. Check cut-lifecycle for rejection, capacity, expiry and incomplete evidence.

## Batch 4 shadow chain operations

Enable `qfae.shadow.chain-cuts-enabled` alongside the existing shadow switch only in an authorized shadow epoch. Pre-create the epoch-scoped `cut-requests`, `cut-work` and `v2-chain` topics with the routing partition count and finite delete retention. Use a fresh epoch for the changed topology. The existing topic budget includes these topics. Pin all data topic IDs in the deployment manifest's `topicIds` map, and retain changelog IDs for audited resume where available.

An authorized control producer sends a `ChainCut` record keyed by `underlying/exchange/segment/expiry`. Include the exact expiry, market and knowledge cuts, deadline, epoch, reference generation and effective carry evidence. Optional quantities require effective provider/specification unit attestation. Optional scenarios are bounded at eight. Only the private dispatcher writes the per-shard commands. Cuts span at most 60 seconds from market cut to deadline. The worker keeps up to 16 pending cuts per task.

Set `qfae.shadow.chain-projection-enabled` and `qfae.shadow.chain-projection-topic` to project a private output topic into migrated V7 tables. Check capture rejection, capacity, expiry, task lag and projection lag. A projection error stops its container and retains the offset for recovery. A connected worker emits partial shadow results while original-source completeness remains unverified.

`qfae.pricing.iv-solver.market-volatility-radius` defaults to 0.05 absolute volatility. The aligned market solver requires attested tick size. Exact numerical invocation controls root accuracy separately.

## Service identity and compatibility

QFAE uses Java package `com.qfae`, Maven coordinates `com.qfae:quantitative-financial-analytics-engine`, Compose service and image `qfae`, the `QFAE_` application environment prefix, and `qfae.*` properties and metrics. Spring and shared infrastructure environment conventions still apply. The intended repository URL is `https://github.com/vishal-gite/quantitative-financial-analytics-engine` and becomes an operational endpoint after the owner completes the hosting change.

1. Inventory the deployed consumer groups, committed next offsets for every partition of every consumed topic, topic UUIDs, ACLs, state paths, and publication credentials before deployment. Pause and fence the serving deployment, drain or record its outbox and pending trigger work, and confirm it has stopped producing before enabling serving on QFAE. Keep the predeployment inventory for rollback.
2. Seed `qfae-v1` with the audited next offsets from the stopped serving group. Match topic UUIDs and partition counts, verify that each position is within retained bounds, and compare the full destination vector before starting QFAE. The serving listener uses `auto.offset.reset=none`. An incomplete offset transfer must fail closed. Fresh installation or intentional replay requires an explicitly reviewed initial vector and publication isolation. Never reset the serving group in place.
3. Start shadow processing in a fresh `qfae-shadow` epoch with a separate state directory, pinned new topic IDs, and explicit bootstrap authorization. Existing changelogs, offsets, and projections remain evidence for their original epoch. Archive the state and verify source retention before replay. Keep its new output on private topics and leave the shadow authority unchanged.
4. For an existing database, point the datasource at the same database and role during the transition, or schedule a DBA-controlled rename of the database and role after backing up and disconnecting clients. Verify ownership, grants, Flyway history and row counts before reopening traffic. Fresh installations use database and role `qfae`. V1–V8 and the domain tables remain unchanged. Preserve the existing database volume.
5. QFAE reads new `qfae:` Redis keys. Snapshot and quote caches may rehydrate from available inputs. Preserve existing keys and their TTLs. If continuity requires warm state or retained dedup keys, copy the authorized key set and TTLs while writers are fenced. Verify replay safety before enabling publishing.
6. Replace dashboard and alert series with `qfae.*` metrics and update log and trace filters. Keep REST route shapes, MBDC topics, and the published analytical domain topic names and payload schemas. Update health probes that compare the literal health body. Consumers that allowlist model-version or publisher labels need to accept QFAE labels before the switchover. Use one active serving writer throughout the transition.

Prompt 7 requires a fresh opt-in shadow epoch due to the journal partition-key change. On resumed epochs, startup rejects committed positions outside retained starts/ends, nonempty input partitions without positions, and missing expected changelog topics. Automatic reset remains disabled for resume. Topic recreation with indistinguishable positions and compacted-history completeness require separate durable deployment evidence. See the [review dispositions](../11-roadmap/EXECUTION_TRACKER.md#prompt-7-remediation-and-batch-3).

An empty offset group with prior epoch output now reports `RETAINED_INPUT_GAP` in either bootstrap mode. Check the offset and topic history before authorizing a fresh replay epoch.

For Prompt 5.1, start a new shadow epoch to change the dedup clock. Startup compares committed offsets with retained beginnings. Any existing committed offsets force reset policy `none` even if the bootstrap flag is true. A new group with prior output coordinates is rejected. Initial bootstrap can only observe the retained source range. Keep the original required range externally if it must be audited. Idle or newly added partitions without offsets on resume require an explicit operator-approved recovery plan. [Review dispositions](../11-roadmap/EXECUTION_TRACKER.md#prompt-51-independent-review)

## Batch 1 shadow operations

Legacy mode is the default. To add the shadow client in an authorized isolated environment, set the following Spring Boot properties via command-line arguments, external config or environment. Use a distinct state directory for each instance on one host. Run the usual Service 2 application with the existing legacy prerequisites. The shadow bootstrap setting is separate from the legacy broker setting.

| Property suffix after `qfae.shadow.` | Implemented default / constraint |
| --- | --- |
| `enabled` | Off. Set true only after provisioning. |
| `bootstrap-servers`, `manifest` | Required when enabled. Broker address and manifest file, supplied externally. |
| `namespace`, `state-directory` | `qfae-shadow`, `./.qfae-streams`. Use a private durable directory for a running instance. |
| `bootstrap-from-earliest` | False. Kafka reset policy `none`. Use true only for an authorized new shadow replay after checking the retained starting offsets. Verify any resumed epoch returns to `none` and has an acceptable input position. |
| `threads`, `quote-history` | 1 and 32. Legal ranges are 1–8 and 1–64. |
| `dedup-retention`, `topic-budget-bytes` | 1 hour and 4 GiB. Dedup accepts 1 minute–2 days. Topic cap counts replica bytes and excludes local/changelog storage. |
| `source-topics` | Five audited observation topics in the [wire contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#batch-1-shadow-wire-contract). An isolated tick-only trial can supply just the normalized tick topic. |

1. Capture an approved eligible cohort and actual exchange/segment UTC session intervals from verified records or externally validated market specifications. Include special or early closes explicitly. The manifest is JSON with `epoch`, `partitions`, `strikeBucketWidth`, `placements` and `references`. Each placement has `shard` with `underlyingId`, `expiry` and `bucket`, plus `partition`. References have `generation`, `entries` and `sessions`. An entry has `binding`, `effectiveFrom`, optional `effectiveTo`, `knownAt` and derivative `expiresAt`. Binding and session keys match [CanonicalObservation.Binding](../../src/main/java/com/qfae/ingestion/shadow/CanonicalObservation.java) and [ReferenceSnapshot.Session](../../src/main/java/com/qfae/ingestion/shadow/ReferenceSnapshot.java). Use UTC ISO-8601 timestamps and ISO dates. No live cohort is bundled. Check source clock availability before selecting the cohort.
2. Provision the five data topics with the same partition count, explicit finite positive `retention.ms` and `retention.bytes`, and `cleanup.policy=delete`. Choose segment sizes and retention from the startup budget and measured disk headroom. Confirm the broker supports Kafka transactions, appropriate transaction-state and offset replication/minimum ISR, topic creation for Streams changelogs, and restricted ACLs. Changelogs, local disk and source retention need independent capacity. Do not point an isolated replay at operational groups.
3. With a new application ID/epoch, choose the authorized replay start. Use read-committed consumers when inspecting progress, dispositions and journal. Observe the shadow component in Actuator health and compare the Streams group offsets/lag against the source. A RUNNING client means tasks have restored assigned state; it gives no chain completeness guarantee. Check restore duration and store metrics independently.
4. Diagnose unresolved identities from safe source coordinates and reference generation. Repair the attested reference evidence and replay retained input under a new epoch. The pipeline uses a durable terminal outcome in the current epoch. It does not retry unknown mappings on task threads. If retained input starts after the needed offset, suspend the comparison and mark coverage unavailable.
5. Stop gracefully and wait for the client to leave the group or its session to time out. Reuse the same manifest bytes, application ID and epoch for recovery. Changes to partition count, placement, cohort or reference generation require a new epoch. Check restored task assignment, lag, dispositions and progress before resuming shadow observation. The legacy pipeline remains the publication authority.
6. Investigate startup down status via successful topic/config description, broker availability, ACLs and directory access. Diagnose transaction failures via Kafka metrics, transaction coordinator logs and read-committed offsets. Treat persistent source lag, stale reference evidence or disk pressure as degraded service. Restore broker or resource capacity before proceeding. Avoid resetting offsets to hide gaps.

Metrics include bounded stage/outcome counters, route counts, ingress decode latency, restore count/records/time and Kafka Streams metrics. Source identifiers are present in restricted Kafka dispositions and never used as metric labels. The [testing strategy](../architecture/TESTING_STRATEGY.md#batch-1-verification) gives isolated test commands.


Use Java 21, Maven, the existing Kafka/Redis endpoints and a PostgreSQL analytics database with TimescaleDB. [Application properties](../../src/main/resources/application.yaml) and [Compose](../../docker-compose.yml) are source of truth for current defaults. Configure datasource, Kafka bootstrap servers, Redis host/port and S1 base URL using environment variables. Keep database, Redis and bearer credentials external. Compose attaches to the existing MBDC network. A healthy Actuator endpoint and loaded master do not prove eligible synchronized options data.

Routine offline verification uses `mvn -o verify`. The live candle integration test requires `SERVICE1_LIVE_BASE_URL` and `SERVICE1_LIVE_API_TOKEN`; leave both unset for offline review. Disposable PostgreSQL repository tests require their explicit JVM opt-ins and may only run against their designated test database. Tests using embedded Kafka are local fixtures, not verified deployment behavior. [Target testing and runbook](../architecture/TESTING_STRATEGY.md)

Compose uses `QFAE_LOG_DIR` as an optional host log mount and defaults to `./logs/qfae`. For Maven tests, set the separate `QFAE_LOG_FILE_DIRECTORY` process environment variable to an isolated empty directory. This avoids sharing a rollover directory with an existing runtime.

For performance experiments, keep the current production authority and retention. Record the private benchmark Kafka settings, database durability settings and resource allocation with the [reproduction commands](../architecture/TESTING_STRATEGY.md#102a-benchmark-reproduction). A WARN-only logger profile is a test control. Verify failure signals and operational observability before any future logging change.
## Distributed shadow workers

Use profile `shadow-worker` for replicas processing an isolated QFAE epoch. All replicas use the same QFAE image, Kafka bootstrap endpoint, namespace, manifest, topic identities and reference policy. Each needs an independent local state directory. Leave the legacy serving application on its current profile and group. The worker profile disables legacy listener startup, trigger scheduling, outbox publication and instrument bootstrap. Keep the worker HTTP port private and use the configured readiness endpoint.

Build `qfae:latest` from the verified QFAE checkout, provide a private `QFAE_SHADOW_ENV_FILE` with the existing Kafka and PostgreSQL endpoints, and set `QFAE_SHADOW_MANIFEST_PATH` to the pinned manifest. The standalone Compose overlay reuses the existing external network. Copy the same deployment manifest and environment policy to other hosts, then select their local state directories and resource limits independently.

```powershell
docker compose -f docker-compose.shadow-workers.yml --profile shadow-workers up -d --scale qfae-shadow-worker=2
```

For the 16 GB development profile start with one thread per worker, 512 MiB Java heap and 1.5 GiB container memory limit. RocksDB and broker memory are outside the Java heap. Start with one replica, then two if the broker, DB and JVM state retain headroom. Use separate process hosts and disks for the larger profile. Keep the aggregate heap, Kafka partition count, redo workload and durability fixed when measuring the effect of more replicas. Four-worker benchmarking uses an isolated resource budget.

Provision V19, all private epoch topics, their UUIDs, explicit retention and changelog UUIDs before scaling. Bootstrap the new epoch with one exclusive initializer. The isolated harness prepares offset zero for all pinned inputs only while the group is stopped and the topics are empty and untruncated. For existing input data use the documented initial replay under the authorized bootstrap policy and verify every consumed partition has a valid committed position before starting concurrent workers. A retained-input gap, incompatible manifest, changed UUID or insufficient proof partition budget must stop admission to the exact deployment. Never reset an existing group to force a replica to join.

For each configured exact expiry and strike bucket include one placement row of this shape. Choose the physical partition from the provisioned epoch partition range. Use the same UTC expiry instant in the reference entry and automatic cut policy. Adding an expiry or moving a bucket requires a fresh pinned epoch. Increasing replicas within an epoch leaves the placement rows intact.

```json
{
  "shard": {
    "underlyingId": "00000000-0000-4000-8000-000000000001",
    "exchange": "NSE",
    "segment": "NFO",
    "expiresAt": "2027-01-28T10:00:00Z",
    "bucket": 60
  },
  "partition": 2
}
```

Set `qfae.shadow.reference-refresh-enabled=true` consistently when the domain is managed. Keep `qfae.shadow.reference-acquisition-enabled=false` on processing replicas. Enable acquisition on one designated worker with the existing service token. On replacement, stop the old acquisition role before enabling the new one. An expired or absent head withholds eligibility through the usual durable binding. Independently enable chain projection on the configured replicas and verify immutable revision and observed-prefix consistency when changing the projection group membership.

Rollback by stopping the exact-epoch workers and selecting the intact incumbent artifact and epoch. Retain offsets, topics, SQL revision history and changelog state for both. Current-scope activation requires its existing separate authority transition. Restart a failed worker into the same epoch with its own state directory or restore from pinned changelogs. Observe Streams readiness and projection lag before increasing capacity.
