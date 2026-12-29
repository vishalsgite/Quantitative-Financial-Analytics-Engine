# Private revision capture and reproduction

## Admission

Use a separate PostgreSQL schema migrated through V28. Run one writer with a dedicated private Kafka namespace and one ordered request partition per configured view. Only a trusted offline curator may write to the approved directory or submit job digests. Restrict the input and result ACLs and retention accordingly. Keep the original files available for in-progress retries. Never use live shadow topics. The worker never acquires credentials or calls a broker.

The QFAE wrapper contains captured MBDC responses. It is not a new upstream endpoint. HistoryBatch, HistoryTest.example and HistoryRehearsal.save specify executable JSON. Store a bounded original as lowercase SHA-256.json, keyed by its exact bytes. Approve the directory independently of the submitter. Send UTF-8 series UUID as the request key and its 64-character digest as the value to prefix.request. A preapproved synthetic directory must be isolated from actual AS_KNOWN and LATEST_APPROVED directories, namespaces and schemas. Never relabel synthetic captures.

* Capture GET /api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}, /quality or /coverage, all /constituents pages and /data for one canonical instrument, timeframe and [from,to) day at a time. Keep the request identity, fixed page size, physical index, returned snapshot, total, truncation flag, constituent source job and scope. Check the MBDC RevisionContentHasher summary independently of the whole-file digest. COMPLETE means every requested constituent must be present. Refuse changes within a query. Snapshot selection can legitimately differ between constituents.
* Preserve UNVERIFIED_V1 rows as diagnostics. To calculate, supply the exact HistoricalArchiveRecord, knowledge and ingestion clocks and an independently captured eligible GET /api/v1/historical/qualified-candle response with LOCAL_INVENTORY_V1, request cutoff, capture time, matching identity, interval, values and full coverage evidence. A refusal, gap or absent proof cannot supply a value. This local inventory decision expresses current authorization for a cutoff. It cannot establish a historical SQL commit. Native daily candles have no such upstream grant. Build sessions from supported intraday evidence. Dhan stays restricted. No cross-service table access.
* The curator attests the complete session calendar, exchange and segment, effective mapping and master, dated specification and expiry, independent feed generation, counter units and origin, and immutable correction cause. Where an upstream field such as original broker receipt is absent it remains unknown. The endpoints do not export a single authoritative revision-to-archive-to-local-inventory join or entitlement grant. Offline sidecars are a real prerequisite. The program does not synthesize those links or fetch live pages. See [Kite candle and expired token limitations](https://kite.trade/docs/connect/v3/historical/).
* Preserve /api/v1/historical/rolling-options/data independently with its native request, pages and any separately dated per-record mappings. A series ID, expiry flag/code or ATM offset never supplies a fixed binding. Rolling vendor IV, spot, actual strike, OI, timestamps and original JSON survive as references. The mapped observation may signal a roll without generating a price, volume, IV or OI change. Dhan analytical authority remains with QFAE-12A and the upstream owners.
* Keep the job market cut constant within a revision chain. Each replacement supplies the whole bounded population, exact predecessor digest, unique cause, later knowledge (microsecond SQL precision), approval and capture. Keep revision metadata byte-equivalent for the same upstream revision, otherwise advance its number. Withdraw with an empty slice and rolling set, same lineage and explicit withdraw flag. No earlier rows are mutated. A calendar, mapping, provider generation or data correction requires a new approval. Rebuilding the bounded population invalidates all its dependents. Different scopes require their own revisions. The worker does not subscribe to a global correction feed.

## Configuration

Launch the packaged JAR with exactly one argument --private-history=PATH. Set QFAE_HISTORY_JDBC_URL, QFAE_HISTORY_USER and QFAE_HISTORY_PASSWORD in the isolated process. Supply a JSON Settings file. Example fixture settings follow. Choose broker and topic record limits larger than the bounded result. Pre-create prefix.request and prefix.result. Choose a fresh namespace per worker and view.

```json
{
  "servers":"127.0.0.1:9092",
  "prefix":"qfae.private.history.synthetic",
  "approved":"file:///isolated/approved/",
  "limits":{"root":"00000000-0000-002a-0000-000000000000","view":"SYNTHETIC_REPLAY",
            "maxBytes":8000000,"maxRows":10000,"checkpointEvery":4,"retention":10},
  "timeoutMs":30000,"maxCommands":1
}
```

The root pins one configured underlying. Caps apply to each file, total observations and serialized output. Checkpoint units are complete constituent queries. The worker reads a bounded file into memory, restarts at the next completed slice and runs a single calculation at a time. There is no automatic deletion. The per-series revision cap stops additional admission until managed archival and a newly approved scope. Bound the number of admitted series and input bytes externally. Configure frames, trailing lookback, annual periods and reference, volume semantics, quantity evidence, model, solver, dated curves and pricing frame in the pinned policy. See the fixture constructor for exact types.

Inspect history_attempt for offset disposition, retries and quarantine, history_capture for staging, immutable evidence and ordered revision membership, history_checkpoint for progress, history_result for persisted outbox bytes, and history_projection for committed Kafka coordinates and byte-matched output. A crash before the Kafka offset transaction reuses the saved result. A crash after it resumes the independent committed reader. The projection is idempotent by digest. A retry with a different payload fails. Read a specific view via HistoryWorker.asOf at the requested knowledge instant. A lagging projection withholds the newest revision and never resurrects a withdrawn predecessor. Select the latest approved cut only for a latest-view job.

## Reproduction

Use the [previous disposable test setup](../VYT-E2E-QFAE-03/reproduce.md) including Java 21, Maven offline clean verify with all isolated opt-ins and the single existing live skip. Run from the QFAE root. The packaged classpath argument file starts with target/test-classes and extracted BOOT-INF/classes, followed by the same Maven test dependencies. Supply a new directory as output. Use only a disposable loopback qfae_chain_test database. The observer creates an isolated schema, starts embedded KRaft with synthetic inputs, and launches separate java -jar processes. No production broker configuration is used.

```powershell
$checks = 'docs/verification/VYT-E2E-QFAE-04/checks'
python -B "$checks/regression.py"
java -Xmx500m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.HistoryRehearsal $out $jar $isolatedChainJdbc
python -B "$checks/oracle.py" $out
python -B "$checks/price.py" $out  # mpmath required
```

For F01 compile RedeliveryTest.java against the original QFAE-03 packaged/test classpath and run its main method there and on the candidate. No original worktree reset is necessary.
