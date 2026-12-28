# Private correction propagation

The V25 parent relation links baseline attribution cuts, contract parents and IV input chains. Its impact view walked one edge and one special-case second edge. Run [parents.sql](checks/parents.sql) under a disposable V26 schema. A calendar notice touches node 1, 2 depends on 1, 3 on 2, 4 on 3 and 1, 5 on 3. Result 6 uses a different contract. The old queue found 1, 2 and 4. No work was visible for 3 or 5.

V27 walks the exact materialized parent relation to a fixed point. UNION deduplicates converging paths. A backward walk from each selected head checks the same notice availability in nanoseconds. The selected head is fenced while work is outstanding, with no fallback to an earlier revision. It cannot borrow approval from a predecessor. RevisionQueueTest now proves 1 through 5 exactly once, zero work for 6, the minus-one, exact and plus-one nanosecond boundary, and fresh queue instances for calculation, sealing and delivery. The independent committed reader cross-checks all five wires, predecessor and withdrawal flags. This synthetic relation test supplements actual chain and contract triggers in the packaged run.

| Materialized dependency | Allowed action |
|---|---|
| Fixed history and quarantine in registered windows | Require the exact root, bucket, independent digest-bound review and predecessor. Rebuild affected windows and both adjacent returns from pinned input. Withhold before review. Withdrawal invalidates results. |
| Live candle versions | Preserve existing committed predecessor, before image, prefix and eligibility gates. A historical candle cannot reprice a live book. |
| Session, calendar and unconfirmed coverage | Intersect scope and market intervals, invalidate matching cuts, contracts, IV inputs, attribution parents and realized evidence. A reconnection is insufficient. |
| Quote, spot, futures, carry, cohort or expiry reference | Re-evaluate retained replay only with the required certified revision, managed reference and exact prior proof. Withdraw invalidated materialized results without independently approved reconstruction. |
| Premium, Greeks, basis, rollover, PCR, pain, concentrations, exposures, strict or fitted surface | These form part of a versioned envelope. Withdraw the affected chain and linked contract outputs together at the logical level. Delivery is individually idempotent, not a cross-topic atomic consumer snapshot. |
| Research requests, unregistered books or unknown historical membership | No inferred parents or grants. A fresh request requires complete evidence. Arbitrary historical product regeneration is unproved. |

The correction queue is durable relational work. Processing uses the existing transaction and target lock, revision ID, unique cause, independent seal and acknowledged outbox. A newer valid revision never changes the original pre-knowledge replay. This gate does not solve absent inputs, reach back through arbitrary deployment epochs or certify unregistered computations.

## Independent replay and delivery

The final V27 LedgerWitness reported false, true and true at −1 ns, zero and +1 ns. The overlap control returned false for an unrelated segment, true for the original scope before correction, false after correction and true inside the corrected scope. The independent parent probe returned nodes 1, 2, 3, 4 and 5 only.

The worker crash exercise in RevisionQueueTest confirmed 18 deliveries, 17 immutable revision IDs and one repeated wire. A distinct five-session role test checked seven SQL and committed wires, concurrent publishers and duplicate grant refusal. The realized-candle run read all 26 projected payloads, including seven eligible results and four withdrawals. A [900, 901) interruption changed current results from three to two. Two 15-minute outputs specifically withdrew. These counts belong to separate controls.

For registered daily references the independent Python witness recomputed both original and revised estimates over four trading sessions. The final cold replay returned the initial result before the new knowledge time. See [independent mathematics](16-INDEPENDENT-MATHEMATICS.md) and the [shared history and quarantine witnesses](13-OPS09.md) for the numerical checks.

The sustained controls independently checked actual prior-event lists, contract links, attribution baselines and IV history for 384 positions per final run. The projection recorded 480 eligible dependency targets after the change in reader ownership. This proves the inputs to later dependency discovery on these cuts. The five-node correction test and the ten withdrawals on the shared broker were distinct runs. A simultaneous arbitrary recertification of these 480 outputs is not established.
