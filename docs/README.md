# QFAE documentation index

## VYT-E2E-QFAE-01-R2

See the [offline engineering record](verification/VYT-E2E-QFAE-01-R2/) for the R2 admission, retention, revision and recovery changes, matched performance trials, acceptance matrix and open integration gates.


The first deployment is a NIFTY-only qualification of a reusable engine. The installed default still serves legacy analytics. Use the current architecture and the evidence ledger to distinguish implemented private runtime from production authority.

| Domain | Canonical entry points |
| --- | --- |
| Implemented runtime | [Current architecture](architecture/CURRENT_ARCHITECTURE.md), [exact-domain placement and recovery](architecture/LIVE_DOMAIN_SCALING.md), [contracts and SQL visibility](architecture/DATA_AND_EVENT_CONTRACTS.md) |
| Requirements and calculations | [Requirements](quantitative-specification/FUNCTIONAL_REQUIREMENTS.md), [input prerequisites](quantitative-specification/INPUT_DATA_REQUIREMENTS.md), [mathematics](quantitative-specification/MATHEMATICAL_SPECIFICATION.md), [implemented coverage and gaps](quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md), [numerical verification](quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md) |
| Operations | [Configuration and controlled NIFTY runbook](09-operations/CONFIGURATION_REFERENCE.md), [observability](../OBSERVABILITY-AND-DISTRIBUTED-TRACING.md), [log retention](../LOG-FILE-STORAGE-AND-RETENTION.md), [test reproduction](architecture/TESTING_STRATEGY.md) |
| Status and planned work | [Execution tracker and open gates](11-roadmap/EXECUTION_TRACKER.md), [roadmap](architecture/IMPLEMENTATION_ROADMAP.md), [technology decisions](architecture/TECHNOLOGY_DECISIONS.md), [performance evidence](architecture/PERFORMANCE_ARCHITECTURE.md) |
| Design references | [HLD](architecture/HIGH_LEVEL_DESIGN.md) and [LLD](architecture/LOW_LEVEL_DESIGN.md) combine historical proposals and selected implemented sections. Verify applicability against current architecture. |
| Upstream and provenance | [Integration audit](integration-audit/08_INTEGRATION_AUDIT_SUMMARY_AND_READINESS.md), [wire compatibility audit](integration-audit/02_KAFKA_CONTRACT_AND_COMPATIBILITY.md), [original specification provenance](quantitative-specification/SOURCE_REFERENCE.md) |
| Agent navigation | [Repository instructions](../AGENTS.md), [AI onboarding](12-ai-enablement/AI_ONBOARDING.md), [source navigation](12-ai-enablement/CODEBASE_NAVIGATION.md) |
| Historical records | [Archive](archive/README.md), [onboarding baseline](onboarding/03_MBDC_FROZEN_BASELINE.md), [original Service 2 inventory](onboarding/04_SERVICE_2_INITIAL_UNDERSTANDING.md) |

**Implemented** describes active source. **Code-level or numerical verification** covers the stated code or fixture. **Isolated integration verification** covers actual interfaces within its named fixture and revision. **Production qualification** requires the defined deployed workload and release gates. An experiment, proposal and deferred gate retain their original status.
