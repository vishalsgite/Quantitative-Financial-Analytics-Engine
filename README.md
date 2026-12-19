# Quantitative Financial Analytics Engine (QFAE)

This service is part of **Veryathis**. Develop from `C:\Users\vshls\Veryathis\Quantitative-Financial-Analytics-Engine` and publish through `origin` to [the primary GitHub repository](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine). Keep owner-local configuration and evidence out of Git.

QFAE is Service 2 of the Zerored Market Data Platform. It consumes MBDC market data and produces deterministic pricing, volatility and other quantitative analytics. Service 3 owns feature construction, labels and training datasets. Forecasting, strategy, risk decisions and order execution are outside Services 1 and 2.

The engine supports configured instruments and exact-expiry domains. The first controlled deployment uses NIFTY 50, configured NIFTY futures and CE/PE options, and India VIX context under the [single-underlying deployment policy](docs/architecture/TECHNOLOGY_DECISIONS.md#single-underlying-deployment-policy). BANKNIFTY remains implemented and is deferred from activation until the NIFTY forecasting platform is qualified.

Java 21 and Kafka Streams EOS are selected for the initial analytical data plane. The default legacy path still owns external `analytics.*` output. The `nifty-first` profile runs the newer path as private shadow and supports an opt-in independent PostgreSQL projection. Authority transition and the Service 3 serving contract are open gates.

| Need | Entry point |
| --- | --- |
| Documentation map | [Index](docs/README.md) |
| Runtime and authority | [Current architecture](docs/architecture/CURRENT_ARCHITECTURE.md) |
| Formulas, inputs and implementation coverage | [Requirements](docs/quantitative-specification/FUNCTIONAL_REQUIREMENTS.md) · [Mathematics](docs/quantitative-specification/MATHEMATICAL_SPECIFICATION.md) · [Implemented calculations](docs/quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md#implemented-calculation-boundary) |
| Deployment and live readiness | [Configuration and controlled test](docs/09-operations/CONFIGURATION_REFERENCE.md) |
| Status and continuation | [Execution tracker](docs/11-roadmap/EXECUTION_TRACKER.md) |
| Contributor and agent entry points | [AGENTS.md](AGENTS.md) · [AI onboarding](docs/12-ai-enablement/AI_ONBOARDING.md) |

Use Java 21 and run `mvn verify` or `./mvnw.cmd verify` on Windows. Tests that require local fixtures are opt-in. Deploy with the documented private Kafka, PostgreSQL/TimescaleDB and Redis configuration, and use the MBDC endpoint and bearer token from the authorized environment. [Tests](docs/architecture/TESTING_STRATEGY.md) · [Configuration template](.env.example)
