# SDA-15 accumulated coverage matrix

Each row records the inherited capability, its SDA-15 executable verification, and the boundary of the claim. The branch ancestry check is supplementary; the executable evidence is the acceptance signal.

| Source branch | Inherited capability | SDA-15 verification | Result |
| --- | --- | --- | --- |
| SDA-01 | Databricks project foundation and package entrypoints | Full local suite, wheel build, bundle validation and isolated deployment | PASS |
| SDA-02 | Layered agent architecture and contracts | Unit, contract and regression suites; 19-job bundle inventory | PASS |
| SDA-03 | Declarative bundle automation | `bundle validate`, plan, deployment and second idempotent deployment on `sda15` | PASS |
| SDA-04 | Unity Catalog discovery and metadata | UC Integration Fixture run `757352982688344`; UC Metadata Reader run `243283099357691` | PASS |
| SDA-05 | Profiling and evidence publication | Table Profiler run `728293154913361`; profile evidence persisted in the isolated profile schema | PASS |
| SDA-06 | Relationship and scope analysis | Relationship Detector run `927832495191948`; Analyze Scope run `826226612776579` | PASS |
| SDA-07 | Pattern detection and distributed evidence | Pattern Detector run `1090028139304686`; replay preserved merge keys and lifecycle rows | PASS |
| SDA-08 | Durable state and operational memory | Live Lakebase schema, state check and lifecycle script against the isolated `sda15` database | PASS |
| SDA-09 | Lakebase/PostgreSQL repository | Live PostgreSQL integration test and SDA-09 lifecycle script; benchmark and state checks recorded | PASS |
| SDA-10 | Bounded standalone generation | Standalone Generator run `631161212880823`; Validate Generated Data run `671068826639598` | PASS |
| SDA-11 | Relational generation and integrity smoke | Relational Generator run `1040190896185094`; Relational Error Smoke run `198088034355339` | PASS |
| SDA-12 | Replayable topology and streams | Topology Generator run `239313143176899`; Deterministic Stream Generator run `998976199448640` | PASS |
| SDA-13 | Controlled noise and truth ledger | Controlled Noise Generator run `834306498756079`; target default produces the neutral noisy candidate | PASS |
| SDA-14 | Quality and privacy gates | Quality Validator run `332750796744576`; Privacy Validator run `971651286001995` | PASS |

The SDA-15-specific governed semantic layer is verified separately by Semantic Surface Publisher run `313857082728050` and Semantic Query Benchmarks run `173411208913916`; the latter returned `active=20` and `inactive=20` for `status_counts`. The stale-evidence run `1101331900691832` was denied for the expected reason and created no answer row.

The implementation deliberately does not claim a hosted conversational Databricks Genie integration: the verified surface is the authorization contract, approved view publisher, Spark aggregate executor, provenance and persisted answer evidence described by the article.
