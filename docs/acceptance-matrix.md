# SDA 01–20 acceptance matrix

This matrix is the review boundary for the current `0.9.0.dev0` milestone.
The article repository currently marks SDA 01–12 as published; SDA 13–20 are reviewed
drafts. “Published” refers to the source article metadata, not necessarily to a successful
public deployment. “Verified” means covered by local contracts/tests and, where stated,
a bounded dev smoke. It does not imply governed Databricks production readiness.

| Article | Deliverable | Repository evidence | Status / caveat |
|---|---|---|---|
| SDA 01 | Agent scope, safety boundary, intended use | `src/sda/models.py`, `src/sda/security.py`, `docs/architecture.md` | Verified locally; production UC grants remain deployment work |
| SDA 02 | Tool-oriented orchestration and plan handoff | `src/sda/tools/`, `src/sda/orchestrator.py`, `src/sda/planning.py` | Verified locally; legacy design fixtures are explicitly isolated |
| SDA 03 | Declarative bundle bootstrap | `databricks.yml`, `bundle/`, `scripts/check_bundle_contract.py` | Static contract and live `sda` deployment verified; production permissions remain target-specific |
| SDA 04 | Unity Catalog metadata reader | `src/sda/tools/uc_metadata_reader.py`, metadata tests | Local contracts and live one-run governed metadata inventory verified |
| SDA 05 | Table profiling and privacy-safe evidence | `src/sda/tools/table_profiler.py`, `src/sda/profiling/` | Local bounded paths and live Databricks profile verified; production-scale performance remains a capacity exercise |
| SDA 06 | PK/FK relationships, fan-out, dependency graph | `src/sda/relationships/`, `src/sda/relational.py`, `src/sda/topology.py` | Local contracts and live relationship/dependency output verified |
| SDA 07 | Cross-column patterns and business rules | `src/sda/patterns/`, `src/sda/job_entrypoints/pattern_detect_spark.py` | Registry/evidence schemas, compatibility, budgets, lineage, detectors, live quick-mode run, and a controlled two-table fixture with fresh profile and explicit artifact handoff verified |
| SDA 08 | Durable requests, plans, runs, steps, leases, audit history, and artifact decisions | `src/sda/state.py`, `src/sda/state_sqlite.py`, `src/sda/state_postgres.py`, `schema/lakebase/001_state_schema.sql`, `bundle/lakebase.yml`, `scripts/prepare_sda08_restore_point.py`, `src/sda/workflows/analyze_scope.py` | Local contracts plus live Lakebase schema deployment, OAuth CRUD, protected root branch, scheduled snapshots, `IDLE -> ACTIVE` reconnect, and point-in-time recovery verified in `dev`; production service-principal and governed-UC sign-off remains target-specific |
| SDA 09 | Workload-specific Lakebase decision, storage boundary, reconnect configuration, disposable state-store probe, and bounded Delta generation/validation smoke | `src/sda/lakebase_decision.py`, `src/sda/state_postgres.py`, `src/sda/benchmark.py`, `src/sda/generation.py`, `src/sda/job_entrypoints/generate_spark.py`, `src/sda/job_entrypoints/validate_generated_spark.py`, `scripts/benchmark_state_store.py`, `docs/adr/0004-lakebase-for-operational-state.md` | Local contracts plus live dev probe and disposable three-row generator/validator verified; Delta/external-PostgreSQL comparison is qualitative, while Unity Catalog registration, production service-principal permissions, HA, and cross-region recovery remain target-specific |
| SDA 10 | Bounded standalone synthetic-table generation and validation boundary | `src/sda/generation.py`, `src/sda/job_entrypoints/generate_spark.py`, `src/sda/job_entrypoints/validate_generated_spark.py` | Local contracts plus bounded dev Spark generation/validation verified; production-scale performance and privacy approval remain open |
| SDA 11 | Relational generation with key domains, fan-out, bridges, cycles, and integrity gates | `src/sda/relational.py`, `src/sda/relational_spark.py`, `src/sda/job_entrypoints/relational_error_smoke_spark.py` | Local relational suite and bounded Databricks error-path smoke verified; scale, high-fan-out, and full production graph execution remain capacity work |
| SDA 12 | Bounded topology-like node and edge generation | `src/sda/topology.py`, `src/sda/topology_spark.py`, `src/sda/job_entrypoints/topology_generate_spark.py` | Local contracts and bounded Databricks topology smoke verified; no claim of source-graph reconstruction or continuous distributed graph readiness |
| SDA 13 | Controlled noise derivative, immutable baseline, and raw-value-free truth ledger | `src/sda/noise.py`, `src/sda/noise_spark.py`, `src/sda/job_entrypoints/noise_generate_spark.py` | Local contracts and bounded Databricks noise smoke verified; implemented defect families remain narrower than the design space |
| SDA 14 | Structural quality report and technical disposition | `src/sda/quality.py`, `src/sda/quality_spark.py`, `src/sda/job_entrypoints/quality_validate_spark.py` | Local contracts and bounded validation of SDA 13 outputs verified; this is not a universal statistical, privacy, or publication verdict |
| SDA 15 | Governed semantic contract for Genie exploration | `src/sda/orchestration.py`, `src/sda/job_entrypoints/operational_contract_smoke_spark.py` | Approved-view/question allow and raw/stale/unapproved denial paths verified locally and in Databricks; no live Genie conversation or answer-quality evaluation is claimed |
| SDA 16 | Safe read-only control-center projection | `src/sda/control_center.py`, `src/sda/job_entrypoints/operational_contract_smoke_spark.py` | Safe-field projection and read-only Databricks smoke verified; no deployed AI/BI dashboard is claimed |
| SDA 17 | Separation of dashboards, governed investigation, and actions | `src/sda/orchestration.py`, `src/sda/control_center.py`, `src/sda/job_entrypoints/operational_contract_smoke_spark.py` | Local policy contracts and bounded Databricks allow/deny smoke verified; application and interactive dashboard surfaces remain future work |
| SDA 18 | Deterministic AI/tool gateway policy, budgets, routes, and receipts | `src/sda/gateway.py`, `src/sda/orchestration.py` | Local gateway contracts and bounded Databricks route smoke verified; no live Unity AI Gateway/provider integration is claimed |
| SDA 19 | Scoped operations, budgets, safety denials, and compact audit receipts | `src/sda/security.py`, `src/sda/orchestration.py`, `src/sda/job_entrypoints/operational_contract_smoke_spark.py` | Local safety contracts and bounded Databricks allowed/denied smoke verified; real revoke/quarantine executors and full identity/audit infrastructure remain target work |
| SDA 20 | Fail-closed release gates, positive/negative receipts, and recovery boundary | `src/sda/orchestration.py`, `scripts/check_release.py`, `src/sda/job_entrypoints/operational_contract_smoke_spark.py` | Local release contracts plus positive and expected-failure Databricks smokes verified; this is not a production deployment, rollback service, or public publication |

## Release gates

- Local release: full pytest suite, mypy, Ruff, static bundle contract, and
  package hygiene must pass.
- Spark release: marked Spark tests must pass on the supported Python/Spark
  combination.
- Governed release: Databricks bundle validation, UC/Delta integration tests,
  service-principal permissions, and production runbook checks are required.

The current branch satisfies the local release gates and the dev workspace
integration gates recorded in `docs/sda09-build-and-test-plan.md`. It is not a
production readiness sign-off: service-principal permissions, governed UC
grants, and staging/prod promotion evidence still require the target platform
owner.
