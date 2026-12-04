# SDA 01–20 re-audit — 2026-12-04

This is the second end-to-end pass over the implementation and the article
series. It compares the article claims with the current source tree, bundle
resources, local tests, and governed Databricks runs made with the `sda` profile.
Git branch names are deliberately absent from the reader-facing article links;
the articles point at the canonical source paths.

## Local release evidence

- Full `pytest` suite: PASS; 516 tests collected and five environment-dependent
  tests remain explicit skips with their existing skip reasons.
- Ruff: PASS (`ruff check src tests bundle --exclude .tmp`).
- mypy: PASS (`Success: no issues found`).
- Release hygiene: PASS (`python scripts/check_release.py`).
- Bundle validation and dev deployment with profile `sda`: PASS.

The audit added local coverage for the Spark publication transition, semantic
query executor, baseline quality expectations, deterministic provider receipt,
and the new bundle resources. The untracked `.tmp/` directory remains excluded
from the release and from commits.

## Article-to-implementation matrix

| Articles | Current executable surface | Evidence |
|---|---|---|
| SDA 01–03 | Scope, orchestration, declarative bundle, deployment contracts | Existing local suite, bundle validation, and prior dev deployment evidence in the milestone audits |
| SDA 04–06 | UC metadata, privacy-safe profiling, relationships, key/fan-out evidence | Existing local contracts plus governed UC/profile/relationship runs recorded in the corresponding validation audits |
| SDA 07 | Pattern taxonomy, conflict/lifecycle contracts, Spark aggregate metrics, artifact handoff | Local pattern suite, Spark contract smoke `695970822670051`, and pattern detector bundle path |
| SDA 08–09 | Durable state, Lakebase schema/reconnect/recovery, bounded generation boundary | Existing Lakebase dev evidence and `docs/sda08-build-and-test-plan.md` / `docs/sda09-build-and-test-plan.md` |
| SDA 10–11 | Standalone and relational generation, validation, synthetic key domains, error paths | Existing generator/validator and relational positive/error smoke evidence |
| SDA 12 | Directed/undirected fixture semantics, degree guards, deterministic communities, weights, temporal edges, persisted structural validation | Rich topology run `675364169778891`; expected capacity denial `759814249175543` |
| SDA 13 | All 17 local defect families on the Spark adapter, run-scoped clean/noisy/ledger/manifest artifacts | Noise run `28137467361031`; duplicate-stream count 9, missing-stream count 7, other families count 8 |
| SDA 14 | Candidate quality gates, expected defect ledger, privacy gate, publication state machine | Quality `924218097514267` PASS; privacy `538736576607410` APPROVED; publication lifecycle runs `67287556114267`, `341290781441163`, `404875047904550`, `374009078150837`, `1073946168909682` |
| SDA 15 | Approved column-scoped semantic view, registry, reviewed aggregate answer, stale denial | Semantic surface `677903552645056`; query `1042046945934659`; stale denial `74704814152764` |
| SDA 16 | Read-only Delta control-center snapshot with counts and safe dispositions | Control-center run `195547798630549`, `source_rows_exposed=false` |
| SDA 17–19 | Separate semantic/monitor/action surfaces, Delta retry/quarantine/revoke executors, budgets, approval denials, deterministic provider seam | Contract smoke `886754037254131` / `1076066961971733`; gateway provider seam `1066438586409115`; action runs `1095793977876092`, `334075124614454`, `21469317534895`; denied revoke `378473969627622` |
| SDA 20 | Release gates plus publication/revocation receipts and negative approval paths | Positive release `418480108871500`; denied release `968560008663215`; denied publication approval `848709795197612` |

## Findings closed in this pass

1. The Spark noise adapter now dispatches every defect in the local catalogue,
   and the Databricks all-family run verifies the row-count changes for stream
   insertion/removal.
2. Quality validation now checks the baseline schema and accepts an explicit
   expected baseline count instead of treating the baseline as decorative
   context.
3. Privacy validation, semantic surfaces, semantic aggregate queries, the
   control-center projection, and Delta-backed operational actions are all
   executable bundle resources rather than local-only contracts.
4. Publication is now a Delta-backed, append-only transition log: `STAGED` →
   `VALIDATED` → `APPROVED` → `PUBLISHED` → `REVOKED`. Missing technical or
   privacy evidence, absent approval, alias collisions, and missing revocation
   reasons fail closed.
5. The gateway smoke now exercises a deterministic provider seam and stores a
   response fingerprint without retaining the prompt.
6. SDA 01–20 article source links no longer point at implementation branches.
   SDA 12–20 prose and source-code sections were synchronized with the current
   Spark surfaces and evidence.
7. A second-pass source-link audit found stale historical paths in SDA 03 and
   SDA 08; those references now point at the current bootstrap, metadata, and
   Lakebase schema files. Every canonical GitHub source link in the twenty SDA
   articles resolves to an existing repository path.

## What “exhaustive” means here

The pure contracts have full local regression coverage for their declared
inputs, failure paths, identifiers, fingerprints, budgets, and raw-value-free
receipts. Databricks coverage includes positive and negative runs for every new
Spark resource and the all-family noise matrix.

The evidence is exhaustive for the declared fixtures and contracts. It is not a
claim that an eight-row or forty-row smoke establishes every possible workload
size, every customer Unity Catalog grant, or an external hosted provider's
availability. Those are target-specific acceptance parameters; the implementation
now exposes the seams and receipts needed to test them rather than leaving them
as undocumented “future work”.
