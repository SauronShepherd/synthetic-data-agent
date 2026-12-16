# SDA 15 validation audit

See the individual [SDA-01 to SDA-14 coverage matrix](sda15-coverage-matrix.md) for the accumulated capability and evidence mapping.

## What the two experiments establish

| Article section | Implementation and evidence | Limit |
| --- | --- | --- |
| May I Ask? | `GenieSemanticContract.authorize` in `src/sda/orchestration.py` returns None or raises ContractDenied. `tests/test_orchestration.py` isolates membership, all three prohibited fragments, question IDs, rejected evidence and stale evidence. | Independent allowlists permit the cross product of eligible views and IDs. No view lookup or natural-language interpretation. |
| A Refusal Worth Keeping | `job_entrypoints/operational_contract_smoke_spark.py` exercises customers_by_region and a denied source name. The local receipt test checks both flags. The SDA-15 Databricks run completed successfully against the isolated target. | The raw name fails membership first. The receipt contains no business answer. |
| Three Columns and a Slight Geographical Difficulty | `bundle/resources.yml` and `semantic_surface_spark.py` project record_id, status and event_at by default after explicit approval. The registry records source-row grain and a publication fingerprint. | A caller controls approval and the source. No automatic SDA-14 decision, data snapshot or proof of customer grain. |
| What Spark Will Actually Count | `semantic_query_spark.py` accepts row_count, column_count and status_counts. Tests check the illustrative 25 rows, three columns and 23/2 split, refusal of a policy-only ID, missing approval, stale evidence, null or ambiguous labels and over 100 groups. | The answer includes group labels. No regional aggregate. Spark calls in the semantic job tests use test doubles. |
| Where Did the 25 Come From? | The query serializes provenance, run, evidence, result and fingerprint to an answer row. | An answer fingerprint includes query run ID. It cannot reconstruct the source. |
| Yesterday We Had 25 | Registry lookup matches a view name and any approved row. Query defaults are APPROVED and stale=false. Invalid stale arguments are rejected. | No latest-decision check, automatic freshness, publication binding or hosted Genie integration. |

## Local verification

Run `python -m pytest -ra` with PYSPARK_PYTHON pointing at the interpreter and SPARK_LOCAL_IP set to 127.0.0.1. The current run is 620 passed and 18 skipped; the skips are environment-specific Windows/Python 3.13, Hadoop-on-Windows, or the optional PostgreSQL integration and have matching Databricks/Lakebase coverage where applicable. The article remains a draft.

## Remote evidence for the isolated `sda15` target

The bundle validates and deploys with profile `sda` and target `sda15`. The final deployment uploaded the rebuilt wheel once; the following deployment reported 0 files uploaded, 0 resources created, changed, or deleted, and 47 unchanged resources. The managed checkpoint volume is bound to the existing isolated `workspace.sda15_integration.sda_stream_checkpoints` resource. The target's noise run default is aligned to `sda14-smoke`, which produces the candidate consumed by the semantic defaults; the isolated semantic publisher defaults to approved=true.

The 19 bundled jobs were exercised with controlled parameters and fixtures. The pattern detector also has a positive Databricks run with non-empty evidence after the initial-table creation fix, followed by a replay of the same analysis. The resulting Delta tables contained 21 registry rows, 211 evidence rows, and 2 lifecycle rows; the replay preserved those counts, verifying the merge keys and idempotence. A final isolated `status_counts` run (`173411208913916`) returned `active=20` and `inactive=20` from `workspace.sda15_integration.sda_genie_view`; the stale-evidence negative run (`1101331900691832`) was denied with `semantic evidence is not current approved evidence` and wrote no answer row. Lakebase state schema application, SDA-08 live state, SDA-09 lifecycle, and the PostgreSQL integration test were also run against the isolated `sda15` database. The successful run IDs are recorded in the review hand-off rather than in source files so no credentials or transient tokens are committed.
