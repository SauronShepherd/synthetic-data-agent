# SDA 15 validation audit

## What the two experiments establish

| Article section | Implementation and evidence | Limit |
| --- | --- | --- |
| May I Ask? | `GenieSemanticContract.authorize` in `src/sda/orchestration.py` returns None or raises ContractDenied. `tests/test_orchestration.py` isolates membership, all three prohibited fragments, question IDs, rejected evidence and stale evidence. | Independent allowlists permit the cross product of eligible views and IDs. No view lookup or natural-language interpretation. |
| A Refusal Worth Keeping | `job_entrypoints/operational_contract_smoke_spark.py` exercises customers_by_region and a denied source name. The local receipt test checks both flags. The previous branch audit recorded a Databricks smoke run. | The raw name fails membership first. The receipt contains no business answer. No fresh live run in this review. |
| Three Columns and a Slight Geographical Difficulty | `bundle/resources.yml` and `semantic_surface_spark.py` project record_id, status and event_at by default after explicit approval. The registry records source-row grain and a publication fingerprint. | A caller controls approval and the source. No automatic SDA-14 decision, data snapshot or proof of customer grain. |
| What Spark Will Actually Count | `semantic_query_spark.py` accepts row_count, column_count and status_counts. Tests check the illustrative 25 rows, three columns and 23/2 split, refusal of a policy-only ID, missing approval, stale evidence, null or ambiguous labels and over 100 groups. | The answer includes group labels. No regional aggregate. Spark calls in the semantic job tests use test doubles. |
| Where Did the 25 Come From? | The query serializes provenance, run, evidence, result and fingerprint to an answer row. | An answer fingerprint includes query run ID. It cannot reconstruct the source. |
| Yesterday We Had 25 | Registry lookup matches a view name and any approved row. Query defaults are APPROVED and stale=false. Invalid stale arguments are rejected. | No latest-decision check, automatic freshness, publication binding or hosted Genie integration. |

## Local verification

Run `python -m pytest -ra` with PYSPARK_PYTHON pointing at the interpreter and SPARK_LOCAL_IP set to 127.0.0.1. The article remains a draft. The local SDA-15 branch must be synchronized before public readers can reproduce the Spark examples.
