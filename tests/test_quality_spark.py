from __future__ import annotations

import pytest

from sda.quality_spark import QualitySparkError, _name, _resolve_policy_value


def test_quality_spark_accepts_only_qualified_table_names() -> None:
    assert _name("workspace.sda_integration.quality_report").full_name == (
        "workspace.sda_integration.quality_report"
    )
    with pytest.raises(QualitySparkError, match="safe catalog.schema.table"):
        _name("quality_report")


def test_quality_spark_rejects_sql_shaped_table_names() -> None:
    with pytest.raises(QualitySparkError, match="safe catalog.schema.table"):
        _name("workspace.sda_integration.quality_report; DROP TABLE users")


def test_quality_spark_does_not_silently_override_explicit_expectations() -> None:
    assert _resolve_policy_value(4, 4, "expected_defects") == 4
    assert _resolve_policy_value(40, None, "expected_baseline_count") == 40
    with pytest.raises(QualitySparkError, match="expected_count must match"):
        _resolve_policy_value(40, 41, "expected_count")


def test_quality_spark_source_requires_a_separate_report_table() -> None:
    from pathlib import Path

    source = Path("src/sda/quality_spark.py").read_text(encoding="utf-8")
    assert '"quality report table must be separate from every input table"' in source
    assert "report.full_name.casefold()" in source


def test_quality_spark_tracks_baseline_expectations() -> None:
    from pathlib import Path

    source = Path("src/sda/quality_spark.py").read_text(encoding="utf-8")
    assert "expected_baseline_count" in source
    assert '"baseline_schema"' in source
    assert "supporting_receipts" in source
    assert "supporting_artifacts" in source
    assert "supporting_evidence" in source
    assert '"quality_report"' in source
    assert "_quality_report_from_spark_checks" in source
    assert '"compared_columns"' in source
    assert "__sda_baseline_email" not in source


def test_quality_spark_records_missing_candidate_columns_before_column_expressions() -> None:
    from pathlib import Path

    source = Path("src/sda/quality_spark.py").read_text(encoding="utf-8")
    assert 'has_record_id = "record_id" in right.columns' in source
    assert 'has_email = "email" in right.columns' in source
    assert '"missing_candidate_key": not has_record_id' in source


@pytest.mark.spark
def test_changed_rows_compare_all_common_columns_not_only_email() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    from sda.quality_spark import _changed_rows_by_key

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("sda14-quality-change-detection-test")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        schema = "record_id string, email string, status string, event_at string"
        baseline = spark.createDataFrame(
            [("1", "a@example.test", "active", "2025-01-01")], schema
        )
        candidate = spark.createDataFrame(
            [("1", "a@example.test", "inactive", "2025-01-01")], schema
        )
        changed, compared_columns = _changed_rows_by_key(F, baseline, candidate, key="record_id")
        assert changed is not None
        assert compared_columns == ("email", "status", "event_at")
        assert changed.count() == 1
    finally:
        spark.stop()


def test_quality_entrypoint_accepts_an_explicit_artifact_bundle() -> None:
    from sda.job_entrypoints.quality_validate_spark import _supporting_artifacts

    bundle = _supporting_artifacts(
        '{"topology_result": {"metrics": {"node_count": 1, "edge_count": 0, '
        '"isolate_count": 1, "component_count": 1}, "duplicate_nodes": 0, '
        '"duplicate_edges": 0, "unknown_endpoints": 0, "self_loops": 0}}'
    )

    assert bundle is not None
    assert bundle.topology_result is not None


def test_spark_checks_materialize_the_typed_quality_report() -> None:
    from sda.quality_evidence import compose_supporting_evidence
    from sda.quality_spark import _quality_report_from_spark_checks

    report = _quality_report_from_spark_checks(
        [
            {
                "check_id": "row_count",
                "status": "PASS",
                "actual": 1,
                "expected": 1,
                "hard_gate": True,
            },
            {
                "check_id": "supporting_evidence",
                "status": "PASS",
                "evidence": {"receipt_count": 0},
                "hard_gate": False,
            },
        ],
        intended_use="qa",
        supporting_evidence=compose_supporting_evidence(None),
    )

    assert report.technical_disposition == "PASS"
    assert report.supporting_evidence.not_evaluated
    assert report.to_dict()["checks"][0]["check_id"] == "row_count"


@pytest.mark.spark
def test_quality_spark_executes_policy_receipts_and_replaces_a_run() -> None:
    from pyspark.sql import SparkSession

    from sda.quality_spark import validate_quality_spark

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("sda14-quality-test")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    database = "sda14_quality_test"
    try:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    except Exception as exc:
        spark.stop()
        pytest.skip(f"local Spark catalog is unavailable: {exc}")
    names = {
        "baseline": f"spark_catalog.{database}.baseline",
        "candidate": f"spark_catalog.{database}.candidate",
        "ledger": f"spark_catalog.{database}.ledger",
        "report": f"spark_catalog.{database}.report",
    }
    try:
        baseline_rows = [
            ("0", "u0@example.test", "active", "2025-01-01"),
            ("1", "u1@example.test", "inactive", "2025-01-02"),
            ("2", "u2@example.test", "active", "2025-01-03"),
            ("3", "u3@example.test", "inactive", "2025-01-04"),
        ]
        candidate_rows = [
            *baseline_rows[:2],
            ("2", "u2@example.test__MALFORMED", "active", "2025-01-03"),
            ("3", "U3@EXAMPLE.TEST", "inactive", "2025-01-04"),
        ]
        schema = "record_id string, email string, status string, event_at string"
        try:
            for key in ("baseline", "candidate"):
                if spark.catalog.tableExists(names[key]):
                    spark.sql(f"DROP TABLE {names[key]}")
            spark.createDataFrame(baseline_rows, schema).write.format("parquet").saveAsTable(
                names["baseline"]
            )
            spark.createDataFrame(candidate_rows, schema).write.format("parquet").saveAsTable(
                names["candidate"]
            )
            spark.createDataFrame(
                [("2", "malformed_value"), ("3", "malformed_value")],
                "record_id string, defect_type string",
            ).write.format("parquet").saveAsTable(names["ledger"])
        except Exception as exc:
            pytest.skip(f"local Spark warehouse is unavailable: {exc}")

        policy = {
            "required_columns": ["record_id", "email", "status", "event_at"],
            "unique_key": "record_id",
            "expected_count": 4,
            "expected_baseline_count": 4,
            "expected_defects": 2,
            "expected_defect_type": "malformed_value",
            "include_profile_receipt": True,
            "null_rates": {"email": 0.0},
            "distributions": [
                {
                    "id": "status_mix",
                    "column": "status",
                    "expected": {"active": 0.5, "inactive": 0.5},
                    "tolerance": 0.0,
                    "hard_gate": True,
                }
            ],
            "rules": [
                {
                    "rule_id": "status_declared",
                    "table": "candidate",
                    "predicates": [
                        {"column": "status", "operator": "in", "values": ["active", "inactive"]}
                    ],
                    "hard_gate": True,
                }
            ],
            "required_evidence_domains": [
                "profile",
                "distribution",
                "nulls",
                "business_rules",
                "noise",
            ],
        }
        result = validate_quality_spark(
            spark,
            baseline_table=names["baseline"],
            candidate_table=names["candidate"],
            report_table=names["report"],
            truth_ledger_table=names["ledger"],
            run_id="run-1",
            expected_count=4,
            expected_defects=2,
            expected_defect_type="malformed_value",
            intended_use="qa",
            quality_policy=policy,
            report_format="parquet",
        )
        assert result["technical_disposition"] == "PASS"
        assert set(result["supporting_evidence"]["domains"]) == {
            "business_rules",
            "distribution",
            "noise",
            "nulls",
            "profile",
        }
        validate_quality_spark(
            spark,
            baseline_table=names["baseline"],
            candidate_table=names["candidate"],
            report_table=names["report"],
            truth_ledger_table=names["ledger"],
            run_id="run-1",
            expected_count=4,
            expected_defects=2,
            expected_defect_type="malformed_value",
            intended_use="qa",
            quality_policy=policy,
            report_format="parquet",
        )
        assert spark.table(names["report"]).where("run_id = 'run-1'").count() == 1
    finally:
        for key in ("baseline", "candidate", "ledger", "report"):
            if spark.catalog.tableExists(names[key]):
                spark.sql(f"DROP TABLE {names[key]}")
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")
        spark.stop()
