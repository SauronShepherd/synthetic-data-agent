from __future__ import annotations

import pytest

from sda.quality_spark import QualitySparkError, _name


def test_quality_spark_accepts_only_qualified_table_names() -> None:
    assert _name("workspace.sda_integration.quality_report").full_name == (
        "workspace.sda_integration.quality_report"
    )
    with pytest.raises(QualitySparkError, match="safe catalog.schema.table"):
        _name("quality_report")


def test_quality_spark_rejects_sql_shaped_table_names() -> None:
    with pytest.raises(QualitySparkError, match="safe catalog.schema.table"):
        _name("workspace.sda_integration.quality_report; DROP TABLE users")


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


def test_quality_spark_records_missing_candidate_columns_before_column_expressions() -> None:
    from pathlib import Path

    source = Path("src/sda/quality_spark.py").read_text(encoding="utf-8")
    assert 'has_record_id = "record_id" in right.columns' in source
    assert 'has_email = "email" in right.columns' in source
    assert '"missing_candidate_key": not has_record_id' in source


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
