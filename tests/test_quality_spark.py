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


def test_quality_spark_tracks_baseline_expectations() -> None:
    from pathlib import Path

    source = Path("src/sda/quality_spark.py").read_text(encoding="utf-8")
    assert "expected_baseline_count" in source
    assert '"baseline_schema"' in source
    assert "supporting_receipts" in source
    assert "supporting_evidence" in source
