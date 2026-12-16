from __future__ import annotations

import pytest

from sda.privacy_spark import PrivacySparkError, _columns, _name


def test_privacy_spark_accepts_safe_table_names() -> None:
    assert _name("workspace.sda_integration.privacy_reports").full_name == (
        "workspace.sda_integration.privacy_reports"
    )


def test_privacy_spark_rejects_sql_shaped_names() -> None:
    with pytest.raises(PrivacySparkError, match="safe catalog.schema.table"):
        _name("workspace.sda_integration.reports; DROP TABLE users")


def test_privacy_columns_are_unqualified() -> None:
    assert _columns("email, region") == ("email", "region")
    with pytest.raises(PrivacySparkError, match="unqualified"):
        _columns("customer.email")


def test_privacy_source_requires_a_separate_report_table() -> None:
    from pathlib import Path

    source = Path("src/sda/privacy_spark.py").read_text(encoding="utf-8")
    assert '"privacy report table must be separate from every input table"' in source
    assert "report.full_name.casefold()" in source
