from __future__ import annotations

import pytest

from sda.control_center_spark import ControlCenterSparkError, _name, _safe


def test_control_center_spark_uses_safe_table_names() -> None:
    assert _name("workspace.sda_integration.snapshots").full_name.endswith("snapshots")
    assert _safe("run/one") == "run_one"


def test_control_center_spark_rejects_sql_shaped_names() -> None:
    with pytest.raises(ControlCenterSparkError, match="safe catalog.schema.table"):
        _name("workspace.sda_integration.snapshots; DROP TABLE x")
