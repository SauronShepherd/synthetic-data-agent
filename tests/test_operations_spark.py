from __future__ import annotations

import pytest

from sda.operations_spark import OperationsSparkError, action_table_names


def test_operation_table_names_are_run_scoped() -> None:
    quarantine, receipt = action_table_names("workspace.sda_integration", "run/one")
    assert quarantine.endswith("sda_quarantine__run_one")
    assert receipt.endswith("sda_operation_receipts__run_one")


def test_operation_table_names_reject_unsafe_schema() -> None:
    with pytest.raises(OperationsSparkError, match="catalog.schema"):
        action_table_names("workspace", "run")
