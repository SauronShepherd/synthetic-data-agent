"""Run-scoped, Delta-backed operational actions for SDA 19/20."""

from __future__ import annotations

import re
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.operations import ResourceBudget
from sda.orchestration import OperationGuard
from sda.runtime.identifiers import QualifiedName


class OperationsSparkError(ValueError):
    """Raised when a governed Spark action cannot be executed safely."""


def _name(value: str) -> QualifiedName:
    try:
        return QualifiedName.parse(value)
    except Exception as exc:
        raise OperationsSparkError("expected a safe catalog.schema.table name") from exc


def _schema(value: str) -> tuple[str, str]:
    parts = value.split(".")
    if len(parts) != 2 or any(not part.strip() for part in parts):
        raise OperationsSparkError("staging schema must be catalog.schema")
    _name(f"{parts[0]}.{parts[1]}.placeholder")
    return parts[0], parts[1]


def _safe(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", value).strip("_")[:80] or "run"


def action_table_names(staging_schema: str, run_id: str) -> tuple[str, str]:
    catalog, schema = _schema(staging_schema)
    suffix = _safe(run_id)
    return (
        f"{catalog}.{schema}.sda_quarantine__{suffix}",
        f"{catalog}.{schema}.sda_operation_receipts__{suffix}",
    )


def execute_operation_spark(
    spark: Any,
    *,
    run_id: str,
    operation: str,
    target_table: str,
    staging_schema: str,
    approved: bool = False,
    max_rows: int = 100_000,
) -> dict[str, Any]:
    """Authorize and execute a bounded retry, quarantine, or revoke action."""
    target = _name(target_table)
    if not run_id.strip() or max_rows < 0:
        raise OperationsSparkError("run_id and non-negative max_rows are required")
    if not spark.catalog.tableExists(target.full_name):
        raise OperationsSparkError(f"target table does not exist: {target.full_name}")
    guard = OperationGuard(
        allowed_operations=("retry", "quarantine", "revoke"),
        budget=ResourceBudget(max_rows=max_rows),
    )
    try:
        authorization = guard.authorize(
            run_id=run_id,
            operation=operation,
            target=target.full_name,
            approved=approved,
        )
    except PermissionError as exc:
        raise OperationsSparkError(str(exc)) from exc
    frame = spark.table(target.quoted)
    rows = frame.count()
    if rows > max_rows:
        raise OperationsSparkError(f"rows budget exceeded: {rows} > {max_rows}")
    quarantine_table, receipt_table = action_table_names(staging_schema, run_id)
    catalog, schema = _schema(staging_schema)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    output_table = target.full_name
    if operation == "quarantine" or operation == "retry":
        frame.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(quarantine_table)
        output_table = quarantine_table
    elif operation == "revoke":
        spark.sql(
            f"ALTER TABLE {target.quoted} SET TBLPROPERTIES "
            "('sda_publication_status' = 'REVOKED')"
        )
    else:
        raise OperationsSparkError(f"operation is not allowed: {operation}")
    receipt = {
        "run_id": run_id,
        "operation": operation,
        "target_table": target.full_name,
        "output_table": output_table,
        "rows": rows,
        "status": "EXECUTED",
        "approved": approved,
        "policy_fingerprint": authorization.policy_fingerprint,
        "receipt_fingerprint": fingerprint(
            {"run_id": run_id, "operation": operation, "target_table": target.full_name, "rows": rows}
        ),
    }
    spark.createDataFrame([receipt]).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(receipt_table)
    return {**receipt, "receipt_table": receipt_table}
