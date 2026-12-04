"""Safe, read-only control-center projection over governed Delta evidence."""

from __future__ import annotations

import json
import re
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.runtime.identifiers import QualifiedName


class ControlCenterSparkError(ValueError):
    """Raised when a control-center projection cannot be built safely."""


def _name(value: str) -> QualifiedName:
    try:
        return QualifiedName.parse(value)
    except Exception as exc:
        raise ControlCenterSparkError("expected a safe catalog.schema.table name") from exc


def _safe(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", value).strip("_")[:80] or "run"


def project_control_center_spark(
    spark: Any,
    *,
    run_id: str,
    output_table: str,
    source_tables: tuple[str, ...] | str,
) -> dict[str, Any]:
    """Project counts and dispositions without selecting source rows."""
    output = _name(output_table)
    if not run_id.strip():
        raise ControlCenterSparkError("run_id is required")
    table_values = (
        tuple(item.strip() for item in source_tables.split(",") if item.strip())
        if isinstance(source_tables, str)
        else tuple(source_tables)
    )
    sources = tuple(_name(value) for value in table_values)
    table_summaries: list[dict[str, Any]] = []
    for source in sources:
        if not spark.catalog.tableExists(source.full_name):
            table_summaries.append({"table": source.full_name, "status": "MISSING"})
            continue
        frame = spark.table(source.quoted)
        summary: dict[str, Any] = {
            "table": source.full_name,
            "status": "AVAILABLE",
            "row_count": frame.count(),
            "columns": sorted(frame.columns),
        }
        for column in ("status", "technical_disposition", "decision", "operation"):
            if column in frame.columns:
                values = [row[column] for row in frame.select(column).distinct().limit(20).collect()]
                summary[f"{column}_values"] = sorted(str(value) for value in values)
        table_summaries.append(summary)
    snapshot = {
        "run_id": run_id,
        "source_rows_exposed": False,
        "table_count": len(table_summaries),
        "available_table_count": sum(item["status"] == "AVAILABLE" for item in table_summaries),
        "tables": table_summaries,
    }
    snapshot["snapshot_fingerprint"] = fingerprint(snapshot)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{output.catalog}`.`{output.schema}`")
    spark.createDataFrame(
        [
            {
                "run_id": run_id,
                "read_only": True,
                "source_rows_exposed": False,
                "snapshot_fingerprint": snapshot["snapshot_fingerprint"],
                "snapshot_json": json.dumps(snapshot, sort_keys=True),
            }
        ]
    ).write.format("delta").mode("append").saveAsTable(output.quoted)
    return snapshot
