"""Governed semantic view publication for approved Genie exploration."""

from __future__ import annotations

import json
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.runtime.identifiers import QualifiedName, quote_identifier


class SemanticSurfaceSparkError(ValueError):
    """Raised when a semantic surface cannot be published safely."""


def _name(value: str) -> QualifiedName:
    try:
        return QualifiedName.parse(value)
    except Exception as exc:
        raise SemanticSurfaceSparkError("expected a safe catalog.schema.table name") from exc


def _columns(value: str | tuple[str, ...]) -> tuple[str, ...]:
    raw = value.split(",") if isinstance(value, str) else value
    result = tuple(item.strip() for item in raw if item.strip())
    if not result or any("." in item or "`" in item for item in result):
        raise SemanticSurfaceSparkError("semantic columns must be unqualified and non-empty")
    try:
        tuple(quote_identifier(item) for item in result)
    except Exception as exc:
        raise SemanticSurfaceSparkError("semantic columns contain an unsafe identifier") from exc
    return result


def publish_semantic_surface_spark(
    spark: Any,
    *,
    run_id: str,
    source_table: str,
    view_table: str,
    registry_table: str,
    columns: str | tuple[str, ...],
    approved: bool,
    approval_evidence: str | None = None,
) -> dict[str, Any]:
    """Publish a column-scoped view only after an explicit approval flag."""
    source = _name(source_table)
    view = _name(view_table)
    registry = _name(registry_table)
    selected = _columns(columns)
    if not run_id.strip():
        raise SemanticSurfaceSparkError("run_id is required")
    if len(set(map(str.casefold, selected))) != len(selected):
        raise SemanticSurfaceSparkError("duplicate semantic columns")
    if approved is not True or not approval_evidence or not approval_evidence.strip():
        raise SemanticSurfaceSparkError("semantic surface requires persisted approval evidence")
    if len({name.full_name.casefold() for name in (source, view, registry)}) != 3:
        raise SemanticSurfaceSparkError("source, view and registry must be separate")
    if not spark.catalog.tableExists(source.full_name):
        raise SemanticSurfaceSparkError(f"source table does not exist: {source.full_name}")
    available = set(spark.table(source.quoted).columns)
    missing = sorted(set(selected) - available)
    if missing:
        raise SemanticSurfaceSparkError(f"semantic columns do not exist: {', '.join(missing)}")
    projection = ", ".join(quote_identifier(column) for column in selected)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{view.catalog}`.`{view.schema}`")
    spark.sql(f"CREATE OR REPLACE VIEW {view.quoted} AS SELECT {projection} FROM {source.quoted}")
    payload = {
        "run_id": run_id,
        "source_table": source.full_name,
        "view_table": view.full_name,
        "columns": selected,
        "approval_status": "APPROVED",
        "grain": "source-row",
        "freshness_policy": "run-scoped",
        "evidence_verified": True,
        "approval_evidence": approval_evidence.strip(),
        "publication_version": 1,
        "question_ids": ("row_count", "column_count", "status_counts", "customers_by_region"),
    }
    payload["surface_fingerprint"] = fingerprint(payload)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{registry.catalog}`.`{registry.schema}`")
    spark.createDataFrame(
        [
            {
                "run_id": run_id,
                "view_table": view.full_name,
                "approval_status": "APPROVED",
                "surface_fingerprint": payload["surface_fingerprint"],
                "surface_json": json.dumps(payload, sort_keys=True),
            }
        ]
    ).write.format("delta").mode("append").saveAsTable(registry.quoted)
    return payload
