"""Governed, aggregate-only query execution over an approved semantic view."""

from __future__ import annotations

import json
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.runtime.identifiers import QualifiedName


class SemanticQuerySparkError(PermissionError):
    """Raised when a semantic question is not approved or cannot be answered."""


_QUESTIONS = {"row_count", "column_count", "status_counts", "customers_by_region"}


def _name(value: str) -> QualifiedName:
    try:
        return QualifiedName.parse(value)
    except Exception as exc:
        raise SemanticQuerySparkError("expected a safe catalog.schema.table name") from exc


def execute_semantic_query_spark(
    spark: Any,
    *,
    run_id: str,
    view_table: str,
    registry_table: str,
    answer_table: str,
    question_id: str,
    evidence_status: str = "APPROVED",
    stale: bool = False,
) -> dict[str, Any]:
    """Answer one reviewed question using aggregate results only."""
    view = _name(view_table)
    registry = _name(registry_table)
    answer = _name(answer_table)
    if len({name.full_name.casefold() for name in (view, registry, answer)}) != 3:
        raise SemanticQuerySparkError("view, registry and answer must be separate")
    if not run_id.strip() or question_id not in _QUESTIONS:
        raise SemanticQuerySparkError("question is outside the reviewed benchmark set")
    if evidence_status != "APPROVED" or stale:
        raise SemanticQuerySparkError("semantic evidence is not current approved evidence")
    if any(fragment in view.full_name.lower() for fragment in ("source", "truth_ledger", "secret")):
        raise SemanticQuerySparkError("raw or prohibited views cannot be queried")
    if not spark.catalog.tableExists(view.full_name):
        raise SemanticQuerySparkError(f"semantic view does not exist: {view.full_name}")
    if not spark.catalog.tableExists(registry.full_name):
        raise SemanticQuerySparkError("semantic registry does not exist")
    F = __import__("pyspark.sql.functions", fromlist=["functions"])
    approved = (
        spark.table(registry.quoted)
        .where(
            (F.col("view_table") == view.full_name)
            & (F.col("run_id") == run_id)
            & (F.col("approval_status") == "APPROVED")
        )
        .limit(1)
        .count()
    )
    if approved != 1:
        raise SemanticQuerySparkError("semantic view is not registered as approved")
    registry_columns = getattr(spark.table(registry.quoted), "columns", ())
    if "evidence_verified" in registry_columns:
        verified = (
            spark.table(registry.quoted)
            .where(
                (F.col("view_table") == view.full_name)
                & (F.col("run_id") == run_id)
                & (F.col("approval_status") == "APPROVED")
                & F.col("evidence_verified")
            )
            .limit(1)
            .count()
        )
        if verified != 1:
            raise SemanticQuerySparkError("semantic evidence was not independently verified")
    frame = spark.table(view.quoted)
    if question_id == "row_count":
        result: dict[str, Any] = {"row_count": frame.count()}
    elif question_id == "column_count":
        result = {"column_count": len(frame.columns)}
    elif question_id == "status_counts":
        if "status" not in frame.columns:
            raise SemanticQuerySparkError("status_counts requires an approved status column")
        rows = frame.groupBy("status").count().orderBy("status").limit(101).collect()
        if len(rows) > 100:
            raise SemanticQuerySparkError("status_counts exceeds 100 groups")
        if any(row["status"] is None for row in rows):
            raise SemanticQuerySparkError("status_counts requires non-null status values")
        if len({str(row["status"]) for row in rows}) != len(rows):
            raise SemanticQuerySparkError("status labels must be distinct as strings")
        result = {"status_counts": {str(row["status"]): int(row["count"]) for row in rows}}
    else:
        if "region" not in frame.columns:
            raise SemanticQuerySparkError("customers_by_region requires an approved region column")
        rows = frame.groupBy("region").count().orderBy("region").limit(101).collect()
        if len(rows) > 100:
            raise SemanticQuerySparkError("customers_by_region exceeds 100 groups")
        if any(row["region"] is None for row in rows):
            raise SemanticQuerySparkError("customers_by_region requires non-null region values")
        if len({str(row["region"]) for row in rows}) != len(rows):
            raise SemanticQuerySparkError("region labels must be distinct as strings")
        result = {"customers_by_region": {str(row["region"]): int(row["count"]) for row in rows}}
    payload = {
        "run_id": run_id,
        "view_table": view.full_name,
        "question_id": question_id,
        "evidence_status": evidence_status,
        "result": result,
        "provenance": {"view_table": view.full_name, "registry_table": registry.full_name},
    }
    payload["answer_fingerprint"] = fingerprint(payload)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{answer.catalog}`.`{answer.schema}`")
    spark.createDataFrame(
        [
            {
                "run_id": run_id,
                "view_table": view.full_name,
                "question_id": question_id,
                "answer_fingerprint": payload["answer_fingerprint"],
                "answer_json": json.dumps(payload, sort_keys=True),
            }
        ]
    ).write.format("delta").mode("append").saveAsTable(answer.quoted)
    return payload
