"""Delta-backed publication state transitions for the governed Spark path."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.runtime.identifiers import QualifiedName


class PublicationSparkError(ValueError):
    """Raised when a publication transition cannot be completed safely."""


def _name(value: str) -> QualifiedName:
    try:
        return QualifiedName.parse(value)
    except Exception as exc:
        raise PublicationSparkError("expected a safe catalog.schema.table name") from exc


def _safe(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", value).strip("_")[:80] or "dataset"


def _latest(spark: Any, table: QualifiedName, *, dataset_id: str, dataset_version: str) -> dict[str, Any] | None:
    if not spark.catalog.tableExists(table.full_name):
        return None
    F = __import__("pyspark.sql.functions", fromlist=["functions"])
    row = (
        spark.table(table.quoted)
        .where(
            (F.col("dataset_id") == dataset_id)
            & (F.col("dataset_version") == dataset_version)
        )
        .orderBy(F.col("updated_at").desc())
        .limit(1)
        .first()
    )
    return row.asDict(recursive=True) if row is not None else None


def _append(spark: Any, table: QualifiedName, payload: dict[str, Any]) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{table.catalog}`.`{table.schema}`")
    spark.createDataFrame([payload]).write.format("delta").mode("append").saveAsTable(table.quoted)


def transition_publication_spark(
    spark: Any,
    *,
    action: str,
    run_id: str,
    dataset_id: str,
    dataset_version: str,
    source_table: str,
    registry_table: str,
    validation_table: str = "",
    privacy_table: str = "",
    validation_fingerprint: str = "",
    privacy_policy_ref: str = "strict-spark-v1",
    actor: str = "",
    alias: str = "",
    reason: str = "",
    approved: bool = False,
) -> dict[str, Any]:
    """Apply one idempotent, append-only publication transition.

    The registry stores transition receipts rather than mutable source rows. A
    dataset is publishable only after a passing technical report, an approved
    privacy report, and an explicit human approval transition.
    """
    normalized_action = action.strip().lower()
    if normalized_action not in {"stage", "validate", "approve", "publish", "revoke"}:
        raise PublicationSparkError("unsupported publication action")
    if any(not value.strip() for value in (run_id, dataset_id, dataset_version, source_table, registry_table)):
        raise PublicationSparkError("publication identity fields are required")
    if normalized_action in {"approve", "publish", "revoke"} and not actor.strip():
        raise PublicationSparkError("publication actor is required")
    registry = _name(registry_table)
    source = _name(source_table)
    validation = _name(validation_table) if validation_table else None
    privacy = _name(privacy_table) if privacy_table else None
    if normalized_action in {"stage", "publish"} and not spark.catalog.tableExists(source.full_name):
        raise PublicationSparkError(f"source table does not exist: {source.full_name}")
    current = _latest(
        spark,
        registry,
        dataset_id=dataset_id,
        dataset_version=dataset_version,
    )
    current_status = str(current.get("status")) if current else ""
    transitions = {
        "stage": ("", "STAGED"),
        "validate": ("STAGED", "VALIDATED"),
        "approve": ("VALIDATED", "APPROVED"),
        "publish": ("APPROVED", "PUBLISHED"),
        "revoke": ("PUBLISHED", "REVOKED"),
    }
    required_status, next_status = transitions[normalized_action]
    if current_status == next_status:
        if current is None:
            raise PublicationSparkError("publication state is inconsistent")
        return {**current, "idempotent": True}
    if current_status != required_status:
        raise PublicationSparkError(
            f"publication transition {normalized_action} requires {required_status or 'no prior state'}; "
            f"current status is {current_status or 'ABSENT'}"
        )
    if normalized_action == "stage" and not validation_fingerprint.strip():
        raise PublicationSparkError("staging requires a declared validation fingerprint")
    if normalized_action == "validate":
        if validation is None or not spark.catalog.tableExists(validation.full_name):
            raise PublicationSparkError("validation report table is required")
        F = __import__("pyspark.sql.functions", fromlist=["functions"])
        report = (
            spark.table(validation.quoted)
            .where(F.col("technical_disposition") == "PASS")
            .orderBy(F.col("run_id").desc())
            .limit(1)
            .first()
        )
        if report is None:
            raise PublicationSparkError("no passing technical validation report exists")
        validation_fingerprint = str(report["report_fingerprint"])
    elif normalized_action in {"approve", "publish", "revoke"}:
        if current is None:
            raise PublicationSparkError("publication state is missing")
        validation_fingerprint = str(current.get("validation_fingerprint", ""))
    if normalized_action == "approve":
        if not approved:
            raise PublicationSparkError("privacy approval requires explicit approval")
        if privacy is None or not spark.catalog.tableExists(privacy.full_name):
            raise PublicationSparkError("privacy report table is required")
        F = __import__("pyspark.sql.functions", fromlist=["functions"])
        report = (
            spark.table(privacy.quoted)
            .where(F.col("decision") == "APPROVED")
            .orderBy(F.col("run_id").desc())
            .limit(1)
            .first()
        )
        if report is None:
            raise PublicationSparkError("no approved privacy report exists")
        privacy_fingerprint = str(report["report_fingerprint"])
    else:
        privacy_fingerprint = str(current.get("privacy_fingerprint", "")) if current else ""
    if normalized_action == "publish" and not approved:
        raise PublicationSparkError("publishing requires explicit approval")
    if normalized_action == "revoke" and (not approved or not reason.strip()):
        raise PublicationSparkError("revocation requires approval and a reason")
    if normalized_action == "publish" and alias:
        F = __import__("pyspark.sql.functions", fromlist=["functions"])
        if spark.catalog.tableExists(registry.full_name):
            collision = (
                spark.table(registry.quoted)
                .where((F.col("alias") == alias) & (F.col("status") == "PUBLISHED"))
                .where(
                    (F.col("dataset_id") != dataset_id)
                    | (F.col("dataset_version") != dataset_version)
                )
                .limit(1)
                .count()
            )
            if collision:
                raise PublicationSparkError(f"alias already points to another dataset: {alias}")
    if normalized_action in {"publish", "revoke"}:
        property_value = "PUBLISHED" if normalized_action == "publish" else "REVOKED"
        spark.sql(
            f"ALTER TABLE {source.quoted} SET TBLPROPERTIES "
            f"('sda_publication_status' = '{property_value}', 'sda_dataset_id' = '{_safe(dataset_id)}')"
        )
    payload = {
        "run_id": run_id,
        "dataset_id": dataset_id,
        "dataset_version": dataset_version,
        "source_table": source.full_name,
        "status": next_status,
        "validation_fingerprint": validation_fingerprint,
        "privacy_policy_ref": privacy_policy_ref,
        "privacy_fingerprint": privacy_fingerprint,
        "actor": actor,
        "alias": alias,
        "reason": reason,
        "updated_at": datetime.now(UTC).isoformat(),
    }
    payload["receipt_fingerprint"] = fingerprint(payload)
    _append(spark, registry, payload)
    return {**payload, "idempotent": False}
