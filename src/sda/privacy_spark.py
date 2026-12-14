"""Raw-value-free privacy validation for governed Spark outputs."""

from __future__ import annotations

import json
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.runtime.identifiers import QualifiedName


class PrivacySparkError(ValueError):
    """Raised when a privacy gate cannot approve the candidate."""


def _name(value: str) -> QualifiedName:
    try:
        return QualifiedName.parse(value)
    except Exception as exc:
        raise PrivacySparkError("expected a safe catalog.schema.table name") from exc


def _columns(value: tuple[str, ...] | list[str] | str) -> tuple[str, ...]:
    if isinstance(value, str):
        values = tuple(item.strip() for item in value.split(",") if item.strip())
    else:
        values = tuple(item.strip() for item in value if item.strip())
    if any("." in item or "`" in item for item in values):
        raise PrivacySparkError("privacy columns must be unqualified column names")
    return values


def validate_privacy_spark(
    spark: Any,
    *,
    candidate_table: str,
    report_table: str,
    run_id: str,
    direct_identifier_columns: tuple[str, ...] | str = (),
    approved_columns: tuple[str, ...] | str = (),
    quasi_identifier_columns: tuple[str, ...] | str = (),
    reference_table: str | None = None,
    max_duplicate_rows: int = 0,
    max_reference_matches: int = 0,
    min_quasi_group_size: int = 2,
    policy_ref: str = "strict-spark-v1",
) -> dict[str, Any]:
    """Evaluate direct identifiers, rare groups, duplicates, and memorization.

    Only counts and SHA-256 fingerprints leave the Spark execution plan; raw
    candidate and reference values are never serialized into the report.
    """
    candidate = _name(candidate_table)
    report = _name(report_table)
    reference = _name(reference_table) if reference_table else None
    input_tables = {candidate.full_name.casefold()}
    if reference is not None:
        input_tables.add(reference.full_name.casefold())
    if report.full_name.casefold() in input_tables:
        raise PrivacySparkError("privacy report table must be separate from every input table")
    direct = _columns(direct_identifier_columns)
    approved = set(_columns(approved_columns))
    quasi = _columns(quasi_identifier_columns)
    if min_quasi_group_size < 1 or max_duplicate_rows < 0 or max_reference_matches < 0:
        raise PrivacySparkError("privacy thresholds are invalid")
    if not spark.catalog.tableExists(candidate.full_name):
        raise PrivacySparkError(f"candidate table does not exist: {candidate.full_name}")
    if reference is not None and not spark.catalog.tableExists(reference.full_name):
        raise PrivacySparkError(f"reference table does not exist: {reference.full_name}")
    frame = spark.table(candidate.quoted)
    available = set(frame.columns)
    F = __import__("pyspark.sql.functions", fromlist=["functions"])
    checks: list[dict[str, Any]] = []
    for column in direct:
        if column not in available:
            checks.append(
                {"check_id": f"direct_identifier:{column}", "status": "FAIL", "reason": "missing"}
            )
        else:
            checks.append(
                {
                    "check_id": f"direct_identifier:{column}",
                    "status": "PASS" if column in approved else "FAIL",
                    "reason": "approved" if column in approved else "explicit approval required",
                }
            )
    missing_quasi = sorted(set(quasi) - available)
    if missing_quasi:
        checks.append(
            {
                "check_id": "quasi_identifier",
                "status": "FAIL",
                "reason": "missing",
                "missing": missing_quasi,
            }
        )
    elif quasi:
        quasi_columns = sorted(quasi)
        rare_groups = (
            frame.groupBy(*[F.col(column) for column in quasi_columns])
            .count()
            .where(F.col("count") < min_quasi_group_size)
            .count()
        )
        checks.append(
            {
                "check_id": "quasi_identifier",
                "status": "PASS" if rare_groups == 0 else "WARN",
                "columns": quasi_columns,
                "rare_groups": rare_groups,
                "minimum_group_size": min_quasi_group_size,
            }
        )
    row_columns = sorted(frame.columns)
    row_hash = F.sha2(F.to_json(F.struct(*[F.col(column) for column in row_columns])), 256)
    hashed = frame.select(row_hash.alias("__row_hash"))
    duplicate_rows = (
        hashed.groupBy("__row_hash")
        .count()
        .where(F.col("count") > 1)
        .select(F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("duplicates"))
        .first()["duplicates"]
    )
    duplicate_rows = int(duplicate_rows or 0)
    checks.append(
        {
            "check_id": "duplicate_rows",
            "status": "PASS" if duplicate_rows <= max_duplicate_rows else "FAIL",
            "duplicates": duplicate_rows,
            "budget": max_duplicate_rows,
        }
    )
    reference_matches = 0
    if reference is not None:
        reference_frame = spark.table(reference.quoted)
        reference_columns = sorted(reference_frame.columns)
        if reference_columns != row_columns:
            checks.append(
                {
                    "check_id": "reference_schema",
                    "status": "FAIL",
                    "candidate_columns": row_columns,
                    "reference_columns": reference_columns,
                }
            )
        else:
            reference_hash = reference_frame.select(
                F.sha2(
                    F.to_json(F.struct(*[F.col(column) for column in reference_columns])), 256
                ).alias("__row_hash")
            ).distinct()
            reference_matches = hashed.join(reference_hash, "__row_hash", "inner").count()
        checks.append(
            {
                "check_id": "reference_matches",
                "status": "PASS" if reference_matches <= max_reference_matches else "FAIL",
                "matches": reference_matches,
                "budget": max_reference_matches,
            }
        )
    decision = "APPROVED" if all(check["status"] != "FAIL" for check in checks) else "REJECTED"
    payload = {
        "run_id": run_id,
        "candidate_table": candidate.full_name,
        "policy_ref": policy_ref,
        "decision": decision,
        "checks": checks,
        "candidate_rows": frame.count(),
        "reference_matches": reference_matches,
    }
    payload["report_fingerprint"] = fingerprint(payload)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{report.catalog}`.`{report.schema}`")
    spark.createDataFrame(
        [
            {
                "run_id": run_id,
                "decision": decision,
                "report_fingerprint": payload["report_fingerprint"],
                "report_json": json.dumps(payload, sort_keys=True),
            }
        ]
    ).write.format("delta").mode("append").saveAsTable(report.quoted)
    if decision != "APPROVED":
        raise PrivacySparkError("privacy output failed a hard validation gate")
    return payload
