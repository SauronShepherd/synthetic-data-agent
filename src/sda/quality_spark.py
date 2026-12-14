"""Spark quality validation for the SDA 14 fixture."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.quality import QualityCheck, QualityReport
from sda.quality_evidence import (
    PriorEvidenceArtifacts,
    QualityEvidenceError,
    QualityEvidenceReceipt,
    QualityEvidenceSummary,
    compose_supporting_evidence,
)
from sda.runtime.identifiers import QualifiedName


class QualitySparkError(ValueError):
    """Raised when a quality validation request is unsafe or unavailable."""


def _name(value: str) -> QualifiedName:
    try:
        return QualifiedName.parse(value)
    except Exception as exc:
        raise QualitySparkError("expected a safe catalog.schema.table name") from exc


def _quality_report_from_spark_checks(
    checks: Sequence[Mapping[str, Any]],
    *,
    intended_use: str,
    supporting_evidence: QualityEvidenceSummary,
) -> QualityReport:
    """Materialize the distributed checks as the same typed local report."""
    quality_checks: list[QualityCheck] = []
    for raw in checks:
        check_id = raw.get("check_id")
        status = raw.get("status")
        if not isinstance(check_id, str) or not isinstance(status, str):
            raise QualitySparkError("Spark quality checks require string identity and status")
        hard_gate = raw.get("hard_gate", True)
        if not isinstance(hard_gate, bool):
            raise QualitySparkError("Spark quality checks require a boolean hard_gate")
        evidence = {
            key: value
            for key, value in raw.items()
            if key not in {"check_id", "status", "message", "hard_gate", "evidence"}
        }
        raw_evidence = raw.get("evidence")
        if isinstance(raw_evidence, Mapping):
            evidence = {**dict(raw_evidence), **evidence}
        quality_checks.append(
            QualityCheck(
                check_id,
                status,
                str(raw.get("message") or "Spark quality validation check"),
                evidence,
                hard_gate=hard_gate,
            )
        )
    disposition = (
        "FAIL"
        if any(check.status == "FAIL" and check.hard_gate for check in quality_checks)
        else "PASS"
    )
    return QualityReport(
        tuple(quality_checks),
        intended_use,
        disposition,
        soft_score=None,
        supporting_evidence=supporting_evidence,
    )


def validate_quality_spark(
    spark: Any,
    *,
    baseline_table: str,
    candidate_table: str,
    report_table: str,
    run_id: str,
    expected_count: int,
    expected_baseline_count: int | None = None,
    expected_defects: int = 0,
    truth_ledger_table: str | None = None,
    expected_defect_type: str | None = None,
    intended_use: str = "qa",
    supporting_receipts: Sequence[Mapping[str, Any] | QualityEvidenceReceipt] | None = None,
    supporting_artifacts: PriorEvidenceArtifacts | Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Run structural gates and materialize a typed report from SDA 01-13 evidence."""
    baseline = _name(baseline_table)
    candidate = _name(candidate_table)
    report = _name(report_table)
    ledger = _name(truth_ledger_table) if truth_ledger_table else None
    input_tables = {baseline.full_name.casefold(), candidate.full_name.casefold()}
    if ledger is not None:
        input_tables.add(ledger.full_name.casefold())
    if report.full_name.casefold() in input_tables:
        raise QualitySparkError("quality report table must be separate from every input table")
    if (
        expected_count < 0
        or expected_defects < 0
        or (expected_baseline_count is not None and expected_baseline_count < 0)
    ):
        raise QualitySparkError("quality expectations must not be negative")
    if not spark.catalog.tableExists(baseline.full_name):
        raise QualitySparkError(f"baseline table does not exist: {baseline.full_name}")
    if not spark.catalog.tableExists(candidate.full_name):
        raise QualitySparkError(f"candidate table does not exist: {candidate.full_name}")
    if ledger is not None and not spark.catalog.tableExists(ledger.full_name):
        raise QualitySparkError(f"truth ledger table does not exist: {ledger.full_name}")
    left = spark.table(baseline.quoted)
    right = spark.table(candidate.quoted)
    F = __import__("pyspark.sql.functions", fromlist=["functions"])
    baseline_count = left.count()
    candidate_count = right.count()
    required = {"record_id", "email", "status", "event_at"}
    baseline_missing = sorted(required - set(left.columns))
    missing = sorted(required - set(right.columns))
    has_record_id = "record_id" in right.columns
    has_email = "email" in right.columns
    null_keys = (
        right.where(F.col("record_id").isNull()).limit(1).count() if has_record_id else None
    )
    duplicate_keys = (
        right.groupBy("record_id").count().where(F.col("count") > 1).limit(1).count()
        if has_record_id
        else None
    )
    malformed = right.where(F.col("email").rlike(r"__MALFORMED$")).count() if has_email else None
    ledger_count = ledger_type_mismatch = ledger_missing_rows = ledger_duplicate_rows = None
    if ledger is not None:
        ledger_frame = spark.table(ledger.quoted)
        required_ledger = {"record_id", "defect_type"}
        missing_ledger_columns = sorted(required_ledger - set(ledger_frame.columns))
        if missing_ledger_columns:
            raise QualitySparkError(
                "truth ledger is missing required columns: " + ", ".join(missing_ledger_columns)
            )
        ledger_count = ledger_frame.count()
        ledger_duplicate_rows = (
            ledger_frame.groupBy("record_id").count().where(F.col("count") > 1).limit(1).count()
        )
        if has_record_id:
            ledger_missing_rows = (
                ledger_frame.select("record_id")
                .join(right.select("record_id").distinct(), "record_id", "left_anti")
                .limit(1)
                .count()
            )
        if expected_defect_type:
            ledger_type_mismatch = (
                ledger_frame.where(
                    F.col("defect_type").isNull() | (F.col("defect_type") != expected_defect_type)
                )
                .limit(1)
                .count()
            )
    actual_defects = ledger_count if ledger is not None else malformed
    candidate_defects = malformed
    try:
        supporting = compose_supporting_evidence(
            supporting_receipts,
            artifacts=supporting_artifacts,
        )
    except QualityEvidenceError as exc:
        raise QualitySparkError(str(exc)) from exc
    checks = [
        {
            "check_id": "baseline_row_count",
            "status": (
                "PASS"
                if expected_baseline_count is None or baseline_count == expected_baseline_count
                else "FAIL"
            ),
            "actual": baseline_count,
            "expected": expected_baseline_count,
            "hard_gate": True,
        },
        {
            "check_id": "baseline_schema",
            "status": "PASS" if not baseline_missing else "FAIL",
            "missing": baseline_missing,
            "hard_gate": True,
        },
        {
            "check_id": "row_count",
            "status": "PASS" if candidate_count == expected_count else "FAIL",
            "actual": candidate_count,
            "expected": expected_count,
            "hard_gate": True,
        },
        {
            "check_id": "schema",
            "status": "PASS" if not missing else "FAIL",
            "missing": missing,
            "hard_gate": True,
        },
        {
            "check_id": "key_nulls",
            "status": "PASS" if null_keys == 0 else "FAIL",
            "null_keys": null_keys,
            "hard_gate": True,
        },
        {
            "check_id": "key_duplicates",
            "status": "PASS" if duplicate_keys == 0 else "FAIL",
            "duplicate_keys": duplicate_keys,
            "hard_gate": True,
        },
        {
            "check_id": "expected_defects",
            "status": (
                "PASS"
                if actual_defects is not None
                and candidate_defects is not None
                and actual_defects == expected_defects
                and (ledger is None or candidate_defects == expected_defects)
                else "FAIL"
            ),
            "actual": actual_defects,
            "candidate_markers": candidate_defects,
            "expected": expected_defects,
            "missing_columns": sorted(
                column for column, present in (("email", has_email),) if not present
            ),
            "hard_gate": True,
        },
    ]
    if ledger is not None:
        checks.append(
            {
                "check_id": "truth_ledger",
                "rows": ledger_count,
                "expected_defect_type": expected_defect_type,
                "type_mismatch_rows": ledger_type_mismatch,
                "missing_candidate_rows": ledger_missing_rows,
                "duplicate_ledger_rows": ledger_duplicate_rows,
                "missing_candidate_key": not has_record_id,
                "status": "PASS"
                if has_record_id
                and not any(
                    value
                    for value in (
                        ledger_type_mismatch,
                        ledger_missing_rows,
                        ledger_duplicate_rows,
                    )
                )
                else "FAIL",
                "hard_gate": True,
            }
        )
    for receipt in supporting.receipts:
        checks.append(
            {
                "check_id": f"evidence:{receipt.domain}:{receipt.receipt_id}",
                "status": receipt.status,
                "message": "typed prior-series evidence receipt",
                "evidence": receipt.to_dict(),
                "hard_gate": receipt.hard_gate,
            }
        )
    support_status = (
        "FAIL"
        if supporting.hard_failures
        else "WARN"
        if supporting.not_evaluated or supporting.soft_warnings
        else "PASS"
    )
    checks.append(
        {
            "check_id": "supporting_evidence",
            "status": support_status,
            "message": "prior-series evidence receipts are recorded without a universal score",
            "hard_gate": bool(supporting.hard_failures),
            "evidence": supporting.to_dict(),
        }
    )
    quality_report = _quality_report_from_spark_checks(
        checks,
        intended_use=intended_use,
        supporting_evidence=supporting,
    )
    quality_report_dict = quality_report.to_dict()
    status = quality_report.technical_disposition
    payload = {
        "run_id": run_id,
        "intended_use": intended_use,
        "technical_disposition": status,
        "baseline_rows": baseline_count,
        "candidate_rows": candidate_count,
        "baseline_table": baseline.full_name,
        "candidate_table": candidate.full_name,
        "report_table": report.full_name,
        "supporting_evidence": supporting.to_dict(),
        "checks": checks,
        "quality_report": quality_report_dict,
        "quality_report_fingerprint": quality_report_dict["fingerprint"],
    }
    payload["report_fingerprint"] = fingerprint(payload)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{report.catalog}`.`{report.schema}`")
    spark.createDataFrame(
        [
            {
                "run_id": run_id,
                "intended_use": intended_use,
                "technical_disposition": status,
                "report_fingerprint": payload["report_fingerprint"],
                "report_json": json.dumps(payload, sort_keys=True),
            }
        ]
    ).write.format("delta").mode("append").saveAsTable(report.quoted)
    if status != "PASS":
        raise QualitySparkError("quality output failed a hard validation gate")
    return payload
