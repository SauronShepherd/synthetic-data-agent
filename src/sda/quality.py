"""Fit-for-purpose quality evidence without turning validation into approval."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.quality_evidence import (
    PriorEvidenceArtifacts,
    QualityEvidenceError,
    QualityEvidenceReceipt,
    QualityEvidenceSummary,
    compose_supporting_evidence,
)


class QualityError(ValueError):
    """Raised when a quality expectation is internally inconsistent."""


@dataclass(frozen=True, slots=True)
class QualityCheck:
    check_id: str
    status: str
    message: str
    evidence: dict[str, Any]
    hard_gate: bool = True

    def __post_init__(self) -> None:
        if not self.check_id.strip() or self.status not in {"PASS", "WARN", "FAIL"}:
            raise QualityError("quality check identity and status are required")
        if not self.message.strip():
            raise QualityError("quality check message is required")
        if not isinstance(self.hard_gate, bool):
            raise QualityError("quality check hard_gate must be boolean")

    def to_dict(self) -> dict[str, Any]:
        return {
            "check_id": self.check_id,
            "status": self.status,
            "message": self.message,
            "evidence": dict(self.evidence),
            "hard_gate": self.hard_gate,
        }


@dataclass(frozen=True, slots=True)
class QualityReport:
    checks: tuple[QualityCheck, ...]
    intended_use: str
    technical_disposition: str
    soft_score: float | None = None
    schema_version: str = "quality-report-v2"
    supporting_evidence: QualityEvidenceSummary = field(
        default_factory=QualityEvidenceSummary.empty
    )

    def __post_init__(self) -> None:
        if not self.intended_use.strip():
            raise QualityError("quality intended use is required")
        if self.technical_disposition not in {"PASS", "FAIL"}:
            raise QualityError("quality technical disposition must be PASS or FAIL")
        if len({check.check_id for check in self.checks}) != len(self.checks):
            raise QualityError("quality check IDs must be unique")
        expected = (
            "FAIL"
            if any(check.status == "FAIL" and check.hard_gate for check in self.checks)
            else "PASS"
        )
        if self.technical_disposition != expected:
            raise QualityError("quality disposition does not match hard-gate checks")
        if self.soft_score is not None and not 0.0 <= self.soft_score <= 1.0:
            raise QualityError("quality soft_score must be between zero and one")
        if not isinstance(self.supporting_evidence, QualityEvidenceSummary):
            raise QualityError("quality supporting_evidence must be a typed evidence summary")

    @property
    def fingerprint(self) -> str:
        return str(fingerprint(self))

    def to_dict(self) -> dict[str, Any]:
        return {
            "checks": tuple(check.to_dict() for check in self.checks),
            "intended_use": self.intended_use,
            "technical_disposition": self.technical_disposition,
            "soft_score": self.soft_score,
            "supporting_evidence": self.supporting_evidence.to_dict(),
            "fingerprint": self.fingerprint,
            "schema_version": self.schema_version,
        }


def evaluate_quality(
    rows: tuple[dict[str, Any], ...],
    *,
    expected_count: int,
    required_columns: tuple[str, ...],
    unique_key: str,
    intended_use: str,
    supporting_receipts: Sequence[Mapping[str, Any] | QualityEvidenceReceipt] = (),
    supporting_artifacts: PriorEvidenceArtifacts | Mapping[str, Any] | None = None,
) -> QualityReport:
    """Evaluate a bounded fixture and attach typed prior-series evidence."""
    if expected_count < 0:
        raise QualityError("expected_count must not be negative")
    columns = set().union(*(row.keys() for row in rows)) if rows else set()
    checks = [
        QualityCheck(
            "row_count",
            "PASS" if len(rows) == expected_count else "FAIL",
            "row count matches the frozen expectation",
            {"actual": len(rows), "expected": expected_count},
        ),
        QualityCheck(
            "schema",
            "PASS"
            if set(required_columns).issubset(columns)
            and all(set(required_columns).issubset(row) for row in rows)
            else "FAIL",
            "required columns are present",
            {
                "required": required_columns,
                "missing": sorted(set(required_columns) - columns),
                "rows_missing_required_columns": sum(
                    not set(required_columns).issubset(row) for row in rows
                ),
            },
        ),
    ]
    values = [row.get(unique_key) for row in rows]
    try:
        distinct_values = set(values)
    except TypeError as exc:
        raise QualityError("unique key values must be hashable scalars") from exc
    unique = len(values) == len(distinct_values) and None not in values
    checks.append(
        QualityCheck(
            f"unique:{unique_key}",
            "PASS" if unique else "FAIL",
            "key is unique and non-null",
            {"rows": len(values), "distinct": len(distinct_values), "nulls": values.count(None)},
        )
    )
    try:
        supporting = compose_supporting_evidence(
            supporting_receipts,
            artifacts=supporting_artifacts,
        )
    except QualityEvidenceError as exc:
        raise QualityError(str(exc)) from exc
    for receipt in supporting.receipts:
        checks.append(
            QualityCheck(
                f"evidence:{receipt.domain}:{receipt.receipt_id}",
                receipt.status,
                "typed prior-series evidence receipt",
                receipt.to_dict(),
                hard_gate=receipt.hard_gate,
            )
        )
    support_status = (
        "FAIL"
        if supporting.hard_failures
        else "WARN"
        if supporting.not_evaluated or supporting.soft_warnings
        else "PASS"
    )
    checks.append(
        QualityCheck(
            "supporting_evidence",
            support_status,
            "prior-series evidence receipts are recorded without a universal score",
            supporting.to_dict(),
            hard_gate=bool(supporting.hard_failures),
        )
    )
    # Keep the optional local score over the direct structural checks only.
    # Prior-domain receipts remain visible and typed, but are never flattened
    # into a universal quality number.
    score_checks = [
        check
        for check in checks
        if not check.check_id.startswith("evidence:")
        and check.check_id != "supporting_evidence"
    ]
    score = sum(check.status == "PASS" for check in score_checks) / len(score_checks)
    return QualityReport(
        tuple(checks),
        intended_use,
        "FAIL" if any(c.status == "FAIL" and c.hard_gate for c in checks) else "PASS",
        score,
        supporting_evidence=supporting,
    )
