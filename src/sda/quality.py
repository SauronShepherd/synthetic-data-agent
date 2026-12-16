"""Fit-for-purpose quality evidence without turning validation into approval."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.quality_evidence import (
    BusinessRuleEvidenceMetrics,
    DistributionEvidenceMetrics,
    NullEvidenceMetrics,
    PriorEvidenceArtifacts,
    QualityEvidenceError,
    QualityEvidenceReceipt,
    QualityEvidenceSummary,
    compose_supporting_evidence,
    normalize_receipts,
)
from sda.quality_policy import QualityPolicy, QualityPolicyError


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
    quality_policy: QualityPolicy | Mapping[str, Any] | None = None,
) -> QualityReport:
    """Evaluate a bounded fixture and attach typed prior-series evidence."""
    try:
        policy = (
            quality_policy
            if isinstance(quality_policy, QualityPolicy)
            else QualityPolicy.from_mapping(quality_policy)
        )
    except QualityPolicyError as exc:
        raise QualityError(str(exc)) from exc
    _check_policy_argument(policy.expected_count, expected_count, "expected_count")
    if policy.required_columns and tuple(required_columns) != policy.required_columns:
        raise QualityError("required_columns must match the quality policy")
    if policy.unique_key is not None and unique_key != policy.unique_key:
        raise QualityError("unique_key must match the quality policy")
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
    generated_receipts: list[QualityEvidenceReceipt] = []
    if policy.include_profile_receipt:
        from sda.quality_evidence import ProfileEvidenceMetrics

        profile_metrics = ProfileEvidenceMetrics(
            row_count=len(rows),
            column_count=len(columns),
            profiled_column_count=len(columns),
        )
        generated_receipts.append(
            QualityEvidenceReceipt(
                "profile",
                "candidate:profile",
                "PASS",
                fingerprint(profile_metrics.to_dict()),
                "local:candidate",
                summary="candidate schema and row-count profile",
                metrics=profile_metrics,
            )
        )
    generated_receipts.extend(_local_policy_receipts(rows, policy, checks))
    try:
        if supporting_artifacts is not None and supporting_receipts:
            raise QualityEvidenceError("provide supporting receipts or prior artifacts, not both")
        if supporting_artifacts is not None:
            prior_receipts = PriorEvidenceArtifacts.from_mapping(supporting_artifacts).to_receipts() \
                if isinstance(supporting_artifacts, Mapping) else supporting_artifacts.to_receipts()
        else:
            prior_receipts = normalize_receipts(supporting_receipts)
        effective_receipts = [
            replace(receipt, hard_gate=True)
            if receipt.domain in policy.hard_evidence_domains
            else receipt
            for receipt in (*prior_receipts, *generated_receipts)
        ]
        supporting = compose_supporting_evidence(effective_receipts)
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
    missing_required = sorted(set(policy.required_evidence_domains) - set(supporting.domains))
    if policy.required_evidence_domains:
        checks.append(
            QualityCheck(
                "required_evidence",
                "FAIL" if missing_required else "PASS",
                "required quality evidence domains are present"
                if not missing_required
                else "required quality evidence domains are missing",
                {
                    "required_domains": list(policy.required_evidence_domains),
                    "missing_domains": missing_required,
                },
                hard_gate=True,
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


def _check_policy_argument(policy_value: int | None, explicit_value: int, name: str) -> None:
    if policy_value is not None and policy_value != explicit_value:
        raise QualityError(f"{name} must match the quality policy")


def _local_policy_receipts(
    rows: tuple[dict[str, Any], ...], policy: QualityPolicy, checks: list[QualityCheck]
) -> tuple[QualityEvidenceReceipt, ...]:
    """Execute the row-local subset of the explicit policy without raw evidence."""
    receipts: list[QualityEvidenceReceipt] = []
    total = len(rows)
    for column, maximum in (policy.null_rates or {}).items():
        missing = sum(column not in row for row in rows)
        nulls = sum(row.get(column) is None for row in rows if column in row)
        evaluated = total - missing
        rate = (nulls / evaluated) if evaluated else 0.0
        status = "FAIL" if missing or rate > maximum else "PASS"
        metrics = NullEvidenceMetrics(
            columns_evaluated=1,
            columns_with_nulls=1 if nulls else 0,
            max_null_rate=rate,
            unavailable_metrics=1 if missing else 0,
        )
        checks.append(
            QualityCheck(
                f"null_rate:{column}",
                status,
                "candidate null rate is within the declared bound"
                if status == "PASS"
                else "candidate null rate or column availability violates the declared bound",
                {"column": column, "nulls": nulls, "evaluated_rows": evaluated, "maximum": maximum},
                hard_gate=True,
            )
        )
        receipts.append(
            QualityEvidenceReceipt(
                "nulls",
                f"candidate:nulls:{column}",
                status,
                fingerprint({"column": column, "metrics": metrics.to_dict()}),
                "local:candidate",
                hard_gate=True,
                summary="candidate null-rate check",
                metrics=metrics,
            )
        )
    for item in policy.distributions:
        column = str(item["column"])
        expected = item["expected"]
        tolerance = float(item["tolerance"])
        counts = {str(value): 0 for value in expected}
        for row in rows:
            value = row.get(column)
            key = str(value)
            if key in counts:
                counts[key] += 1
        observed_distinct = len({str(row.get(column)) for row in rows}) if rows else 0
        mismatches = sum(
            abs((counts[key] / total if total else 0.0) - float(target)) > tolerance
            for key, target in expected.items()
        )
        expected_rows = sum(counts.values())
        unexpected_rows = total - expected_rows
        if unexpected_rows and (unexpected_rows / total if total else 0.0) > tolerance:
            mismatches += 1
        status = "PASS" if mismatches == 0 else "FAIL"
        distribution_metrics = DistributionEvidenceMetrics(
            columns_evaluated=1,
            metrics_evaluated=len(expected),
            outlier_findings=mismatches,
        )
        check_id = str(item["id"])
        checks.append(
            QualityCheck(
                check_id,
                status,
                "candidate distribution is within the declared tolerance"
                if status == "PASS"
                else "candidate distribution is outside the declared tolerance",
                {
                    "column": column,
                    "observed_distinct": observed_distinct,
                    "unexpected_rows": unexpected_rows,
                    "mismatches": mismatches,
                    "tolerance": tolerance,
                },
                hard_gate=bool(item["hard_gate"]),
            )
        )
        receipts.append(
            QualityEvidenceReceipt(
                "distribution",
                f"candidate:{check_id}",
                status,
                fingerprint({"column": column, "metrics": distribution_metrics.to_dict()}),
                "local:candidate",
                hard_gate=bool(item["hard_gate"]),
                summary="candidate distribution check",
                metrics=distribution_metrics,
            )
        )
    for item in policy.rules:
        rule_id = str(item["rule_id"])
        population = 0
        satisfying = 0
        for row in rows:
            conditions = [
                _local_predicate(row, predicate)
                for predicate in item["predicates"]
                if predicate.get("role", "condition") == "condition"
            ]
            requirements = [
                _local_predicate(row, predicate)
                for predicate in item["predicates"]
                if predicate.get("role", "condition") == "requirement"
            ]
            if all(conditions):
                population += 1
                if all(requirements):
                    satisfying += 1
        violations = population - satisfying
        status = "PASS" if violations == 0 else "FAIL"
        rule_metrics = BusinessRuleEvidenceMetrics(
            rules_evaluated=1,
            conflicts_found=0,
            patterns_emitted=0,
            rules_passed=1 if status == "PASS" else 0,
            rules_failed=1 if status == "FAIL" else 0,
            rules_warned=0,
        )
        checks.append(
            QualityCheck(
                f"rule:{rule_id}",
                status,
                "business rule satisfied" if status == "PASS" else "business rule violations detected",
                {"population_rows": population, "satisfying_rows": satisfying, "violation_rows": violations},
                hard_gate=bool(item["hard_gate"]),
            )
        )
        receipts.append(
            QualityEvidenceReceipt(
                "business_rules",
                f"candidate:rule:{rule_id}",
                status,
                fingerprint({"rule_id": rule_id, "metrics": rule_metrics.to_dict()}),
                "local:candidate",
                hard_gate=bool(item["hard_gate"]),
                summary="candidate business-rule check",
                metrics=rule_metrics,
            )
        )
    return tuple(receipts)


def _local_predicate(row: Mapping[str, Any], predicate: Mapping[str, Any]) -> bool:
    column = predicate.get("column")
    if not isinstance(column, str):
        raise QualityError("quality rule predicate requires a column")
    value = row.get(column)
    operator = predicate.get("operator", "eq")
    if operator == "is_null":
        return value is None
    if operator == "is_not_null":
        return value is not None
    if operator in {"in", "not_in"}:
        values = predicate.get("values")
        if not isinstance(values, (list, tuple)):
            raise QualityError("quality rule membership values must be a list")
        matched = value in values
        return matched if operator == "in" else not matched
    expected = predicate.get("value")
    if operator == "eq":
        return value == expected
    if operator == "neq":
        return value != expected
    if value is None or expected is None:
        return False
    try:
        return bool({
            "gte": value >= expected,
            "lte": value <= expected,
            "gt": value > expected,
            "lt": value < expected,
        }[operator])
    except KeyError as exc:
        raise QualityError(f"unsupported quality rule operator: {operator}") from exc
