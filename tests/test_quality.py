from __future__ import annotations

import pytest

from sda.quality import QualityError, evaluate_quality
from sda.quality_evidence import PriorEvidenceArtifacts


def test_quality_report_separates_hard_gates_from_score() -> None:
    report = evaluate_quality(
        ({"id": "a", "value": 1}, {"id": "b", "value": 2}),
        expected_count=2,
        required_columns=("id", "value"),
        unique_key="id",
        intended_use="qa",
    )
    assert report.technical_disposition == "PASS"
    assert report.soft_score == 1.0


def test_quality_report_fails_duplicate_key() -> None:
    report = evaluate_quality(
        ({"id": "a"}, {"id": "a"}),
        expected_count=2,
        required_columns=("id",),
        unique_key="id",
        intended_use="qa",
    )
    assert report.technical_disposition == "FAIL"


def test_quality_rejects_invalid_expectation() -> None:
    with pytest.raises(QualityError, match="expected_count"):
        evaluate_quality(
            (), expected_count=-1, required_columns=(), unique_key="id", intended_use="qa"
        )


def test_quality_check_rejects_non_boolean_hard_gate() -> None:
    from sda.quality import QualityCheck

    with pytest.raises(QualityError, match="hard_gate"):
        QualityCheck("check", "PASS", "valid check", {}, hard_gate="false")  # type: ignore[arg-type]


def test_quality_fails_when_a_required_column_is_missing_from_one_row() -> None:
    report = evaluate_quality(
        ({"id": "a", "value": 1}, {"id": "b"}),
        expected_count=2,
        required_columns=("id", "value"),
        unique_key="id",
        intended_use="qa",
    )
    assert report.technical_disposition == "FAIL"
    schema_check = next(check for check in report.checks if check.check_id == "schema")
    assert schema_check.evidence["rows_missing_required_columns"] == 1


def test_quality_keeps_soft_supporting_warnings_out_of_technical_disposition() -> None:
    report = evaluate_quality(
        ({"id": "a", "value": 1},),
        expected_count=1,
        required_columns=("id", "value"),
        unique_key="id",
        intended_use="qa",
        supporting_receipts=(
            {
                "domain": "distributions",
                "receipt_id": "profile-1",
                "status": "WARN",
                "fingerprint": "fp-1",
                "source": "workspace.sda_integration.profile",
                "metrics": {
                    "columns_evaluated": 2,
                    "metrics_evaluated": 4,
                    "outlier_findings": 1,
                    "unavailable_metrics": 0,
                },
            },
        ),
    )

    assert report.technical_disposition == "PASS"
    supporting = next(check for check in report.checks if check.check_id == "supporting_evidence")
    assert supporting.status == "WARN"
    assert supporting.hard_gate is False


def test_quality_report_contains_typed_receipts_from_prior_artifacts() -> None:
    report = evaluate_quality(
        ({"id": "a", "value": 1},),
        expected_count=1,
        required_columns=("id", "value"),
        unique_key="id",
        intended_use="qa",
        supporting_artifacts=PriorEvidenceArtifacts(
            pattern_result={
                "receipt": {
                    "rules_evaluated": 1,
                    "conflicts_found": 0,
                    "patterns_emitted": 0,
                },
                "artifact_ref": {
                    "artifact_id": "patterns-1",
                    "primary_location": "workspace.sda_integration.patterns",
                    "content_checksum": "patterns-fp",
                },
            }
        ),
    )

    assert report.supporting_evidence.receipt_count == 1
    assert report.supporting_evidence.receipts[0].domain == "business_rules"
    assert any(check.check_id.startswith("evidence:business_rules:") for check in report.checks)
    assert report.to_dict()["supporting_evidence"]["receipts"]


def test_quality_rejects_mixing_receipts_and_prior_artifacts() -> None:
    with pytest.raises(QualityError, match="provide supporting receipts or prior artifacts"):
        evaluate_quality(
            ({"id": "a"},),
            expected_count=1,
            required_columns=("id",),
            unique_key="id",
            intended_use="qa",
            supporting_receipts=(
                {
                    "domain": "business_rules",
                    "receipt_id": "rules-1",
                    "status": "PASS",
                    "fingerprint": "fp-1",
                    "source": "workspace.sda_integration.patterns",
                    "metrics": {
                        "rules_evaluated": 1,
                        "conflicts_found": 0,
                        "patterns_emitted": 0,
                    },
                },
            ),
            supporting_artifacts=PriorEvidenceArtifacts(),
        )
