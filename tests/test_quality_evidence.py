from __future__ import annotations

import pytest

from sda.quality_evidence import QualityEvidenceError, compose_supporting_evidence


def _receipt(**overrides: object) -> dict[str, object]:
    value: dict[str, object] = {
        "domain": "business_rules",
        "receipt_id": "pattern-1",
        "status": "PASS",
        "fingerprint": "fp-1",
        "source": "workspace.sda_integration.patterns",
        "hard_gate": False,
        "metrics": {"rules_checked": 2},
    }
    value.update(overrides)
    return value


def test_composes_prior_series_receipts_without_raw_rows() -> None:
    result = compose_supporting_evidence(
        [
            _receipt(domain="rules", receipt_id="rules-1"),
            _receipt(
                domain="topology",
                receipt_id="topology-1",
                status="WARN",
                hard_gate=False,
                metrics={"unknown_endpoints": 1},
            ),
        ]
    )

    assert result["domains"] == ["business_rules", "topology"]
    assert result["receipt_count"] == 2
    assert result["soft_warnings"] == ["topology-1"]
    assert "privacy" in result["missing_domains"]
    assert "rows" not in result["receipts"][0]
    assert result["evidence_fingerprint"]


def test_hard_receipt_failure_is_recorded_separately() -> None:
    result = compose_supporting_evidence(
        [_receipt(domain="joins", receipt_id="join-1", status="FAIL", hard_gate=True)]
    )

    assert result["hard_failures"] == ["join-1"]
    assert result["soft_warnings"] == []


def test_receipts_require_unique_ids_and_supported_domains() -> None:
    with pytest.raises(QualityEvidenceError, match="duplicate"):
        compose_supporting_evidence([_receipt(), _receipt()])
    with pytest.raises(QualityEvidenceError, match="unsupported"):
        compose_supporting_evidence([_receipt(domain="genie")])


def test_empty_receipts_are_explicitly_not_evaluated() -> None:
    result = compose_supporting_evidence([])

    assert result["not_evaluated"] is True
    assert result["receipt_count"] == 0
