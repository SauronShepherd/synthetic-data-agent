from __future__ import annotations

import pytest

from sda.quality_evidence import (
    QualityEvidenceError,
    compose_supporting_evidence,
    receipt_from_join_metrics,
    receipt_from_noise_result,
    receipt_from_pattern_result,
    receipt_from_topology_result,
    receipts_from_table_profile,
)


def _receipt(**overrides: object) -> dict[str, object]:
    value: dict[str, object] = {
        "domain": "business_rules",
        "receipt_id": "pattern-1",
        "status": "PASS",
        "fingerprint": "fp-1",
        "source": "workspace.sda_integration.patterns",
        "hard_gate": False,
        "metrics": {
            "rules_evaluated": 2,
            "conflicts_found": 0,
            "patterns_emitted": 0,
        },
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
                metrics={
                    "node_count": 4,
                    "edge_count": 3,
                    "duplicate_nodes": 0,
                    "duplicate_edges": 0,
                    "unknown_endpoints": 1,
                    "self_loops": 0,
                },
            ),
        ]
    )

    assert result["domains"] == ["business_rules", "topology"]
    assert result["receipt_count"] == 2
    assert result["soft_warnings"] == ["topology-1"]
    assert "distribution" in result["missing_domains"]
    assert "rows" not in result["receipts"][0]
    assert result["evidence_fingerprint"]


def test_hard_receipt_failure_is_recorded_separately() -> None:
    result = compose_supporting_evidence(
        [
            _receipt(
                domain="joins",
                receipt_id="join-1",
                status="FAIL",
                hard_gate=True,
                metrics={
                    "non_null_child_rows": 2,
                    "matched_child_rows": 1,
                    "orphan_child_rows": 1,
                    "distinct_child_keys": 2,
                    "matched_distinct_child_keys": 1,
                    "parent_uniqueness_ratio": 1.0,
                    "child_null_rate": 0.0,
                    "child_row_coverage": 0.5,
                    "child_value_coverage": 0.5,
                    "orphan_rate": 0.5,
                    "parent_reference_rate": 0.5,
                    "cardinality": "one_to_many",
                },
            )
        ]
    )

    assert result["hard_failures"] == ["join-1"]
    assert result["soft_warnings"] == []


def test_receipts_require_unique_ids_and_supported_domains() -> None:
    with pytest.raises(QualityEvidenceError, match="duplicate"):
        compose_supporting_evidence([_receipt(), _receipt()])
    with pytest.raises(QualityEvidenceError, match="unsupported"):
        compose_supporting_evidence([_receipt(domain="genie")])
    with pytest.raises(QualityEvidenceError, match="separate privacy gate"):
        compose_supporting_evidence(
            [_receipt(domain="privacy", metrics={"rules_evaluated": 0, "conflicts_found": 0, "patterns_emitted": 0})]
        )


def test_receipts_require_domain_specific_metrics() -> None:
    with pytest.raises(QualityEvidenceError, match="metrics are required"):
        compose_supporting_evidence(
            [
                {
                    "domain": "topology",
                    "receipt_id": "topology-1",
                    "status": "PASS",
                    "fingerprint": "fp-1",
                    "source": "workspace.sda_integration.topology",
                }
            ]
        )


def test_receipt_adapters_preserve_bounded_prior_artifacts() -> None:
    pattern = receipt_from_pattern_result(
        {
            "receipt": {
                "rules_evaluated": 2,
                "conflicts_found": 0,
                "patterns_emitted": 1,
                "patterns_review_required": 0,
                "patterns_rejected": 0,
                "patterns_insufficient": 0,
            },
            "artifact_ref": {
                "artifact_id": "pattern-artifact-1",
                "primary_location": "workspace.sda_integration.patterns",
                "content_checksum": "pattern-fp",
            },
        }
    )
    topology = receipt_from_topology_result(
        {
            "node_count": 4,
            "edge_count": 3,
            "duplicate_nodes": 0,
            "duplicate_edges": 0,
            "unknown_endpoints": 0,
            "self_loops": 0,
            "output_fingerprint": "topology-fp",
        }
    )
    noise = receipt_from_noise_result(
        {
            "clean_rows": 4,
            "noisy_rows": 4,
            "requested_defects": 1,
            "applied_defects": 1,
            "output_fingerprint": "noise-fp",
        }
    )
    join = receipt_from_join_metrics(
        {
            "non_null_child_rows": 2,
            "matched_child_rows": 2,
            "orphan_child_rows": 0,
            "distinct_child_keys": 2,
            "matched_distinct_child_keys": 2,
            "parent_uniqueness_ratio": 1.0,
            "child_null_rate": 0.0,
            "child_row_coverage": 1.0,
            "child_value_coverage": 1.0,
            "orphan_rate": 0.0,
            "parent_reference_rate": 1.0,
            "cardinality": "one_to_one",
        }
    )

    summary = compose_supporting_evidence([pattern, topology, noise, join])
    assert set(summary.domains) == {"business_rules", "joins", "noise", "topology"}
    serialized = summary.to_dict()
    assert "raw" not in str(serialized).lower()
    assert serialized["receipts"][0]["metrics"]


def test_table_profile_adapter_emits_profile_distribution_and_null_receipts() -> None:
    receipts = receipts_from_table_profile(
        {
            "profile_id": "profile-1",
            "source_table": "workspace.sda_integration.orders",
            "source_row_count": {"value": 4, "method": "exact"},
            "column_count": 2,
            "profiled_column_count": 2,
            "skipped_columns": [],
            "warnings": [],
            "column_profiles": [
                {
                    "metrics": {"mean": {"value": 2, "method": "exact"}},
                    "outlier_findings": [],
                    "null_rate": {"value": 0.0, "method": "exact"},
                },
                {
                    "metrics": {"top": {"value": 1, "method": "exact"}},
                    "outlier_findings": [{"kind": "bounded"}],
                    "null_rate": {"value": 0.25, "method": "exact"},
                },
            ],
        }
    )
    summary = compose_supporting_evidence(receipts)
    assert summary.domains == ("distribution", "nulls", "profile")
    assert summary.receipts[0].metrics is not None
    assert all("column_profiles" not in str(receipt.to_dict()) for receipt in summary.receipts)


def test_empty_receipts_are_explicitly_not_evaluated() -> None:
    result = compose_supporting_evidence([])

    assert result["not_evaluated"] is True
    assert result["receipt_count"] == 0
