from __future__ import annotations

import pytest

from sda.quality_evidence import (
    PriorEvidenceArtifacts,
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


def test_prior_artifact_bundle_materializes_typed_receipts() -> None:
    bundle = PriorEvidenceArtifacts(
        table_profile={
            "profile_id": "profile-quick",
            "source_table": "workspace.sda_integration.orders",
            "source_row_count": {"value": None, "method": "unavailable"},
            "column_count": 2,
            "profiled_column_count": 2,
            "skipped_columns": [],
            "warnings": [],
            "column_profiles": [
                {
                    "metrics": {"mean": {"value": 2, "method": "exact"}},
                    "null_rate": {"value": 0.0, "method": "sampled"},
                    "outlier_findings": [],
                },
                {
                    "metrics": {"top": {"value": 1, "method": "exact"}},
                    "null_rate": {"value": 0.25, "method": "sampled"},
                    "outlier_findings": [],
                },
            ],
        },
        pattern_result={
            "receipt": {
                "rules_evaluated": 2,
                "conflicts_found": 0,
                "patterns_emitted": 1,
                "patterns_review_required": 0,
                "patterns_rejected": 0,
                "patterns_insufficient": 0,
            },
            "artifact_ref": {
                "artifact_id": "patterns-1",
                "primary_location": "workspace.sda_integration.patterns",
                "content_checksum": "patterns-fp",
            },
        },
        relationship_metrics={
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
        },
        join_metrics={
            "populated_child_rows": 2,
            "matched_child_rows": 1,
            "orphan_rows": 1,
            "nullable_child_rows": 0,
            "parent_reference_rate": 0.5,
        },
        topology_result={
            "metrics": {
                "node_count": 4,
                "edge_count": 3,
                "isolate_count": 1,
                "component_count": 1,
            },
            "duplicate_nodes": 0,
            "duplicate_edges": 0,
            "unknown_endpoints": 0,
            "self_loops": 0,
            "output_fingerprint": "topology-fp",
        },
        noise_result={
            "result_rows": 4,
            "mutation_count": 1,
            "truth_ledger": [{"defect_type": "malformed_value"}],
            "output_fingerprint": "noise-fp",
        },
    )

    summary = compose_supporting_evidence(artifacts=bundle)

    assert summary.receipt_count == 8
    assert set(summary.domains) == {
        "business_rules",
        "distribution",
        "joins",
        "noise",
        "nulls",
        "profile",
        "relationships",
        "topology",
    }
    assert all(receipt.metrics is not None for receipt in summary.receipts)
    assert summary.receipts[0].to_dict()["metrics"]


def test_sda11_fanout_manifest_metrics_are_typed_relationship_receipts() -> None:
    summary = compose_supporting_evidence(
        artifacts=PriorEvidenceArtifacts(
            relationship_metrics={
                "orders->customers": {
                    "mode": "exact-total",
                    "initial_total": 10,
                    "final_total": 10,
                    "adjustments": 0,
                    "zero_child_parents": 1,
                    "max_children": 3,
                    "parent_count": 5,
                }
            }
        )
    )

    receipt = summary.receipts[0]
    assert receipt.domain == "relationships"
    assert receipt.status == "PASS"
    assert receipt.to_dict()["metrics"]["mode"] == "exact-total"


def test_noise_result_adapter_preserves_row_changing_stream_accounting() -> None:
    from sda.noise import NoisePlan, apply_noise
    from sda.quality_evidence import receipt_from_noise_result

    baseline = tuple(
        {"event_id": str(index), "event_time": f"2025-01-0{index + 1}"}
        for index in range(3)
    )
    from sda.artifacts.fingerprint import fingerprint

    baseline_fingerprint = fingerprint(baseline)
    result = apply_noise(
        baseline,
        NoisePlan(
            "stream-noise",
            baseline_fingerprint,
            defect_type="missing_stream_event",
            budget=1,
        ),
        column="event_time",
    )

    receipt = receipt_from_noise_result(result)

    assert receipt.to_dict()["metrics"] == {
        "clean_rows": 3,
        "noisy_rows": 2,
        "requested_defects": 1,
        "applied_defects": 1,
    }


def test_topology_result_adapter_derives_structural_counts_without_rows() -> None:
    from sda.quality_evidence import receipt_from_topology_result
    from sda.topology import GraphKind, TopologyPlan, generate_topology

    result = generate_topology(
        TopologyPlan("quality-topology", "plan-fp", 3, 2, kind=GraphKind.DIRECTED)
    )

    receipt = receipt_from_topology_result(result)

    assert receipt.to_dict()["metrics"] == {
        "node_count": 3,
        "edge_count": 2,
        "duplicate_nodes": 0,
        "duplicate_edges": 0,
        "orphan_edges": 0,
        "self_loops": 0,
    }
