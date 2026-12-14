from __future__ import annotations

import pytest

from sda.quality_policy import QualityPolicy, QualityPolicyError


def test_quality_policy_normalises_all_sda14_candidate_domains() -> None:
    policy = QualityPolicy.from_mapping(
        {
            "required_columns": ["record_id", "status"],
            "unique_key": "record_id",
            "required_evidence_domains": ["profiles", "distributions", "rules", "noise"],
            "hard_evidence_domains": ["rules"],
            "null_rate_max": {"status": 0.0},
            "distributions": [
                {
                    "column": "status",
                    "expected": {"active": 0.5, "inactive": 0.5},
                    "tolerance": 0.1,
                }
            ],
            "business_rules": [
                {
                    "rule_id": "status-present",
                    "predicates": [{"column": "status", "operator": "is_not_null"}],
                }
            ],
            "joins": [
                {
                    "id": "order-customer",
                    "parent_table": "customers",
                    "child_table": "orders",
                    "parent_column": "customer_id",
                    "child_column": "customer_id",
                }
            ],
            "topology": {
                "nodes_table": "nodes",
                "edges_table": "edges",
                "expected_node_count": 2,
            },
        }
    )

    assert policy.required_evidence_domains == ("profile", "distribution", "business_rules", "noise")
    assert policy.hard_evidence_domains == ("business_rules",)
    assert policy.joins[0]["parent_columns"] == ("customer_id",)
    assert policy.topology[0]["expected_node_count"] == 2


def test_quality_policy_rejects_unknown_fields_and_impossible_thresholds() -> None:
    with pytest.raises(QualityPolicyError, match="unsupported fields"):
        QualityPolicy.from_mapping({"future_quality_magic": True})
    with pytest.raises(QualityPolicyError, match="probabilities exceed one"):
        QualityPolicy.from_mapping(
            {
                "distributions": [
                    {"column": "status", "expected": {"active": 0.8, "inactive": 0.4}}
                ]
            }
        )


def test_quality_policy_requires_hard_domains_to_be_required() -> None:
    with pytest.raises(QualityPolicyError, match="hard evidence domains"):
        QualityPolicy.from_mapping({"hard_evidence_domains": ["noise"]})
