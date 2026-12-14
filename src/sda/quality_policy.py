"""Explicit, bounded expectations for the SDA 14 quality validator.

The policy is deliberately smaller than a general data-quality language. It
describes the checks that SDA 14 can execute over a candidate and its related
tables; it does not invent a statistical approval score or a later release
decision.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from math import isfinite
from typing import Any


class QualityPolicyError(ValueError):
    """Raised when a quality policy is ambiguous or outside SDA 14's scope."""


_ALIASES = {
    "profiles": "profile",
    "distributions": "distribution",
    "rules": "business_rules",
    "business_rule": "business_rules",
    "business_rules": "business_rules",
    "relationship": "relationships",
    "join": "joins",
}
_DOMAINS = {
    "profile",
    "distribution",
    "nulls",
    "business_rules",
    "relationships",
    "joins",
    "topology",
    "noise",
}


def _text(value: Any, *, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise QualityPolicyError(f"quality policy {name} must be a non-empty string")
    return value.strip()


def _count(value: Any, *, name: str) -> int:
    if type(value) is not int or value < 0:
        raise QualityPolicyError(f"quality policy {name} must be a non-negative integer")
    return value


def _ratio(value: Any, *, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not isfinite(float(value)):
        raise QualityPolicyError(f"quality policy {name} must be a finite ratio")
    result = float(value)
    if not 0.0 <= result <= 1.0:
        raise QualityPolicyError(f"quality policy {name} must be between zero and one")
    return result


def _boolean(value: Any, *, name: str) -> bool:
    if not isinstance(value, bool):
        raise QualityPolicyError(f"quality policy {name} must be boolean")
    return value


def _mapping(value: Any, *, name: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise QualityPolicyError(f"quality policy {name} must be an object")
    return dict(value)


def _sequence(value: Any, *, name: str) -> tuple[Any, ...]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        raise QualityPolicyError(f"quality policy {name} must be a list")
    return tuple(value)


def _columns(value: Any, *, name: str) -> tuple[str, ...]:
    values = (value,) if isinstance(value, str) else _sequence(value, name=name)
    result = tuple(_text(item, name=name) for item in values)
    if not result:
        raise QualityPolicyError(f"quality policy {name} must not be empty")
    if len(set(result)) != len(result):
        raise QualityPolicyError(f"quality policy {name} must not contain duplicates")
    return result


def canonical_domain(value: str) -> str:
    token = value.casefold().replace("-", "_").replace(" ", "_")
    return _ALIASES.get(token, token)


def _domain_list(value: Any, *, name: str) -> tuple[str, ...]:
    result = tuple(canonical_domain(_text(item, name=name)) for item in _sequence(value, name=name))
    unsupported = sorted(set(result) - _DOMAINS)
    if unsupported:
        raise QualityPolicyError(f"quality policy {name} contains unsupported domains: {unsupported}")
    if len(set(result)) != len(result):
        raise QualityPolicyError(f"quality policy {name} must not contain duplicates")
    return result


def _normalise_distribution(value: Any, index: int) -> dict[str, Any]:
    raw = _mapping(value, name=f"distributions[{index}]")
    allowed = {"id", "column", "expected", "tolerance", "hard_gate"}
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise QualityPolicyError(
            f"quality policy distributions[{index}] has unsupported fields: {unknown}"
        )
    column = _text(raw.get("column"), name=f"distributions[{index}].column")
    expected = _mapping(raw.get("expected"), name=f"distributions[{index}].expected")
    if not expected:
        raise QualityPolicyError(f"quality policy distributions[{index}].expected must not be empty")
    probabilities = {
        str(key): _ratio(probability, name=f"distributions[{index}].expected")
        for key, probability in expected.items()
    }
    total = sum(probabilities.values())
    if total > 1.0 + 1e-9:
        raise QualityPolicyError(f"quality policy distributions[{index}] probabilities exceed one")
    return {
        "id": _text(raw.get("id", f"distribution:{column}"), name=f"distributions[{index}].id"),
        "column": column,
        "expected": probabilities,
        "tolerance": _ratio(raw.get("tolerance", 0.0), name=f"distributions[{index}].tolerance"),
        "hard_gate": _boolean(raw.get("hard_gate", False), name=f"distributions[{index}].hard_gate"),
    }


def _normalise_rule(value: Any, index: int) -> dict[str, Any]:
    raw = _mapping(value, name=f"rules[{index}]")
    allowed = {
        "rule_id",
        "table",
        "predicates",
        "hard_gate",
        "origin",
        "strength",
        "approved",
        "effective_from",
        "effective_to",
        "review_status",
        "rule_version",
        "owner_id",
        "reviewer_id",
        "approval_reference",
        "approved_at",
        "supersedes_rule_id",
    }
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise QualityPolicyError(f"quality policy rules[{index}] has unsupported fields: {unknown}")
    predicates = _sequence(raw.get("predicates"), name=f"rules[{index}].predicates")
    if not predicates or any(not isinstance(item, Mapping) for item in predicates):
        raise QualityPolicyError(f"quality policy rules[{index}].predicates must contain objects")
    return {
        **raw,
        "rule_id": _text(raw.get("rule_id"), name=f"rules[{index}].rule_id"),
        "table": _text(raw.get("table", "candidate"), name=f"rules[{index}].table"),
        "predicates": [dict(item) for item in predicates],
        "hard_gate": _boolean(raw.get("hard_gate", True), name=f"rules[{index}].hard_gate"),
    }


def _normalise_relation(value: Any, index: int, *, domain: str) -> dict[str, Any]:
    raw = _mapping(value, name=f"{domain}[{index}]")
    allowed = {
        "id",
        "parent_table",
        "child_table",
        "parent_columns",
        "child_columns",
        "parent_column",
        "child_column",
        "max_orphan_rate",
        "min_child_row_coverage",
        "min_child_value_coverage",
        "min_parent_reference_rate",
        "expected_cardinality",
        "min_fanout",
        "max_fanout",
        "hard_gate",
    }
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise QualityPolicyError(f"quality policy {domain}[{index}] has unsupported fields: {unknown}")
    parent_columns = raw.get("parent_columns", raw.get("parent_column"))
    child_columns = raw.get("child_columns", raw.get("child_column"))
    parents = _columns(parent_columns, name=f"{domain}[{index}].parent_columns")
    children = _columns(child_columns, name=f"{domain}[{index}].child_columns")
    if len(parents) != len(children):
        raise QualityPolicyError(f"quality policy {domain}[{index}] key widths must match")
    result = {
        **raw,
        "id": _text(raw.get("id", f"{domain}:{index}"), name=f"{domain}[{index}].id"),
        "parent_table": _text(raw.get("parent_table"), name=f"{domain}[{index}].parent_table"),
        "child_table": _text(raw.get("child_table"), name=f"{domain}[{index}].child_table"),
        "parent_columns": parents,
        "child_columns": children,
        "max_orphan_rate": _ratio(
            raw.get("max_orphan_rate", 0.0), name=f"{domain}[{index}].max_orphan_rate"
        ),
        "min_child_row_coverage": _ratio(
            raw.get("min_child_row_coverage", 1.0),
            name=f"{domain}[{index}].min_child_row_coverage",
        ),
        "min_child_value_coverage": _ratio(
            raw.get("min_child_value_coverage", 1.0),
            name=f"{domain}[{index}].min_child_value_coverage",
        ),
        "min_parent_reference_rate": _ratio(
            raw.get("min_parent_reference_rate", 0.0),
            name=f"{domain}[{index}].min_parent_reference_rate",
        ),
        "hard_gate": _boolean(raw.get("hard_gate", True), name=f"{domain}[{index}].hard_gate"),
    }
    for bound in ("min_fanout", "max_fanout"):
        if bound in raw:
            result[bound] = _count(raw[bound], name=f"{domain}[{index}].{bound}")
    if "expected_cardinality" in raw:
        result["expected_cardinality"] = _text(
            raw["expected_cardinality"], name=f"{domain}[{index}].expected_cardinality"
        )
    return result


def _normalise_topology(value: Any, index: int) -> dict[str, Any]:
    raw = _mapping(value, name=f"topology[{index}]")
    allowed = {
        "id",
        "nodes_table",
        "edges_table",
        "node_id_column",
        "source_column",
        "target_column",
        "expected_node_count",
        "expected_edge_count",
        "max_degree",
        "allow_self_loops",
        "hard_gate",
    }
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise QualityPolicyError(f"quality policy topology[{index}] has unsupported fields: {unknown}")
    result = {
        **raw,
        "id": _text(raw.get("id", f"topology:{index}"), name=f"topology[{index}].id"),
        "nodes_table": _text(raw.get("nodes_table"), name=f"topology[{index}].nodes_table"),
        "edges_table": _text(raw.get("edges_table"), name=f"topology[{index}].edges_table"),
        "node_id_column": _text(
            raw.get("node_id_column", "node_id"), name=f"topology[{index}].node_id_column"
        ),
        "source_column": _text(
            raw.get("source_column", "source"), name=f"topology[{index}].source_column"
        ),
        "target_column": _text(
            raw.get("target_column", "target"), name=f"topology[{index}].target_column"
        ),
        "hard_gate": _boolean(raw.get("hard_gate", True), name=f"topology[{index}].hard_gate"),
        "allow_self_loops": _boolean(
            raw.get("allow_self_loops", False), name=f"topology[{index}].allow_self_loops"
        ),
    }
    for name in ("expected_node_count", "expected_edge_count", "max_degree"):
        if name in raw and raw[name] is not None:
            result[name] = _count(raw[name], name=f"topology[{index}].{name}")
    return result


@dataclass(frozen=True, slots=True)
class QualityPolicy:
    """The executable SDA 14 quality contract."""

    expected_count: int | None = None
    expected_baseline_count: int | None = None
    expected_defects: int | None = None
    expected_defect_type: str | None = None
    required_columns: tuple[str, ...] = ()
    unique_key: str | None = None
    required_evidence_domains: tuple[str, ...] = ()
    hard_evidence_domains: tuple[str, ...] = ()
    null_rates: Mapping[str, float] | None = None
    distributions: tuple[Mapping[str, Any], ...] = ()
    rules: tuple[Mapping[str, Any], ...] = ()
    relationships: tuple[Mapping[str, Any], ...] = ()
    joins: tuple[Mapping[str, Any], ...] = ()
    topology: tuple[Mapping[str, Any], ...] = ()
    include_profile_receipt: bool = False

    def __post_init__(self) -> None:
        for name in ("expected_count", "expected_baseline_count", "expected_defects"):
            value = getattr(self, name)
            if value is not None:
                _count(value, name=name)
        if self.expected_defect_type is not None:
            _text(self.expected_defect_type, name="expected_defect_type")
        if self.unique_key is not None:
            _text(self.unique_key, name="unique_key")
        for name in ("required_columns", "required_evidence_domains", "hard_evidence_domains"):
            values = getattr(self, name)
            if len(set(values)) != len(values):
                raise QualityPolicyError(f"quality policy {name} must not contain duplicates")
        hard = set(self.hard_evidence_domains)
        if not hard.issubset(set(self.required_evidence_domains)):
            raise QualityPolicyError("hard evidence domains must be required evidence domains")
        if not isinstance(self.include_profile_receipt, bool):
            raise QualityPolicyError("quality policy include_profile_receipt must be boolean")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any] | None) -> QualityPolicy:
        raw = {} if value is None else _mapping(value, name="root")
        allowed = {
            "expected_count",
            "expected_baseline_count",
            "expected_defects",
            "expected_defect_type",
            "required_columns",
            "unique_key",
            "required_evidence_domains",
            "hard_evidence_domains",
            "null_rates",
            "null_rate_max",
            "distributions",
            "expected_distributions",
            "rules",
            "business_rules",
            "relationships",
            "joins",
            "topology",
            "include_profile_receipt",
        }
        unknown = sorted(set(raw) - allowed)
        if unknown:
            raise QualityPolicyError(f"quality policy has unsupported fields: {unknown}")
        null_values = raw.get("null_rates", raw.get("null_rate_max", {}))
        null_rates_raw = _mapping(null_values, name="null_rates")
        null_rates = {
            _text(column, name="null_rates column"): _ratio(
                maximum, name=f"null_rates[{column}]"
            )
            for column, maximum in null_rates_raw.items()
        }
        distributions_raw = raw.get("distributions", raw.get("expected_distributions", ()))
        distributions = tuple(
            _normalise_distribution(item, index)
            for index, item in enumerate(_sequence(distributions_raw, name="distributions"))
        )
        rules_raw = raw.get("rules", raw.get("business_rules", ()))
        rules = tuple(
            _normalise_rule(item, index)
            for index, item in enumerate(_sequence(rules_raw, name="rules"))
        )
        relationships = tuple(
            _normalise_relation(item, index, domain="relationships")
            for index, item in enumerate(_sequence(raw.get("relationships", ()), name="relationships"))
        )
        joins = tuple(
            _normalise_relation(item, index, domain="joins")
            for index, item in enumerate(_sequence(raw.get("joins", ()), name="joins"))
        )
        topology_raw = raw.get("topology", ())
        topology_items = (topology_raw,) if isinstance(topology_raw, Mapping) else _sequence(
            topology_raw, name="topology"
        )
        topology = tuple(
            _normalise_topology(item, index) for index, item in enumerate(topology_items)
        )
        required_columns = (
            _columns(raw["required_columns"], name="required_columns")
            if "required_columns" in raw
            else ()
        )
        return cls(
            expected_count=(
                None
                if raw.get("expected_count") is None
                else _count(raw["expected_count"], name="expected_count")
            ),
            expected_baseline_count=(
                None
                if raw.get("expected_baseline_count") is None
                else _count(raw["expected_baseline_count"], name="expected_baseline_count")
            ),
            expected_defects=(
                None
                if raw.get("expected_defects") is None
                else _count(raw["expected_defects"], name="expected_defects")
            ),
            expected_defect_type=(
                None
                if raw.get("expected_defect_type") is None
                else _text(raw["expected_defect_type"], name="expected_defect_type")
            ),
            required_columns=required_columns,
            unique_key=(
                None
                if raw.get("unique_key") is None
                else _text(raw["unique_key"], name="unique_key")
            ),
            required_evidence_domains=_domain_list(
                raw.get("required_evidence_domains", ()), name="required_evidence_domains"
            ),
            hard_evidence_domains=_domain_list(
                raw.get("hard_evidence_domains", ()), name="hard_evidence_domains"
            ),
            null_rates=null_rates,
            distributions=distributions,
            rules=rules,
            relationships=relationships,
            joins=joins,
            topology=topology,
            include_profile_receipt=_boolean(
                raw.get("include_profile_receipt", False), name="include_profile_receipt"
            ),
        )

    @classmethod
    def from_json(cls, value: str) -> QualityPolicy:
        try:
            payload = json.loads(value or "{}")
        except json.JSONDecodeError as exc:
            raise QualityPolicyError("quality policy must be valid JSON") from exc
        if not isinstance(payload, Mapping):
            raise QualityPolicyError("quality policy JSON must contain an object")
        return cls.from_mapping(payload)

    def to_dict(self) -> dict[str, Any]:
        return {
            "expected_count": self.expected_count,
            "expected_baseline_count": self.expected_baseline_count,
            "expected_defects": self.expected_defects,
            "expected_defect_type": self.expected_defect_type,
            "required_columns": list(self.required_columns),
            "unique_key": self.unique_key,
            "required_evidence_domains": list(self.required_evidence_domains),
            "hard_evidence_domains": list(self.hard_evidence_domains),
            "null_rates": dict(self.null_rates or {}),
            "distributions": [dict(item) for item in self.distributions],
            "rules": [dict(item) for item in self.rules],
            "relationships": [dict(item) for item in self.relationships],
            "joins": [dict(item) for item in self.joins],
            "topology": [dict(item) for item in self.topology],
            "include_profile_receipt": self.include_profile_receipt,
        }


__all__ = ["QualityPolicy", "QualityPolicyError", "canonical_domain"]
