"""Typed, bounded evidence receipts for the SDA 14 quality report.

SDA 01-13 already produce the detailed artifacts. SDA 14 does not re-run
those detectors and it must not copy their rows into a quality report. It
does, however, validate the small aggregate contract that crosses the stage
boundary: every receipt has a domain-specific metric payload, a provenance
source, a fingerprint, and an explicit hard/soft treatment.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass
from math import isfinite
from typing import Any, TypeAlias

from sda.artifacts.fingerprint import fingerprint

PRIOR_EVIDENCE_DOMAINS = frozenset(
    {
        "profile",
        "distribution",
        "nulls",
        "business_rules",
        "relationships",
        "joins",
        "topology",
        "noise",
    }
)

# Privacy deliberately is not in this set: it has its own report and gate.
SUPPORTED_DOMAINS = PRIOR_EVIDENCE_DOMAINS
QUALITY_EVIDENCE_SCHEMA_VERSION = "quality-evidence-v3"

_DOMAIN_ALIASES = {
    "profiles": "profile",
    "distributions": "distribution",
    "rules": "business_rules",
    "business_rule": "business_rules",
    "relationship": "relationships",
    "join": "joins",
}
_STATUSES = frozenset({"PASS", "WARN", "FAIL"})


class QualityEvidenceError(ValueError):
    """Raised when a supporting receipt is incomplete or unsafe to compose."""


def _count(value: Any, *, field_name: str) -> int:
    if type(value) is not int or value < 0:  # bool is intentionally not an integer here.
        raise QualityEvidenceError(
            f"supporting evidence {field_name} must be a non-negative integer"
        )
    return value


def _ratio(value: Any, *, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not isfinite(float(value)):
        raise QualityEvidenceError(f"supporting evidence {field_name} must be a finite ratio")
    result = float(value)
    if not 0.0 <= result <= 1.0:
        raise QualityEvidenceError(f"supporting evidence {field_name} must be between zero and one")
    return result


def _nonnegative_number(value: Any, *, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not isfinite(float(value)):
        raise QualityEvidenceError(
            f"supporting evidence {field_name} must be a finite non-negative number"
        )
    result = float(value)
    if result < 0.0:
        raise QualityEvidenceError(
            f"supporting evidence {field_name} must be a finite non-negative number"
        )
    return result


def _optional_count(value: Any, *, field_name: str) -> int | None:
    return None if value is None else _count(value, field_name=field_name)


def _text(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise QualityEvidenceError(f"supporting evidence {field_name} is required")
    return value.strip()


def _alias_text(raw: Mapping[str, Any], names: tuple[str, ...], *, field_name: str) -> str:
    for name in names:
        if name in raw and raw[name] is not None:
            return _text(raw[name], field_name=field_name)
    raise QualityEvidenceError(f"supporting evidence {field_name} is required")


def _mapping(value: Any, *, field_name: str) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    to_dict = getattr(value, "to_dict", None)
    if callable(to_dict):
        result = to_dict()
        if isinstance(result, Mapping):
            return dict(result)
    as_dict = getattr(value, "asDict", None)
    if callable(as_dict):
        result = as_dict(recursive=True)
        if isinstance(result, Mapping):
            return dict(result)
    raise QualityEvidenceError(f"supporting evidence {field_name} must be an object")


def _strict_metrics(raw: Mapping[str, Any], *, allowed: set[str], domain: str) -> dict[str, Any]:
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise QualityEvidenceError(
            f"supporting evidence {domain} metrics contain unsupported fields: {unknown}"
        )
    return dict(raw)


def _required_metric(raw: Mapping[str, Any], names: tuple[str, ...], *, domain: str) -> Any:
    for name in names:
        if name in raw:
            return raw[name]
    raise QualityEvidenceError(f"supporting evidence {domain} metric is required: {names[0]}")


@dataclass(frozen=True, slots=True)
class ProfileEvidenceMetrics:
    """Aggregate accounting emitted by a table profile."""

    row_count: int | None
    column_count: int
    profiled_column_count: int
    skipped_column_count: int = 0
    warning_count: int = 0
    row_count_available: bool = True

    def __post_init__(self) -> None:
        if self.row_count is None:
            if self.row_count_available:
                raise QualityEvidenceError(
                    "row_count_available must be false when profile row_count is unavailable"
                )
        else:
            _count(self.row_count, field_name="row_count")
        if not isinstance(self.row_count_available, bool):
            raise QualityEvidenceError("row_count_available must be boolean")
        for name in (
            "column_count",
            "profiled_column_count",
            "skipped_column_count",
            "warning_count",
        ):
            _count(getattr(self, name), field_name=name)
        if self.profiled_column_count > self.column_count:
            raise QualityEvidenceError("profiled_column_count cannot exceed column_count")
        if self.skipped_column_count > self.column_count:
            raise QualityEvidenceError("skipped_column_count cannot exceed column_count")
        if self.profiled_column_count + self.skipped_column_count > self.column_count:
            raise QualityEvidenceError("profiled and skipped columns exceed column_count")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> ProfileEvidenceMetrics:
        raw = _strict_metrics(
            value,
            allowed={
                "row_count",
                "row_count_available",
                "column_count",
                "profiled_column_count",
                "skipped_column_count",
                "warning_count",
            },
            domain="profile",
        )
        row_count = _required_metric(raw, ("row_count",), domain="profile")
        return cls(
            row_count=None if row_count is None else _count(row_count, field_name="row_count"),
            column_count=_count(
                _required_metric(raw, ("column_count",), domain="profile"),
                field_name="column_count",
            ),
            profiled_column_count=_count(
                _required_metric(raw, ("profiled_column_count",), domain="profile"),
                field_name="profiled_column_count",
            ),
            skipped_column_count=_count(
                raw.get("skipped_column_count", 0), field_name="skipped_column_count"
            ),
            warning_count=_count(raw.get("warning_count", 0), field_name="warning_count"),
            row_count_available=raw.get("row_count_available", row_count is not None),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class DistributionEvidenceMetrics:
    """Bounded accounting for distribution and profile-derived metrics."""

    columns_evaluated: int
    metrics_evaluated: int
    outlier_findings: int = 0
    unavailable_metrics: int = 0

    def __post_init__(self) -> None:
        for name in (
            "columns_evaluated",
            "metrics_evaluated",
            "outlier_findings",
            "unavailable_metrics",
        ):
            _count(getattr(self, name), field_name=name)

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> DistributionEvidenceMetrics:
        raw = _strict_metrics(
            value,
            allowed={
                "columns_evaluated",
                "metrics_evaluated",
                "outlier_findings",
                "unavailable_metrics",
            },
            domain="distribution",
        )
        return cls(
            columns_evaluated=_count(
                _required_metric(raw, ("columns_evaluated",), domain="distribution"),
                field_name="columns_evaluated",
            ),
            metrics_evaluated=_count(
                _required_metric(raw, ("metrics_evaluated",), domain="distribution"),
                field_name="metrics_evaluated",
            ),
            outlier_findings=_count(
                raw.get("outlier_findings", 0), field_name="outlier_findings"
            ),
            unavailable_metrics=_count(
                raw.get("unavailable_metrics", 0), field_name="unavailable_metrics"
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class NullEvidenceMetrics:
    """Bounded null-rate accounting derived from a profile."""

    columns_evaluated: int
    columns_with_nulls: int
    max_null_rate: float
    conditional_segments_evaluated: int = 0
    unavailable_metrics: int = 0

    def __post_init__(self) -> None:
        _count(self.columns_evaluated, field_name="columns_evaluated")
        _count(self.columns_with_nulls, field_name="columns_with_nulls")
        _count(
            self.conditional_segments_evaluated, field_name="conditional_segments_evaluated"
        )
        _count(self.unavailable_metrics, field_name="unavailable_metrics")
        _ratio(self.max_null_rate, field_name="max_null_rate")
        if self.columns_with_nulls > self.columns_evaluated:
            raise QualityEvidenceError("columns_with_nulls cannot exceed columns_evaluated")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> NullEvidenceMetrics:
        raw = _strict_metrics(
            value,
            allowed={
                "columns_evaluated",
                "columns_with_nulls",
                "max_null_rate",
                "conditional_segments_evaluated",
                "unavailable_metrics",
            },
            domain="nulls",
        )
        return cls(
            columns_evaluated=_count(
                _required_metric(raw, ("columns_evaluated",), domain="nulls"),
                field_name="columns_evaluated",
            ),
            columns_with_nulls=_count(
                _required_metric(raw, ("columns_with_nulls",), domain="nulls"),
                field_name="columns_with_nulls",
            ),
            max_null_rate=_ratio(
                _required_metric(raw, ("max_null_rate",), domain="nulls"),
                field_name="max_null_rate",
            ),
            conditional_segments_evaluated=_count(
                raw.get("conditional_segments_evaluated", 0),
                field_name="conditional_segments_evaluated",
            ),
            unavailable_metrics=_count(
                raw.get("unavailable_metrics", 0), field_name="unavailable_metrics"
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class BusinessRuleEvidenceMetrics:
    """Accounting emitted by SDA pattern and business-rule analysis."""

    rules_evaluated: int
    conflicts_found: int
    patterns_emitted: int
    review_required: int = 0
    rejected: int = 0
    insufficient: int = 0
    rules_passed: int | None = None
    rules_failed: int | None = None
    rules_warned: int | None = None

    def __post_init__(self) -> None:
        for name in (
            "rules_evaluated",
            "conflicts_found",
            "patterns_emitted",
            "review_required",
            "rejected",
            "insufficient",
        ):
            _count(getattr(self, name), field_name=name)
        for name in ("rules_passed", "rules_failed", "rules_warned"):
            _optional_count(getattr(self, name), field_name=name)
        if self.review_required + self.rejected + self.insufficient > self.patterns_emitted:
            raise QualityEvidenceError("business-rule decision buckets exceed patterns_emitted")
        rule_outcomes = (self.rules_passed, self.rules_failed, self.rules_warned)
        if any(value is not None for value in rule_outcomes):
            if any(value is None for value in rule_outcomes):
                raise QualityEvidenceError(
                    "rules_passed, rules_failed, and rules_warned must be supplied together"
                )
            assert all(value is not None for value in rule_outcomes)
            if sum(value for value in rule_outcomes if value is not None) > self.rules_evaluated:
                raise QualityEvidenceError("rule outcome buckets exceed rules_evaluated")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> BusinessRuleEvidenceMetrics:
        raw = _strict_metrics(
            value,
            allowed={
                "rules_evaluated",
                "conflicts_found",
                "patterns_emitted",
                "review_required",
                "rejected",
                "insufficient",
                "rules_passed",
                "rules_failed",
                "rules_warned",
            },
            domain="business_rules",
        )
        return cls(
            rules_evaluated=_count(
                _required_metric(raw, ("rules_evaluated",), domain="business_rules"),
                field_name="rules_evaluated",
            ),
            conflicts_found=_count(
                _required_metric(raw, ("conflicts_found",), domain="business_rules"),
                field_name="conflicts_found",
            ),
            patterns_emitted=_count(
                _required_metric(raw, ("patterns_emitted",), domain="business_rules"),
                field_name="patterns_emitted",
            ),
            review_required=_count(raw.get("review_required", 0), field_name="review_required"),
            rejected=_count(raw.get("rejected", 0), field_name="rejected"),
            insufficient=_count(raw.get("insufficient", 0), field_name="insufficient"),
            rules_passed=_optional_count(raw.get("rules_passed"), field_name="rules_passed"),
            rules_failed=_optional_count(raw.get("rules_failed"), field_name="rules_failed"),
            rules_warned=_optional_count(raw.get("rules_warned"), field_name="rules_warned"),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class RelationshipEvidenceMetrics:
    """Aggregate join/relationship metrics shared by SDA 06 and SDA 11."""

    non_null_child_rows: int
    matched_child_rows: int
    orphan_child_rows: int
    distinct_child_keys: int
    matched_distinct_child_keys: int
    parent_uniqueness_ratio: float
    child_null_rate: float
    child_row_coverage: float
    child_value_coverage: float
    orphan_rate: float
    parent_reference_rate: float
    cardinality: str
    fanout_mean: float = 0.0
    fanout_median: float = 0.0
    fanout_p95: float = 0.0
    fanout_max: float = 0.0
    parents_with_no_children: int = 0
    zero_child_parent_rate: float = 0.0
    warning_count: int = 0

    def __post_init__(self) -> None:
        for name in (
            "non_null_child_rows",
            "matched_child_rows",
            "orphan_child_rows",
            "distinct_child_keys",
            "matched_distinct_child_keys",
            "parents_with_no_children",
            "warning_count",
        ):
            _count(getattr(self, name), field_name=name)
        for name in (
            "parent_uniqueness_ratio",
            "child_null_rate",
            "child_row_coverage",
            "child_value_coverage",
            "orphan_rate",
            "parent_reference_rate",
            "zero_child_parent_rate",
        ):
            _ratio(getattr(self, name), field_name=name)
        for name in ("fanout_mean", "fanout_median", "fanout_p95", "fanout_max"):
            _nonnegative_number(getattr(self, name), field_name=name)
        _text(self.cardinality, field_name="cardinality")
        if self.matched_child_rows + self.orphan_child_rows != self.non_null_child_rows:
            raise QualityEvidenceError(
                "matched_child_rows and orphan_child_rows must sum to non_null_child_rows"
            )
        if self.matched_distinct_child_keys > self.distinct_child_keys:
            raise QualityEvidenceError("matched_distinct_child_keys cannot exceed distinct_child_keys")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any], *, domain: str) -> RelationshipEvidenceMetrics:
        raw = _strict_metrics(
            value,
            allowed={
                "non_null_child_rows",
                "matched_child_rows",
                "orphan_child_rows",
                "distinct_child_keys",
                "matched_distinct_child_keys",
                "parent_uniqueness_ratio",
                "child_null_rate",
                "child_row_coverage",
                "child_value_coverage",
                "orphan_rate",
                "parent_reference_rate",
                "cardinality",
                "fanout_mean",
                "fanout_median",
                "fanout_p95",
                "fanout_max",
                "parents_with_no_children",
                "zero_child_parent_rate",
                "warning_count",
            },
            domain=domain,
        )
        return cls(
            non_null_child_rows=_count(
                _required_metric(raw, ("non_null_child_rows",), domain=domain),
                field_name="non_null_child_rows",
            ),
            matched_child_rows=_count(
                _required_metric(raw, ("matched_child_rows",), domain=domain),
                field_name="matched_child_rows",
            ),
            orphan_child_rows=_count(
                _required_metric(raw, ("orphan_child_rows",), domain=domain),
                field_name="orphan_child_rows",
            ),
            distinct_child_keys=_count(
                _required_metric(raw, ("distinct_child_keys",), domain=domain),
                field_name="distinct_child_keys",
            ),
            matched_distinct_child_keys=_count(
                _required_metric(raw, ("matched_distinct_child_keys",), domain=domain),
                field_name="matched_distinct_child_keys",
            ),
            parent_uniqueness_ratio=_ratio(
                _required_metric(raw, ("parent_uniqueness_ratio",), domain=domain),
                field_name="parent_uniqueness_ratio",
            ),
            child_null_rate=_ratio(
                _required_metric(raw, ("child_null_rate",), domain=domain),
                field_name="child_null_rate",
            ),
            child_row_coverage=_ratio(
                _required_metric(raw, ("child_row_coverage",), domain=domain),
                field_name="child_row_coverage",
            ),
            child_value_coverage=_ratio(
                _required_metric(raw, ("child_value_coverage",), domain=domain),
                field_name="child_value_coverage",
            ),
            orphan_rate=_ratio(
                _required_metric(raw, ("orphan_rate",), domain=domain), field_name="orphan_rate"
            ),
            parent_reference_rate=_ratio(
                _required_metric(raw, ("parent_reference_rate",), domain=domain),
                field_name="parent_reference_rate",
            ),
            cardinality=_text(
                _required_metric(raw, ("cardinality",), domain=domain), field_name="cardinality"
            ),
            fanout_mean=_nonnegative_number(raw.get("fanout_mean", 0.0), field_name="fanout_mean"),
            fanout_median=_nonnegative_number(
                raw.get("fanout_median", 0.0), field_name="fanout_median"
            ),
            fanout_p95=_nonnegative_number(raw.get("fanout_p95", 0.0), field_name="fanout_p95"),
            fanout_max=_nonnegative_number(raw.get("fanout_max", 0.0), field_name="fanout_max"),
            parents_with_no_children=_count(
                raw.get("parents_with_no_children", 0), field_name="parents_with_no_children"
            ),
            zero_child_parent_rate=_ratio(
                raw.get("zero_child_parent_rate", 0.0), field_name="zero_child_parent_rate"
            ),
            warning_count=_count(raw.get("warning_count", 0), field_name="warning_count"),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class RelationshipCoverageEvidenceMetrics:
    """Minimal relationship coverage emitted by a relational validation report."""

    populated_child_rows: int
    matched_child_rows: int
    orphan_child_rows: int
    nullable_child_rows: int
    parent_reference_rate: float
    warning_count: int = 0

    def __post_init__(self) -> None:
        for name in (
            "populated_child_rows",
            "matched_child_rows",
            "orphan_child_rows",
            "nullable_child_rows",
            "warning_count",
        ):
            _count(getattr(self, name), field_name=name)
        _ratio(self.parent_reference_rate, field_name="parent_reference_rate")
        if self.matched_child_rows + self.orphan_child_rows != self.populated_child_rows:
            raise QualityEvidenceError(
                "matched_child_rows and orphan_child_rows must sum to populated_child_rows"
            )

    @classmethod
    def from_mapping(
        cls, value: Mapping[str, Any], *, domain: str
    ) -> RelationshipCoverageEvidenceMetrics:
        raw = _strict_metrics(
            value,
            allowed={
                "populated_child_rows",
                "non_null_child_rows",
                "matched_child_rows",
                "orphan_child_rows",
                "orphan_rows",
                "nullable_child_rows",
                "parent_reference_rate",
                "warning_count",
            },
            domain=domain,
        )
        populated = _required_metric(
            raw,
            ("populated_child_rows", "non_null_child_rows"),
            domain=domain,
        )
        orphan = _required_metric(raw, ("orphan_child_rows", "orphan_rows"), domain=domain)
        return cls(
            populated_child_rows=_count(populated, field_name="populated_child_rows"),
            matched_child_rows=_count(
                _required_metric(raw, ("matched_child_rows",), domain=domain),
                field_name="matched_child_rows",
            ),
            orphan_child_rows=_count(orphan, field_name="orphan_child_rows"),
            nullable_child_rows=_count(
                raw.get("nullable_child_rows", 0), field_name="nullable_child_rows"
            ),
            parent_reference_rate=_ratio(
                _required_metric(raw, ("parent_reference_rate",), domain=domain),
                field_name="parent_reference_rate",
            ),
            warning_count=_count(raw.get("warning_count", 0), field_name="warning_count"),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class RelationalGenerationEvidenceMetrics:
    """Bounded fan-out accounting emitted by the SDA 11 generator."""

    initial_total: int
    final_total: int
    adjustments: int
    zero_child_parents: int
    max_children: int
    parent_count: int
    mode: str = "unspecified"

    def __post_init__(self) -> None:
        for name in (
            "initial_total",
            "final_total",
            "adjustments",
            "zero_child_parents",
            "max_children",
            "parent_count",
        ):
            _count(getattr(self, name), field_name=name)
        if self.zero_child_parents > self.parent_count:
            raise QualityEvidenceError("zero_child_parents cannot exceed parent_count")
        if self.max_children and self.parent_count == 0:
            raise QualityEvidenceError("max_children cannot be positive without parents")
        _text(self.mode, field_name="mode")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> RelationalGenerationEvidenceMetrics:
        raw = _strict_metrics(
            value,
            allowed={
                "initial_total",
                "final_total",
                "adjustments",
                "zero_child_parents",
                "max_children",
                "parent_count",
                "mode",
            },
            domain="relationships",
        )
        return cls(
            initial_total=_count(
                _required_metric(raw, ("initial_total",), domain="relationships"),
                field_name="initial_total",
            ),
            final_total=_count(
                _required_metric(raw, ("final_total",), domain="relationships"),
                field_name="final_total",
            ),
            adjustments=_count(
                _required_metric(raw, ("adjustments",), domain="relationships"),
                field_name="adjustments",
            ),
            zero_child_parents=_count(
                _required_metric(raw, ("zero_child_parents",), domain="relationships"),
                field_name="zero_child_parents",
            ),
            max_children=_count(
                _required_metric(raw, ("max_children",), domain="relationships"),
                field_name="max_children",
            ),
            parent_count=_count(
                _required_metric(raw, ("parent_count",), domain="relationships"),
                field_name="parent_count",
            ),
            mode=str(raw.get("mode", "unspecified")),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class TopologyEvidenceMetrics:
    """Structural counts emitted by the SDA 12 topology adapter."""

    node_count: int
    edge_count: int
    duplicate_nodes: int
    duplicate_edges: int
    orphan_edges: int
    self_loops: int

    def __post_init__(self) -> None:
        for name in (
            "node_count",
            "edge_count",
            "duplicate_nodes",
            "duplicate_edges",
            "orphan_edges",
            "self_loops",
        ):
            _count(getattr(self, name), field_name=name)

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> TopologyEvidenceMetrics:
        raw = dict(value)
        if "orphan_edges" not in raw and "unknown_endpoints" in raw:
            raw["orphan_edges"] = raw.pop("unknown_endpoints")
        raw = _strict_metrics(
            raw,
            allowed={
                "node_count",
                "edge_count",
                "duplicate_nodes",
                "duplicate_edges",
                "orphan_edges",
                "self_loops",
            },
            domain="topology",
        )
        return cls(
            node_count=_count(
                _required_metric(raw, ("node_count",), domain="topology"), field_name="node_count"
            ),
            edge_count=_count(
                _required_metric(raw, ("edge_count",), domain="topology"), field_name="edge_count"
            ),
            duplicate_nodes=_count(
                _required_metric(raw, ("duplicate_nodes",), domain="topology"),
                field_name="duplicate_nodes",
            ),
            duplicate_edges=_count(
                _required_metric(raw, ("duplicate_edges",), domain="topology"),
                field_name="duplicate_edges",
            ),
            orphan_edges=_count(
                _required_metric(raw, ("orphan_edges",), domain="topology"),
                field_name="orphan_edges",
            ),
            self_loops=_count(
                _required_metric(raw, ("self_loops",), domain="topology"), field_name="self_loops"
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class NoiseEvidenceMetrics:
    """Controlled-noise accounting emitted by the SDA 13 adapter."""

    clean_rows: int
    noisy_rows: int
    requested_defects: int
    applied_defects: int

    def __post_init__(self) -> None:
        for name in ("clean_rows", "noisy_rows", "requested_defects", "applied_defects"):
            _count(getattr(self, name), field_name=name)
        if self.applied_defects > max(self.clean_rows, self.noisy_rows):
            raise QualityEvidenceError("applied noise defects exceed the available rows")

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> NoiseEvidenceMetrics:
        raw = _strict_metrics(
            value,
            allowed={
                "clean_rows",
                "baseline_rows",
                "noisy_rows",
                "candidate_rows",
                "result_rows",
                "requested_defects",
                "expected_defects",
                "planned_defects",
                "applied_defects",
                "mutation_count",
                "mutated_rows",
                "ledger_rows",
            },
            domain="noise",
        )
        aliases = {
            "clean_rows": ("clean_rows", "baseline_rows"),
            "noisy_rows": ("noisy_rows", "candidate_rows", "result_rows"),
            "requested_defects": ("requested_defects", "expected_defects", "planned_defects"),
            "applied_defects": (
                "applied_defects",
                "mutation_count",
                "mutated_rows",
                "ledger_rows",
            ),
        }
        canonical: dict[str, Any] = {}
        for target, names in aliases.items():
            canonical[target] = _required_metric(raw, names, domain="noise")
        return cls(
            clean_rows=_count(canonical["clean_rows"], field_name="clean_rows"),
            noisy_rows=_count(canonical["noisy_rows"], field_name="noisy_rows"),
            requested_defects=_count(
                canonical["requested_defects"], field_name="requested_defects"
            ),
            applied_defects=_count(canonical["applied_defects"], field_name="applied_defects"),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


EvidenceMetrics: TypeAlias = (
    ProfileEvidenceMetrics
    | DistributionEvidenceMetrics
    | NullEvidenceMetrics
    | BusinessRuleEvidenceMetrics
    | RelationshipEvidenceMetrics
    | RelationshipCoverageEvidenceMetrics
    | RelationalGenerationEvidenceMetrics
    | TopologyEvidenceMetrics
    | NoiseEvidenceMetrics
)


_METRIC_TYPES: dict[str, type[Any]] = {
    "profile": ProfileEvidenceMetrics,
    "distribution": DistributionEvidenceMetrics,
    "nulls": NullEvidenceMetrics,
    "business_rules": BusinessRuleEvidenceMetrics,
    "relationships": RelationshipEvidenceMetrics,
    "joins": RelationshipEvidenceMetrics,
    "topology": TopologyEvidenceMetrics,
    "noise": NoiseEvidenceMetrics,
}


def _canonical_domain(value: str) -> str:
    token = value.lower().replace("-", "_").replace(" ", "_")
    return _DOMAIN_ALIASES.get(token, token)


def _parse_metrics(domain: str, value: Any) -> EvidenceMetrics:
    if domain == "profile" and isinstance(value, ProfileEvidenceMetrics):
        return value
    if domain == "distribution" and isinstance(value, DistributionEvidenceMetrics):
        return value
    if domain == "nulls" and isinstance(value, NullEvidenceMetrics):
        return value
    if domain == "business_rules" and isinstance(value, BusinessRuleEvidenceMetrics):
        return value
    if domain in {"relationships", "joins"} and isinstance(value, RelationshipEvidenceMetrics):
        return value
    if domain in {"relationships", "joins"} and isinstance(
        value, RelationshipCoverageEvidenceMetrics
    ):
        return value
    if domain == "relationships" and isinstance(value, RelationalGenerationEvidenceMetrics):
        return value
    if domain == "topology" and isinstance(value, TopologyEvidenceMetrics):
        return value
    if domain == "noise" and isinstance(value, NoiseEvidenceMetrics):
        return value
    if domain not in _METRIC_TYPES:
        raise QualityEvidenceError(f"unsupported supporting evidence domain: {domain}")
    if value is None:
        raise QualityEvidenceError(f"supporting evidence {domain} metrics are required")
    raw = _mapping(value, field_name=f"{domain} metrics")
    if domain in {"relationships", "joins"}:
        generation_fields = {
            "initial_total",
            "final_total",
            "adjustments",
            "zero_child_parents",
            "max_children",
            "parent_count",
        }
        if domain == "relationships" and generation_fields.issubset(raw):
            return RelationalGenerationEvidenceMetrics.from_mapping(raw)
        full_fields = {
            "non_null_child_rows",
            "matched_child_rows",
            "orphan_child_rows",
            "distinct_child_keys",
            "matched_distinct_child_keys",
            "parent_uniqueness_ratio",
            "child_null_rate",
            "child_row_coverage",
            "child_value_coverage",
            "orphan_rate",
            "parent_reference_rate",
            "cardinality",
        }
        if full_fields.issubset(raw):
            return RelationshipEvidenceMetrics.from_mapping(raw, domain=domain)
        return RelationshipCoverageEvidenceMetrics.from_mapping(raw, domain=domain)
    if domain == "profile":
        return ProfileEvidenceMetrics.from_mapping(raw)
    if domain == "distribution":
        return DistributionEvidenceMetrics.from_mapping(raw)
    if domain == "nulls":
        return NullEvidenceMetrics.from_mapping(raw)
    if domain == "business_rules":
        return BusinessRuleEvidenceMetrics.from_mapping(raw)
    if domain == "topology":
        return TopologyEvidenceMetrics.from_mapping(raw)
    return NoiseEvidenceMetrics.from_mapping(raw)


@dataclass(frozen=True, slots=True)
class QualityEvidenceReceipt:
    """One typed, raw-value-free receipt from an SDA evidence domain."""

    domain: str
    receipt_id: str
    status: str
    evidence_fingerprint: str
    source: str
    hard_gate: bool = False
    summary: str = ""
    metrics: EvidenceMetrics | Mapping[str, Any] | None = None
    schema_version: str = QUALITY_EVIDENCE_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.domain, str) or not self.domain.strip():
            raise QualityEvidenceError("supporting evidence domain is required")
        domain = _canonical_domain(self.domain)
        if domain not in SUPPORTED_DOMAINS:
            if domain == "privacy":
                raise QualityEvidenceError(
                    "privacy evidence belongs to the separate privacy gate, not quality receipts"
                )
            raise QualityEvidenceError(f"unsupported supporting evidence domain: {domain}")
        object.__setattr__(self, "domain", domain)
        if self.status not in _STATUSES:
            raise QualityEvidenceError(f"unsupported supporting evidence status: {self.status}")
        for field_name in ("receipt_id", "evidence_fingerprint", "source"):
            if not isinstance(getattr(self, field_name), str) or not getattr(self, field_name).strip():
                raise QualityEvidenceError(f"supporting evidence {field_name} is required")
        if not isinstance(self.hard_gate, bool):
            raise QualityEvidenceError("supporting evidence hard_gate must be boolean")
        if not isinstance(self.summary, str):
            raise QualityEvidenceError("supporting evidence summary must be a string")
        if not isinstance(self.schema_version, str) or not self.schema_version.strip():
            raise QualityEvidenceError("supporting evidence schema_version is required")
        object.__setattr__(self, "metrics", _parse_metrics(domain, self.metrics))

    def to_dict(self) -> dict[str, Any]:
        metrics = self.metrics
        if isinstance(metrics, Mapping):
            metrics = _parse_metrics(self.domain, metrics)
        if metrics is None:
            raise QualityEvidenceError("supporting evidence metrics are required")
        return {
            "domain": self.domain,
            "receipt_id": self.receipt_id,
            "status": self.status,
            "evidence_fingerprint": self.evidence_fingerprint,
            "source": self.source,
            "hard_gate": self.hard_gate,
            "summary": self.summary,
            "schema_version": self.schema_version,
            "metrics": metrics.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class PriorEvidenceArtifacts:
    """Bounded SDA 01-13 artifacts that feed one quality report.

    These are artifact results, not source tables.  The adapter methods below
    extract only their aggregate receipts and never place source rows in the
    report.  Keeping this bundle explicit prevents a caller from accidentally
    treating an arbitrary JSON object as quality evidence.
    """

    table_profile: Any | None = None
    pattern_result: Any | None = None
    relationship_metrics: Any | None = None
    join_metrics: Any | None = None
    topology_result: Any | None = None
    noise_result: Any | None = None

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> PriorEvidenceArtifacts:
        allowed = (
            "table_profile",
            "pattern_result",
            "relationship_metrics",
            "join_metrics",
            "topology_result",
            "noise_result",
        )
        unknown = sorted(set(value) - set(allowed))
        if unknown:
            raise QualityEvidenceError(
                f"supporting evidence artifact bundle contains unsupported fields: {unknown}"
            )
        return cls(
            table_profile=value.get("table_profile"),
            pattern_result=value.get("pattern_result"),
            relationship_metrics=value.get("relationship_metrics"),
            join_metrics=value.get("join_metrics"),
            topology_result=value.get("topology_result"),
            noise_result=value.get("noise_result"),
        )

    @property
    def is_empty(self) -> bool:
        return all(
            value is None
            for value in (
                self.table_profile,
                self.pattern_result,
                self.relationship_metrics,
                self.join_metrics,
                self.topology_result,
                self.noise_result,
            )
        )

    def to_receipts(self) -> tuple[QualityEvidenceReceipt, ...]:
        receipts: list[QualityEvidenceReceipt] = []
        if self.table_profile is not None:
            receipts.extend(receipts_from_table_profile(self.table_profile))
        if self.pattern_result is not None:
            receipts.append(receipt_from_pattern_result(self.pattern_result))
        if self.relationship_metrics is not None:
            receipts.extend(receipts_from_relationship_metrics(self.relationship_metrics))
        if self.join_metrics is not None:
            receipts.extend(receipts_from_join_metrics(self.join_metrics))
        if self.topology_result is not None:
            receipts.append(receipt_from_topology_result(self.topology_result))
        if self.noise_result is not None:
            receipts.append(receipt_from_noise_result(self.noise_result))
        return tuple(receipts)


def _receipt_metrics(raw: Mapping[str, Any]) -> Any:
    if "metrics" in raw:
        return raw["metrics"]
    raise QualityEvidenceError("supporting evidence metrics are required as a nested object")


def normalize_receipts(
    receipts: Sequence[Mapping[str, Any] | QualityEvidenceReceipt] | None,
) -> tuple[QualityEvidenceReceipt, ...]:
    """Validate and canonicalize receipts supplied by preceding SDA stages."""
    normalized: list[QualityEvidenceReceipt] = []
    seen_ids: set[str] = set()
    for index, item in enumerate(receipts or ()):
        if isinstance(item, QualityEvidenceReceipt):
            receipt = item
        else:
            if not isinstance(item, Mapping):
                raise QualityEvidenceError(f"supporting evidence receipt {index} must be an object")
            raw_domain = _alias_text(item, ("domain", "evidence_domain"), field_name="domain")
            receipt_id = _alias_text(
                item,
                ("receipt_id", "evidence_id", "artifact_id", "analysis_id"),
                field_name="receipt_id",
            )
            status = _alias_text(item, ("status",), field_name="status").upper()
            evidence_fp = _alias_text(
                item,
                ("evidence_fingerprint", "fingerprint", "output_fingerprint"),
                field_name="evidence_fingerprint",
            )
            source = _alias_text(item, ("source", "source_table", "table"), field_name="source")
            hard_gate = item.get("hard_gate", False)
            if not isinstance(hard_gate, bool):
                raise QualityEvidenceError("supporting evidence hard_gate must be boolean")
            receipt = QualityEvidenceReceipt(
                domain=raw_domain,
                receipt_id=receipt_id,
                status=status,
                evidence_fingerprint=evidence_fp,
                source=source,
                hard_gate=hard_gate,
                summary=item.get("summary", ""),
                metrics=_receipt_metrics(item),
                schema_version=item.get("schema_version", QUALITY_EVIDENCE_SCHEMA_VERSION),
            )
        if receipt.receipt_id in seen_ids:
            raise QualityEvidenceError(
                f"duplicate supporting evidence receipt: {receipt.receipt_id}"
            )
        seen_ids.add(receipt.receipt_id)
        normalized.append(receipt)
    return tuple(sorted(normalized, key=lambda receipt: (receipt.domain, receipt.receipt_id)))


@dataclass(frozen=True, slots=True)
class QualityEvidenceSummary(Mapping[str, Any]):
    """Typed summary carried by ``QualityReport`` and the Spark payload."""

    receipts: tuple[QualityEvidenceReceipt, ...]
    evidence_fingerprint: str = ""
    schema_version: str = QUALITY_EVIDENCE_SCHEMA_VERSION

    def __post_init__(self) -> None:
        normalized = normalize_receipts(self.receipts)
        object.__setattr__(self, "receipts", normalized)
        computed = fingerprint([receipt.to_dict() for receipt in normalized])
        if self.evidence_fingerprint and self.evidence_fingerprint != computed:
            raise QualityEvidenceError("quality evidence summary fingerprint does not match receipts")
        object.__setattr__(self, "evidence_fingerprint", computed)

    @classmethod
    def empty(cls) -> QualityEvidenceSummary:
        return cls(())

    @property
    def receipt_count(self) -> int:
        return len(self.receipts)

    @property
    def not_evaluated(self) -> bool:
        return not self.receipts

    @property
    def domains(self) -> tuple[str, ...]:
        return tuple(sorted({receipt.domain for receipt in self.receipts}))

    @property
    def missing_domains(self) -> tuple[str, ...]:
        return tuple(sorted(SUPPORTED_DOMAINS - set(self.domains)))

    @property
    def hard_failures(self) -> tuple[str, ...]:
        return tuple(
            receipt.receipt_id
            for receipt in self.receipts
            if receipt.hard_gate and receipt.status != "PASS"
        )

    @property
    def soft_warnings(self) -> tuple[str, ...]:
        return tuple(
            receipt.receipt_id
            for receipt in self.receipts
            if not receipt.hard_gate and receipt.status != "PASS"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "receipt_count": self.receipt_count,
            "not_evaluated": self.not_evaluated,
            "domains": list(self.domains),
            "missing_domains": list(self.missing_domains),
            "hard_failures": list(self.hard_failures),
            "soft_warnings": list(self.soft_warnings),
            "receipts": [receipt.to_dict() for receipt in self.receipts],
            "evidence_fingerprint": self.evidence_fingerprint,
        }

    def __getitem__(self, key: str) -> Any:
        return self.to_dict()[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self.to_dict())

    def __len__(self) -> int:
        return len(self.to_dict())


def compose_supporting_evidence(
    receipts: Sequence[Mapping[str, Any] | QualityEvidenceReceipt] | None = None,
    *,
    artifacts: PriorEvidenceArtifacts | Mapping[str, Any] | None = None,
) -> QualityEvidenceSummary:
    """Return a deterministic typed summary without copying source rows.

    Callers may provide either already-normalized receipts or the explicit
    prior-artifact bundle.  Supplying both is rejected so the report cannot
    silently omit or duplicate evidence.
    """
    if artifacts is not None:
        if receipts:
            raise QualityEvidenceError(
                "provide supporting receipts or prior artifacts, not both"
            )
        bundle = (
            PriorEvidenceArtifacts.from_mapping(artifacts)
            if isinstance(artifacts, Mapping)
            else artifacts
        )
        receipts = bundle.to_receipts()
    return QualityEvidenceSummary(normalize_receipts(receipts))


def _object_mapping(value: Any, *, field_name: str) -> dict[str, Any]:
    return _mapping(value, field_name=field_name)


def _metric_value(value: Any) -> Any:
    if isinstance(value, Mapping) and "value" in value:
        return value["value"]
    return value


def _profile_warnings(profile: Mapping[str, Any]) -> int:
    warnings = profile.get("warnings", ())
    skipped = profile.get("skipped_columns", ())
    if not isinstance(warnings, Sequence) or isinstance(warnings, str):
        raise QualityEvidenceError("table profile warnings must be a sequence")
    if not isinstance(skipped, Sequence) or isinstance(skipped, str):
        raise QualityEvidenceError("table profile skipped_columns must be a sequence")
    return len(warnings) + len(skipped)


def receipts_from_table_profile(
    profile: Any,
    *,
    source: str | None = None,
    hard_gate: bool = False,
) -> tuple[QualityEvidenceReceipt, QualityEvidenceReceipt, QualityEvidenceReceipt]:
    """Convert one SDA table profile into profile, distribution, and null receipts.

    The adapter reads only profile accounting and metric metadata. It never
    places column values, categories, or sample rows in a quality receipt.
    """
    data = _object_mapping(profile, field_name="table profile")
    profile_id = _text(data.get("profile_id"), field_name="profile_id")
    table = source or _text(data.get("source_table"), field_name="source_table")
    columns = data.get("column_profiles", ())
    if not isinstance(columns, Sequence) or isinstance(columns, str):
        raise QualityEvidenceError("table profile column_profiles must be a sequence")
    column_data = [_object_mapping(column, field_name="column profile") for column in columns]
    skipped = data.get("skipped_columns", ())
    if not isinstance(skipped, Sequence) or isinstance(skipped, str):
        raise QualityEvidenceError("table profile skipped_columns must be a sequence")
    column_count = _count(data.get("column_count"), field_name="column_count")
    profiled_count = _count(data.get("profiled_column_count"), field_name="profiled_column_count")
    if len(column_data) != profiled_count:
        raise QualityEvidenceError(
            "table profile column_profiles must match profiled_column_count"
        )
    warning_count = _profile_warnings(data)
    source_row_count = _required_metric(data, ("source_row_count",), domain="profile")
    row_count_value = _metric_value(source_row_count)
    row_count = None if row_count_value is None else _count(row_count_value, field_name="row_count")
    row_count_available = row_count is not None and not (
        isinstance(source_row_count, Mapping)
        and source_row_count.get("method") == "unavailable"
    )
    if not row_count_available:
        row_count = None
        warning_count += 1
    profile_metrics = ProfileEvidenceMetrics(
        row_count=row_count,
        column_count=column_count,
        profiled_column_count=profiled_count,
        skipped_column_count=len(skipped),
        warning_count=warning_count,
        row_count_available=row_count_available,
    )
    distribution_metrics_count = 0
    outlier_findings = 0
    unavailable_metrics = 0
    columns_with_nulls = 0
    unavailable_null_rates = 0
    max_null_rate = 0.0
    for column in column_data:
        metrics = column.get("metrics", {})
        if not isinstance(metrics, Mapping):
            raise QualityEvidenceError("column profile metrics must be an object")
        distribution_metrics_count += len(metrics)
        outliers = column.get("outlier_findings", ())
        if not isinstance(outliers, Sequence) or isinstance(outliers, str):
            raise QualityEvidenceError("column profile outlier_findings must be a sequence")
        outlier_findings += len(outliers)
        for metric in metrics.values():
            if isinstance(metric, Mapping) and metric.get("method") == "unavailable":
                unavailable_metrics += 1
        null_rate_evidence = column.get("null_rate", {"value": 0.0})
        null_rate = _metric_value(null_rate_evidence)
        if null_rate is None or (
            isinstance(null_rate_evidence, Mapping)
            and null_rate_evidence.get("method") == "unavailable"
        ):
            unavailable_null_rates += 1
            continue
        rate = _ratio(null_rate, field_name="null_rate")
        max_null_rate = max(max_null_rate, rate)
        columns_with_nulls += rate > 0.0
    distribution_metrics = DistributionEvidenceMetrics(
        columns_evaluated=profiled_count,
        metrics_evaluated=distribution_metrics_count,
        outlier_findings=outlier_findings,
        unavailable_metrics=unavailable_metrics,
    )
    null_metrics = NullEvidenceMetrics(
        columns_evaluated=profiled_count,
        columns_with_nulls=columns_with_nulls,
        max_null_rate=max_null_rate,
        unavailable_metrics=unavailable_null_rates,
    )
    profile_status = "WARN" if warning_count else "PASS"
    base = fingerprint({"profile_id": profile_id, "source": table, "profile": profile_metrics.to_dict()})
    return (
        QualityEvidenceReceipt(
            "profile",
            f"{profile_id}:profile",
            profile_status,
            base,
            table,
            hard_gate=hard_gate,
            summary="table profile accounting",
            metrics=profile_metrics,
        ),
        QualityEvidenceReceipt(
            "distribution",
            f"{profile_id}:distribution",
            "WARN" if unavailable_metrics else "PASS",
            fingerprint({"profile_id": profile_id, "distribution": distribution_metrics.to_dict()}),
            table,
            summary="profile-derived distribution metrics",
            metrics=distribution_metrics,
        ),
        QualityEvidenceReceipt(
            "nulls",
            f"{profile_id}:nulls",
            "WARN" if columns_with_nulls or unavailable_null_rates else "PASS",
            fingerprint({"profile_id": profile_id, "nulls": null_metrics.to_dict()}),
            table,
            summary="profile-derived null-rate metrics",
            metrics=null_metrics,
        ),
    )


def receipt_from_pattern_result(
    result: Any,
    *,
    source: str | None = None,
    receipt_id: str | None = None,
    hard_gate: bool = False,
) -> QualityEvidenceReceipt:
    """Convert a ``PatternDetectionResult`` execution receipt to typed evidence."""
    data = _object_mapping(result, field_name="pattern result")
    receipt_data = _object_mapping(data.get("receipt"), field_name="pattern execution receipt")
    artifact = data.get("artifact_ref")
    artifact_data = _object_mapping(artifact, field_name="pattern artifact") if artifact else {}
    resolved_source = source or artifact_data.get("primary_location") or "sda.patterns"
    resolved_id = receipt_id or artifact_data.get("artifact_id") or "patterns:execution"
    metrics = BusinessRuleEvidenceMetrics(
        rules_evaluated=_count(receipt_data.get("rules_evaluated", 0), field_name="rules_evaluated"),
        conflicts_found=_count(receipt_data.get("conflicts_found", 0), field_name="conflicts_found"),
        patterns_emitted=_count(receipt_data.get("patterns_emitted", 0), field_name="patterns_emitted"),
        review_required=_count(
            receipt_data.get("patterns_review_required", 0), field_name="review_required"
        ),
        rejected=_count(receipt_data.get("patterns_rejected", 0), field_name="rejected"),
        insufficient=_count(
            receipt_data.get("patterns_insufficient", 0), field_name="insufficient"
        ),
    )
    warnings = data.get("warnings", ())
    has_warnings = isinstance(warnings, Sequence) and not isinstance(warnings, str) and bool(warnings)
    status = (
        "FAIL"
        if metrics.conflicts_found
        else "WARN"
        if metrics.review_required or metrics.rejected or metrics.insufficient or has_warnings
        else "PASS"
    )
    return QualityEvidenceReceipt(
        "business_rules",
        _text(resolved_id, field_name="receipt_id"),
        status,
        str(
            artifact_data.get("content_checksum")
            or artifact_data.get("checksum")
            or fingerprint(receipt_data)
        ),
        _text(resolved_source, field_name="source"),
        hard_gate=hard_gate,
        summary="pattern and business-rule execution accounting",
        metrics=metrics,
    )


def receipt_from_join_metrics(
    metrics: Any,
    *,
    domain: str = "joins",
    source: str = "sda.relationships",
    receipt_id: str = "relationship:join",
    status: str | None = None,
    hard_gate: bool = False,
) -> QualityEvidenceReceipt:
    """Convert Python or Spark join aggregates to a typed relationship receipt."""
    canonical_domain = _canonical_domain(domain)
    if canonical_domain not in {"relationships", "joins"}:
        raise QualityEvidenceError("join receipt domain must be relationships or joins")
    data = _object_mapping(metrics, field_name="join metrics")
    known = {
        "non_null_child_rows",
        "populated_child_rows",
        "matched_child_rows",
        "orphan_child_rows",
        "orphan_rows",
        "distinct_child_keys",
        "matched_distinct_child_keys",
        "nullable_child_rows",
        "parent_uniqueness_ratio",
        "child_null_rate",
        "child_row_coverage",
        "child_value_coverage",
        "orphan_rate",
        "parent_reference_rate",
        "cardinality",
        "fanout_mean",
        "fanout_median",
        "fanout_p95",
        "fanout_max",
        "parents_with_no_children",
        "zero_child_parent_rate",
    }
    canonical = {key: data[key] for key in known if key in data}
    fanout = data.get("children_per_parent")
    if isinstance(fanout, Mapping):
        fanout_aliases = {
            "fanout_mean": "mean",
            "fanout_median": "median",
            "fanout_p95": "p95",
            "fanout_max": "max",
            "parents_with_no_children": "parents_with_no_children",
            "zero_child_parent_rate": "zero_child_parent_rate",
        }
        for target, name in fanout_aliases.items():
            if target not in canonical and name in fanout:
                canonical[target] = fanout[name]
    warnings = data.get("warnings", ())
    canonical["warning_count"] = data.get(
        "warning_count",
        len(warnings) if isinstance(warnings, Sequence) and not isinstance(warnings, str) else 0,
    )
    full_fields = {
        "non_null_child_rows",
        "matched_child_rows",
        "orphan_child_rows",
        "distinct_child_keys",
        "matched_distinct_child_keys",
        "parent_uniqueness_ratio",
        "child_null_rate",
        "child_row_coverage",
        "child_value_coverage",
        "orphan_rate",
        "parent_reference_rate",
        "cardinality",
    }
    parse_data = (
        {key: value for key, value in canonical.items() if key not in {
            "populated_child_rows", "orphan_rows", "nullable_child_rows"
        }}
        if full_fields.issubset(canonical)
        else canonical
    )
    typed = _parse_metrics(canonical_domain, parse_data)
    resolved_status = status or (
        "WARN"
        if getattr(typed, "orphan_child_rows", 0) or getattr(typed, "warning_count", 0)
        else "PASS"
    )
    return QualityEvidenceReceipt(
        canonical_domain,
        receipt_id,
        resolved_status,
        fingerprint({canonical_domain: typed.to_dict(), "source": source}),
        source,
        hard_gate=hard_gate,
        summary="bounded relationship and join aggregates",
        metrics=typed,
    )


def receipt_from_relationship_metrics(
    metrics: Any,
    *,
    source: str = "sda.relationships",
    receipt_id: str = "relationship:analysis",
    status: str | None = None,
    hard_gate: bool = False,
) -> QualityEvidenceReceipt:
    """Adapt either SDA 06 join aggregates or SDA 11 fan-out accounting."""
    data = _object_mapping(metrics, field_name="relationship metrics")
    generation_fields = {
        "initial_total",
        "final_total",
        "adjustments",
        "zero_child_parents",
        "max_children",
        "parent_count",
    }
    if generation_fields.issubset(data):
        typed = RelationalGenerationEvidenceMetrics.from_mapping(data)
        resolved_status = status or ("WARN" if typed.adjustments else "PASS")
        return QualityEvidenceReceipt(
            "relationships",
            receipt_id,
            resolved_status,
            fingerprint({"relationships": typed.to_dict(), "source": source}),
            source,
            hard_gate=hard_gate,
            summary="bounded relational fan-out generation accounting",
            metrics=typed,
        )
    return receipt_from_join_metrics(
        data,
        domain="relationships",
        source=source,
        receipt_id=receipt_id,
        status=status,
        hard_gate=hard_gate,
    )


def receipts_from_relationship_metrics(
    metrics: Any,
    *,
    source: str | None = None,
    receipt_prefix: str = "relationship",
    hard_gate: bool = False,
) -> tuple[QualityEvidenceReceipt, ...]:
    """Convert one or many relationship artifact aggregates to receipts.

    SDA 11 manifests may carry a mapping keyed by relationship name, while
    SDA 06 and Spark join measurement return one aggregate.  Both shapes are
    accepted, but every item still crosses the same typed adapter.
    """
    data = _object_mapping(metrics, field_name="relationship metrics")
    nested = data.get("relationship_metrics")
    collection = nested if isinstance(nested, Mapping) else None
    direct_fields = {
        "non_null_child_rows",
        "populated_child_rows",
        "matched_child_rows",
        "orphan_child_rows",
        "orphan_rows",
        "parent_uniqueness_ratio",
        "child_null_rate",
        "child_row_coverage",
        "child_value_coverage",
        "orphan_rate",
        "parent_reference_rate",
        "cardinality",
    }
    if collection is None and not direct_fields.intersection(data):
        if data and all(isinstance(value, Mapping) for value in data.values()):
            collection = data
        elif not data:
            return ()
    if collection is None:
        resolved_source = source or str(data.get("output_namespace") or "sda.relationships")
        return (
            receipt_from_relationship_metrics(
                data,
                source=resolved_source,
                hard_gate=hard_gate,
            ),
        )
    resolved_source = source or str(data.get("output_namespace") or "sda.relationships")
    receipts: list[QualityEvidenceReceipt] = []
    for name, item in sorted(collection.items(), key=lambda pair: str(pair[0])):
        if not isinstance(item, Mapping):
            raise QualityEvidenceError(
                f"relationship metrics for {name!r} must be an object"
            )
        receipts.append(
            receipt_from_relationship_metrics(
                item,
                source=resolved_source,
                receipt_id=f"{receipt_prefix}:{name}",
                hard_gate=hard_gate,
            )
        )
    return tuple(receipts)


def receipts_from_join_metrics(
    metrics: Any,
    *,
    source: str | None = None,
    receipt_prefix: str = "join",
    hard_gate: bool = False,
) -> tuple[QualityEvidenceReceipt, ...]:
    """Convert one or many join aggregates to typed ``joins`` receipts."""
    data = _object_mapping(metrics, field_name="join metrics")
    nested = data.get("join_metrics")
    collection = nested if isinstance(nested, Mapping) else None
    direct_fields = {
        "non_null_child_rows",
        "populated_child_rows",
        "matched_child_rows",
        "orphan_child_rows",
        "orphan_rows",
        "parent_uniqueness_ratio",
        "child_null_rate",
        "child_row_coverage",
        "child_value_coverage",
        "orphan_rate",
        "parent_reference_rate",
        "cardinality",
    }
    if collection is None and not direct_fields.intersection(data):
        if data and all(isinstance(value, Mapping) for value in data.values()):
            collection = data
        elif not data:
            return ()
    if collection is None:
        resolved_source = source or "sda.relationships"
        return (
            receipt_from_join_metrics(
                data,
                source=resolved_source,
                hard_gate=hard_gate,
            ),
        )
    resolved_source = source or "sda.relationships"
    receipts: list[QualityEvidenceReceipt] = []
    for name, item in sorted(collection.items(), key=lambda pair: str(pair[0])):
        if not isinstance(item, Mapping):
            raise QualityEvidenceError(f"join metrics for {name!r} must be an object")
        receipts.append(
            receipt_from_join_metrics(
                item,
                source=resolved_source,
                receipt_id=f"{receipt_prefix}:{name}",
                hard_gate=hard_gate,
            )
        )
    return tuple(receipts)


def receipt_from_topology_result(
    result: Any,
    *,
    source: str = "sda.topology",
    receipt_id: str = "topology:execution",
    hard_gate: bool = False,
) -> QualityEvidenceReceipt:
    """Convert the compact SDA 12 topology result to a typed receipt."""
    data = _object_mapping(result, field_name="topology result")
    metric_fields = {
        "node_count",
        "edge_count",
        "duplicate_nodes",
        "duplicate_edges",
        "orphan_edges",
        "unknown_endpoints",
        "self_loops",
    }
    nested_metrics = data.get("metrics")
    metrics_data = dict(nested_metrics) if isinstance(nested_metrics, Mapping) else {}
    metrics_data.update({key: data[key] for key in metric_fields if key in data})
    nodes = data.get("nodes")
    edges = data.get("edges")
    if isinstance(nodes, Sequence) and not isinstance(nodes, str):
        node_ids = [
            str(_object_mapping(node, field_name="topology node").get("node_id", ""))
            for node in nodes
        ]
        metrics_data.setdefault("node_count", len(node_ids))
        metrics_data.setdefault("duplicate_nodes", len(node_ids) - len(set(node_ids)))
    if isinstance(edges, Sequence) and not isinstance(edges, str):
        edge_pairs = [
            (
                str(_object_mapping(edge, field_name="topology edge").get("source", "")),
                str(_object_mapping(edge, field_name="topology edge").get("target", "")),
            )
            for edge in edges
        ]
        node_id_set = {
            str(_object_mapping(node, field_name="topology node").get("node_id", ""))
            for node in nodes
        } if isinstance(nodes, Sequence) and not isinstance(nodes, str) else set()
        metrics_data.setdefault("edge_count", len(edge_pairs))
        metrics_data.setdefault("duplicate_edges", len(edge_pairs) - len(set(edge_pairs)))
        metrics_data.setdefault(
            "unknown_endpoints",
            sum(
                source not in node_id_set or target not in node_id_set
                for source, target in edge_pairs
            ),
        )
        metrics_data.setdefault(
            "self_loops", sum(source == target for source, target in edge_pairs)
        )
    typed = TopologyEvidenceMetrics.from_mapping(
        {key: value for key, value in metrics_data.items() if key in metric_fields}
    )
    status = "FAIL" if any(
        getattr(typed, name) > 0
        for name in ("duplicate_nodes", "duplicate_edges", "orphan_edges", "self_loops")
    ) else "PASS"
    if data.get("status") in _STATUSES and data["status"] != "PASS":
        status = str(data["status"])
    return QualityEvidenceReceipt(
        "topology",
        receipt_id,
        status,
        str(data.get("output_fingerprint") or fingerprint(typed.to_dict())),
        source,
        hard_gate=hard_gate,
        summary="topology node and edge accounting",
        metrics=typed,
    )


def receipt_from_noise_result(
    result: Any,
    *,
    source: str = "sda.noise",
    receipt_id: str = "noise:execution",
    hard_gate: bool = False,
) -> QualityEvidenceReceipt:
    """Convert the compact SDA 13 noise result to a typed receipt."""
    data = _object_mapping(result, field_name="noise result")
    if hasattr(result, "rows"):
        rows = result.rows
        mutations = getattr(result, "mutations", ())
        data.setdefault("result_rows", len(rows))
        data.setdefault("applied_defects", len(mutations))
        data.setdefault("mutation_count", len(mutations))
        data.setdefault("requested_defects", len(mutations))
        defect_types = {
            getattr(mutation, "defect_type", "") for mutation in mutations
        }
        result_rows = len(rows)
        applied = len(mutations)
        if "duplicate_stream_event" in defect_types:
            data.setdefault("clean_rows", result_rows - applied)
        elif "missing_stream_event" in defect_types:
            data.setdefault("clean_rows", result_rows + applied)
        else:
            data.setdefault("clean_rows", result_rows)
    elif "clean_rows" not in data and "result_rows" in data:
        ledger = data.get("truth_ledger", ())
        defect_types = {
            item.get("defect_type")
            for item in ledger
            if isinstance(item, Mapping)
        }
        applied = data.get("applied_defects", data.get("mutation_count", 0))
        data.setdefault("applied_defects", applied)
        data.setdefault("requested_defects", applied)
        if "duplicate_stream_event" in defect_types:
            data["clean_rows"] = data["result_rows"] - applied
        elif "missing_stream_event" in defect_types:
            data["clean_rows"] = data["result_rows"] + applied
        else:
            data["clean_rows"] = data["result_rows"]
    metric_fields = {
        "clean_rows",
        "baseline_rows",
        "noisy_rows",
        "candidate_rows",
        "result_rows",
        "requested_defects",
        "expected_defects",
        "planned_defects",
        "applied_defects",
        "mutation_count",
        "mutated_rows",
        "ledger_rows",
    }
    typed = NoiseEvidenceMetrics.from_mapping(
        {key: value for key, value in data.items() if key in metric_fields}
    )
    status = "PASS" if typed.requested_defects == typed.applied_defects else "FAIL"
    return QualityEvidenceReceipt(
        "noise",
        receipt_id,
        status,
        str(data.get("output_fingerprint") or fingerprint(typed.to_dict())),
        source,
        hard_gate=hard_gate,
        summary="controlled-noise mutation and row accounting",
        metrics=typed,
    )
