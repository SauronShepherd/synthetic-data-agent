"""Spark quality validation for the controlled fixture."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.quality import QualityCheck, QualityReport
from sda.quality_evidence import (
    BusinessRuleEvidenceMetrics,
    DistributionEvidenceMetrics,
    NoiseEvidenceMetrics,
    NullEvidenceMetrics,
    PriorEvidenceArtifacts,
    QualityEvidenceError,
    QualityEvidenceReceipt,
    QualityEvidenceSummary,
    TopologyEvidenceMetrics,
    compose_supporting_evidence,
    normalize_receipts,
    receipt_from_join_metrics,
)
from sda.quality_policy import QualityPolicy, QualityPolicyError
from sda.runtime.identifiers import QualifiedName


class QualitySparkError(ValueError):
    """Raised when a quality validation request is unsafe or unavailable."""


def _name(value: str) -> QualifiedName:
    try:
        return QualifiedName.parse(value)
    except Exception as exc:
        raise QualitySparkError("expected a safe catalog.schema.table name") from exc


_DEFAULT_REQUIRED_COLUMNS = ("record_id", "email", "status", "event_at")


def _column(F: Any, name: str) -> Any:
    """Quote a Spark column identifier without interpolating SQL expressions."""
    return F.col("`" + name.replace("`", "``") + "`")


def _policy(value: QualityPolicy | Mapping[str, Any] | None) -> QualityPolicy:
    try:
        return value if isinstance(value, QualityPolicy) else QualityPolicy.from_mapping(value)
    except QualityPolicyError as exc:
        raise QualitySparkError(str(exc)) from exc


def _resolve_policy_value(policy_value: Any, explicit_value: Any, name: str) -> Any:
    if (
        policy_value is not None
        and explicit_value is not None
        and policy_value != explicit_value
    ):
        raise QualitySparkError(f"{name} must match the quality policy")
    return policy_value if policy_value is not None else explicit_value


def _table_ref(
    spark: Any,
    value: str,
    *,
    baseline: QualifiedName,
    candidate: QualifiedName,
) -> tuple[Any, str]:
    alias = value.casefold()
    if alias == "baseline":
        return spark.table(baseline.quoted), baseline.full_name
    if alias == "candidate":
        return spark.table(candidate.quoted), candidate.full_name
    name = _name(value)
    if not spark.catalog.tableExists(name.full_name):
        raise QualitySparkError(f"quality input table does not exist: {name.full_name}")
    return spark.table(name.quoted), name.full_name


def _table_identity(value: str, *, baseline: QualifiedName, candidate: QualifiedName) -> str:
    alias = value.casefold()
    if alias == "baseline":
        return str(baseline.full_name)
    if alias == "candidate":
        return str(candidate.full_name)
    return str(_name(value).full_name)


def _changed_rows_by_key(
    F: Any, baseline: Any, candidate: Any, *, key: str
) -> tuple[Any | None, tuple[str, ...]]:
    """Return rows whose common non-key values differ, without exposing values."""
    if key not in baseline.columns or key not in candidate.columns:
        return None, ()
    compared_columns = tuple(
        column for column in baseline.columns if column != key and column in candidate.columns
    )
    baseline_values = baseline.select(
        _column(F, key).alias("__sda_key"),
        *[
            _column(F, column).alias(f"__sda_baseline_{index}")
            for index, column in enumerate(compared_columns)
        ],
    )
    candidate_values = candidate.select(
        _column(F, key).alias("__sda_key"),
        *[
            _column(F, column).alias(f"__sda_candidate_{index}")
            for index, column in enumerate(compared_columns)
        ],
    )
    changed_condition = F.lit(False)
    for index in range(len(compared_columns)):
        changed_condition = changed_condition | ~F.col(
            f"__sda_baseline_{index}"
        ).eqNullSafe(F.col(f"__sda_candidate_{index}"))
    return (
        baseline_values.join(candidate_values, "__sda_key", "inner").where(changed_condition),
        compared_columns,
    )


def _metric_receipt(
    domain: str,
    receipt_id: str,
    status: str,
    hard_gate: bool,
    source: str,
    metrics: Any,
    summary: str,
) -> QualityEvidenceReceipt:
    return QualityEvidenceReceipt(
        domain,
        receipt_id,
        status,
        fingerprint({"domain": domain, "receipt_id": receipt_id, "metrics": metrics.to_dict()}),
        source,
        hard_gate=hard_gate,
        summary=summary,
        metrics=metrics,
    )


def _rule_receipt(
    frame: Any,
    item: Mapping[str, Any],
    *,
    source: str,
    checks: list[dict[str, Any]],
) -> QualityEvidenceReceipt:
    from sda.patterns.spark_rules import evaluate_spark_rule, parse_rules_json

    rule_id = str(item["rule_id"])
    hard_gate = bool(item["hard_gate"])
    try:
        rule = parse_rules_json(json.dumps([{key: value for key, value in item.items() if key != "hard_gate"}]))[0]
        result = evaluate_spark_rule(frame, rule)
        status = "PASS" if result.violation_rows == 0 else "FAIL"
        evidence = {
            "population_rows": result.population_rows,
            "satisfying_rows": result.satisfying_rows,
            "violation_rows": result.violation_rows,
            "satisfaction_rate": result.satisfaction_rate,
        }
        metrics = BusinessRuleEvidenceMetrics(
            rules_evaluated=1,
            conflicts_found=0,
            patterns_emitted=0,
            rules_passed=1 if status == "PASS" else 0,
            rules_failed=1 if status == "FAIL" else 0,
            rules_warned=0,
        )
        checks.append(
            {
                "check_id": f"rule:{rule_id}",
                "status": status,
                "message": "business rule satisfied"
                if status == "PASS"
                else "business rule violations detected",
                "evidence": evidence,
                "hard_gate": hard_gate,
            }
        )
    except Exception as exc:
        status = "FAIL"
        metrics = BusinessRuleEvidenceMetrics(
            rules_evaluated=1,
            conflicts_found=1,
            patterns_emitted=0,
            rules_passed=0,
            rules_failed=1,
            rules_warned=0,
        )
        checks.append(
            {
                "check_id": f"rule:{rule_id}",
                "status": status,
                "message": "business rule could not be evaluated",
                "evidence": {"reason": str(exc)},
                "hard_gate": hard_gate,
            }
        )
    return _metric_receipt(
        "business_rules",
        f"candidate:rule:{rule_id}",
        status,
        hard_gate,
        source,
        metrics,
        "candidate business-rule check",
    )


def _relationship_receipt(
    spark: Any,
    item: Mapping[str, Any],
    *,
    domain: str,
    baseline: QualifiedName,
    candidate: QualifiedName,
    checks: list[dict[str, Any]],
) -> QualityEvidenceReceipt:
    from sda.relationships.spark_metrics import measure_spark_join

    relation_id = str(item["id"])
    hard_gate = bool(item["hard_gate"])
    parent, parent_name = _table_ref(
        spark, str(item["parent_table"]), baseline=baseline, candidate=candidate
    )
    child, child_name = _table_ref(
        spark, str(item["child_table"]), baseline=baseline, candidate=candidate
    )
    try:
        metrics = measure_spark_join(
            parent,
            child,
            tuple(item["parent_columns"]),
            tuple(item["child_columns"]),
        )
        violations = {
            "orphan_rate": float(metrics["orphan_rate"]) > float(item["max_orphan_rate"]),
            "child_row_coverage": float(metrics["child_row_coverage"])
            < float(item["min_child_row_coverage"]),
            "child_value_coverage": float(metrics["child_value_coverage"])
            < float(item["min_child_value_coverage"]),
            "parent_reference_rate": float(metrics["parent_reference_rate"])
            < float(item["min_parent_reference_rate"]),
        }
        if "expected_cardinality" in item:
            violations["cardinality"] = metrics["cardinality"] != item["expected_cardinality"]
        if "min_fanout" in item:
            violations["min_fanout"] = float(metrics["fanout_max"]) < float(item["min_fanout"])
        if "max_fanout" in item:
            violations["max_fanout"] = float(metrics["fanout_max"]) > float(item["max_fanout"])
        status = "PASS" if not any(violations.values()) else "FAIL"
        checks.append(
            {
                "check_id": f"{domain}:{relation_id}",
                "status": status,
                "message": "relationship coverage is within the declared bounds"
                if status == "PASS"
                else "relationship coverage violates the declared bounds",
                "evidence": {
                    "parent_table": parent_name,
                    "child_table": child_name,
                    "metrics": {key: value for key, value in metrics.items() if key != "warnings"},
                    "violations": violations,
                },
                "hard_gate": hard_gate,
            }
        )
        receipt = receipt_from_join_metrics(
            metrics,
            domain=domain,
            source=f"{parent_name}->{child_name}",
            receipt_id=f"candidate:{domain}:{relation_id}",
            status=status,
            hard_gate=hard_gate,
        )
    except Exception as exc:
        metrics = {
            "non_null_child_rows": 0,
            "matched_child_rows": 0,
            "orphan_child_rows": 0,
            "distinct_child_keys": 0,
            "matched_distinct_child_keys": 0,
            "parent_uniqueness_ratio": 0.0,
            "child_null_rate": 0.0,
            "child_row_coverage": 0.0,
            "child_value_coverage": 0.0,
            "orphan_rate": 1.0,
            "parent_reference_rate": 0.0,
            "cardinality": "unavailable",
        }
        checks.append(
            {
                "check_id": f"{domain}:{relation_id}",
                "status": "FAIL",
                "message": "relationship could not be evaluated",
                "evidence": {"reason": str(exc), "parent_table": parent_name, "child_table": child_name},
                "hard_gate": hard_gate,
            }
        )
        receipt = receipt_from_join_metrics(
            metrics,
            domain=domain,
            source=f"{parent_name}->{child_name}",
            receipt_id=f"candidate:{domain}:{relation_id}",
            status="FAIL",
            hard_gate=hard_gate,
        )
    return receipt


def _topology_receipt(
    spark: Any,
    item: Mapping[str, Any],
    *,
    baseline: QualifiedName,
    candidate: QualifiedName,
    checks: list[dict[str, Any]],
) -> QualityEvidenceReceipt:
    topology_id = str(item["id"])
    hard_gate = bool(item["hard_gate"])
    nodes, nodes_name = _table_ref(
        spark, str(item["nodes_table"]), baseline=baseline, candidate=candidate
    )
    edges, edges_name = _table_ref(
        spark, str(item["edges_table"]), baseline=baseline, candidate=candidate
    )
    node_column = str(item["node_id_column"])
    source_column = str(item["source_column"])
    target_column = str(item["target_column"])
    metrics = {"node_count": 0, "edge_count": 0, "duplicate_nodes": 0, "duplicate_edges": 0, "orphan_edges": 0, "self_loops": 0}
    violations: dict[str, bool] = {}
    try:
        from pyspark.sql import functions as F

        missing = [
            column
            for frame, column in (
                (nodes, node_column),
                (edges, source_column),
                (edges, target_column),
            )
            if column not in frame.columns
        ]
        if missing:
            raise QualitySparkError(f"topology columns are missing: {sorted(set(missing))}")
        metrics["node_count"] = nodes.count()
        metrics["edge_count"] = edges.count()
        metrics["duplicate_nodes"] = (
            nodes.groupBy(_column(F, node_column)).count().where(F.col("count") > 1).count()
        )
        metrics["duplicate_edges"] = (
            edges.groupBy(_column(F, source_column), _column(F, target_column))
            .count()
            .where(F.col("count") > 1)
            .count()
        )
        node_values = nodes.select(_column(F, node_column).alias("__node_id")).distinct()
        source_missing = edges.join(
            node_values, _column(F, source_column) == F.col("__node_id"), "left_anti"
        )
        target_missing = edges.join(
            node_values, _column(F, target_column) == F.col("__node_id"), "left_anti"
        )
        metrics["orphan_edges"] = source_missing.unionByName(target_missing).dropDuplicates().count()
        metrics["self_loops"] = edges.where(
            _column(F, source_column).eqNullSafe(_column(F, target_column))
        ).count()
        violations = {
            "duplicate_nodes": metrics["duplicate_nodes"] > 0,
            "duplicate_edges": metrics["duplicate_edges"] > 0,
            "orphan_edges": metrics["orphan_edges"] > 0,
            "self_loops": not bool(item["allow_self_loops"]) and metrics["self_loops"] > 0,
        }
        if "expected_node_count" in item:
            violations["node_count"] = metrics["node_count"] != item["expected_node_count"]
        if "expected_edge_count" in item:
            violations["edge_count"] = metrics["edge_count"] != item["expected_edge_count"]
        if "max_degree" in item:
            source_degrees = edges.groupBy(_column(F, source_column).alias("__degree_key")).count()
            target_degrees = edges.groupBy(_column(F, target_column).alias("__degree_key")).count()
            max_degree = source_degrees.unionByName(target_degrees).groupBy("__degree_key").sum("count").where(F.col("sum(count)") > item["max_degree"]).count()
            violations["max_degree"] = max_degree > 0
        status = "PASS" if not any(violations.values()) else "FAIL"
    except Exception as exc:
        status = "FAIL"
        violations["evaluation"] = True
        checks.append(
            {
                "check_id": f"topology:{topology_id}",
                "status": status,
                "message": "topology could not be evaluated",
                "evidence": {"reason": str(exc), "nodes_table": nodes_name, "edges_table": edges_name},
                "hard_gate": hard_gate,
            }
        )
    else:
        checks.append(
            {
                "check_id": f"topology:{topology_id}",
                "status": status,
                "message": "topology is within the declared bounds"
                if status == "PASS"
                else "topology violates the declared bounds",
                "evidence": {**metrics, "nodes_table": nodes_name, "edges_table": edges_name, "violations": violations},
                "hard_gate": hard_gate,
            }
        )
    return _metric_receipt(
        "topology",
        f"candidate:topology:{topology_id}",
        status,
        hard_gate,
        f"{nodes_name}+{edges_name}",
        TopologyEvidenceMetrics(
            node_count=int(metrics["node_count"]),
            edge_count=int(metrics["edge_count"]),
            duplicate_nodes=int(metrics["duplicate_nodes"]),
            duplicate_edges=int(metrics["duplicate_edges"]),
            orphan_edges=int(metrics["orphan_edges"]),
            self_loops=int(metrics["self_loops"]),
        ),
        "candidate topology check",
    )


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
    required_columns: Sequence[str] | None = None,
    unique_key: str | None = None,
    quality_policy: QualityPolicy | Mapping[str, Any] | None = None,
    manifest_table: str | None = None,
    report_format: str = "delta",
) -> dict[str, Any]:
    """Run the bounded quality contract and materialize a typed Delta report."""
    policy = _policy(quality_policy)
    if report_format not in {"delta", "parquet"}:
        raise QualitySparkError("report_format must be delta or parquet")
    resolved_expected_count = _resolve_policy_value(
        policy.expected_count, expected_count, "expected_count"
    )
    resolved_baseline_count = _resolve_policy_value(
        policy.expected_baseline_count, expected_baseline_count, "expected_baseline_count"
    )
    resolved_expected_defects = _resolve_policy_value(
        policy.expected_defects, expected_defects, "expected_defects"
    )
    resolved_defect_type = _resolve_policy_value(
        policy.expected_defect_type, expected_defect_type, "expected_defect_type"
    )
    if policy.required_columns and required_columns is not None and tuple(required_columns) != policy.required_columns:
        raise QualitySparkError("required_columns must match the quality policy")
    resolved_required_columns = tuple(
        policy.required_columns or required_columns or _DEFAULT_REQUIRED_COLUMNS
    )
    if policy.unique_key is not None and unique_key is not None and unique_key != policy.unique_key:
        raise QualitySparkError("unique_key must match the quality policy")
    resolved_unique_key = policy.unique_key or unique_key or "record_id"
    if not run_id.strip() or not intended_use.strip():
        raise QualitySparkError("run_id and intended_use are required")
    baseline = _name(baseline_table)
    candidate = _name(candidate_table)
    report = _name(report_table)
    ledger = _name(truth_ledger_table) if truth_ledger_table else None
    manifest = _name(manifest_table) if manifest_table else None
    input_tables = {baseline.full_name.casefold(), candidate.full_name.casefold()}
    if ledger is not None:
        input_tables.add(ledger.full_name.casefold())
    if manifest is not None:
        input_tables.add(manifest.full_name.casefold())
    for relation in (*policy.relationships, *policy.joins):
        input_tables.update(
            {
                _table_identity(
                    str(relation["parent_table"]), baseline=baseline, candidate=candidate
                ).casefold(),
                _table_identity(
                    str(relation["child_table"]), baseline=baseline, candidate=candidate
                ).casefold(),
            }
        )
    for topology in policy.topology:
        input_tables.update(
            {
                _table_identity(
                    str(topology["nodes_table"]), baseline=baseline, candidate=candidate
                ).casefold(),
                _table_identity(
                    str(topology["edges_table"]), baseline=baseline, candidate=candidate
                ).casefold(),
            }
        )
    if report.full_name.casefold() in input_tables:
        raise QualitySparkError("quality report table must be separate from every input table")
    if (
        resolved_expected_count < 0
        or resolved_expected_defects < 0
        or (resolved_baseline_count is not None and resolved_baseline_count < 0)
    ):
        raise QualitySparkError("quality expectations must not be negative")
    if not spark.catalog.tableExists(baseline.full_name):
        raise QualitySparkError(f"baseline table does not exist: {baseline.full_name}")
    if not spark.catalog.tableExists(candidate.full_name):
        raise QualitySparkError(f"candidate table does not exist: {candidate.full_name}")
    if ledger is not None and not spark.catalog.tableExists(ledger.full_name):
        raise QualitySparkError(f"truth ledger table does not exist: {ledger.full_name}")
    if manifest is not None and not spark.catalog.tableExists(manifest.full_name):
        raise QualitySparkError(f"manifest table does not exist: {manifest.full_name}")

    left = spark.table(baseline.quoted)
    right = spark.table(candidate.quoted)
    F = __import__("pyspark.sql.functions", fromlist=["functions"])
    baseline_count = left.count()
    candidate_count = right.count()
    required = set(resolved_required_columns)
    baseline_missing = sorted(required - set(left.columns))
    missing = sorted(required - set(right.columns))
    has_unique_key = resolved_unique_key in right.columns
    has_record_id = "record_id" in right.columns
    has_email = "email" in right.columns
    null_keys = (
        right.where(_column(F, resolved_unique_key).isNull()).limit(1).count()
        if has_unique_key
        else None
    )
    duplicate_keys = (
        right.groupBy(_column(F, resolved_unique_key))
        .count()
        .where(F.col("count") > 1)
        .limit(1)
        .count()
        if has_unique_key
        else None
    )
    malformed = (
        right.where(F.col("email").rlike(r"__MALFORMED$")).count() if has_email else None
    )

    ledger_count = ledger_type_mismatch = ledger_missing_rows = ledger_duplicate_rows = None
    candidate_changed_rows = None
    changed_rows_in_ledger = None
    ledger_frame = None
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
            ledger_frame.groupBy("record_id")
            .count()
            .where(F.col("count") > 1)
            .limit(1)
            .count()
        )
        if has_record_id:
            ledger_missing_rows = (
                ledger_frame.select("record_id")
                .join(right.select("record_id").distinct(), "record_id", "left_anti")
                .limit(1)
                .count()
            )
        if resolved_defect_type:
            ledger_type_mismatch = (
                ledger_frame.where(
                    F.col("defect_type").isNull()
                    | (F.col("defect_type") != resolved_defect_type)
                )
                .limit(1)
                .count()
            )

    changed, compared_columns = _changed_rows_by_key(
        F, left, right, key="record_id"
    )
    if changed is not None:
        candidate_changed_rows = changed.count()
        if ledger_frame is not None:
            ledger_keys = ledger_frame.select(F.col("record_id").alias("__sda_key")).distinct()
            changed_rows_in_ledger = changed.join(ledger_keys, "__sda_key", "left_semi").count()

    actual_defects = ledger_count if ledger is not None else malformed
    candidate_defects = changed_rows_in_ledger if ledger is not None else malformed
    expected_without_ledger_supported = (
        ledger is not None or resolved_defect_type in {None, "malformed_value"}
    )
    expected_defects_status = (
        actual_defects is not None
        and candidate_defects is not None
        and actual_defects == resolved_expected_defects
        and candidate_defects == resolved_expected_defects
        and expected_without_ledger_supported
    )
    expected_defect_missing_columns = [
        column for column, present in (("record_id", has_record_id),) if not present
    ]
    if ledger is None and resolved_defect_type in {None, "malformed_value"} and not has_email:
        expected_defect_missing_columns.append("email")

    checks: list[dict[str, Any]] = [
        {
            "check_id": "baseline_row_count",
            "status": (
                "PASS"
                if resolved_baseline_count is None or baseline_count == resolved_baseline_count
                else "FAIL"
            ),
            "actual": baseline_count,
            "expected": resolved_baseline_count,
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
            "status": "PASS" if candidate_count == resolved_expected_count else "FAIL",
            "actual": candidate_count,
            "expected": resolved_expected_count,
            "hard_gate": True,
        },
        {
            "check_id": "schema",
            "status": "PASS" if not missing else "FAIL",
            "missing": missing,
            "required": sorted(required),
            "hard_gate": True,
        },
        {
            "check_id": "key_nulls",
            "status": "PASS" if null_keys == 0 else "FAIL",
            "key": resolved_unique_key,
            "null_keys": null_keys,
            "missing_key_column": not has_unique_key,
            "hard_gate": True,
        },
        {
            "check_id": "key_duplicates",
            "status": "PASS" if duplicate_keys == 0 else "FAIL",
            "key": resolved_unique_key,
            "duplicate_keys": duplicate_keys,
            "missing_key_column": not has_unique_key,
            "hard_gate": True,
        },
        {
            "check_id": "expected_defects",
            "status": "PASS" if expected_defects_status else "FAIL",
            "actual": actual_defects,
            "candidate_changed_rows": candidate_changed_rows,
            "candidate_changed_rows_in_ledger": candidate_defects,
            "candidate_markers": malformed,
            "expected": resolved_expected_defects,
            "expected_defect_type": resolved_defect_type,
            "compared_columns": list(compared_columns),
            "missing_columns": sorted(expected_defect_missing_columns),
            "ledger_required_for_type": not expected_without_ledger_supported,
            "hard_gate": True,
        },
    ]
    if ledger is not None:
        checks.append(
            {
                "check_id": "truth_ledger",
                "rows": ledger_count,
                "expected_defect_type": resolved_defect_type,
                "type_mismatch_rows": ledger_type_mismatch,
                "missing_candidate_rows": ledger_missing_rows,
                "duplicate_ledger_rows": ledger_duplicate_rows,
                "candidate_changed_rows_in_ledger": changed_rows_in_ledger,
                "missing_candidate_key": not has_record_id,
                "status": "PASS"
                if has_record_id
                and candidate_changed_rows is not None
                and changed_rows_in_ledger == ledger_count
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

    generated_receipts: list[QualityEvidenceReceipt] = []
    if policy.include_profile_receipt:
        from sda.quality_evidence import ProfileEvidenceMetrics

        profile_metrics = ProfileEvidenceMetrics(
            row_count=candidate_count,
            column_count=len(right.columns),
            profiled_column_count=len(right.columns),
        )
        profile_status = "PASS" if not missing else "FAIL"
        generated_receipts.append(
            _metric_receipt(
                "profile",
                "candidate:profile",
                profile_status,
                "profile" in policy.hard_evidence_domains,
                candidate.full_name,
                profile_metrics,
                "candidate schema and row-count profile",
            )
        )

    for column, maximum in (policy.null_rates or {}).items():
        if column in right.columns:
            null_count = right.where(_column(F, column).isNull()).count()
            rate = null_count / candidate_count if candidate_count else 0.0
            unavailable = 0
        else:
            null_count = 0
            rate = 0.0
            unavailable = 1
        status = "PASS" if not unavailable and rate <= float(maximum) else "FAIL"
        metrics = NullEvidenceMetrics(
            columns_evaluated=1,
            columns_with_nulls=1 if null_count else 0,
            max_null_rate=rate,
            unavailable_metrics=unavailable,
        )
        checks.append(
            {
                "check_id": f"null_rate:{column}",
                "status": status,
                "message": "candidate null rate is within the declared bound",
                "evidence": {
                    "column": column,
                    "nulls": null_count,
                    "rate": rate,
                    "maximum": maximum,
                    "unavailable": unavailable,
                },
                "hard_gate": True,
            }
        )
        generated_receipts.append(
            _metric_receipt(
                "nulls",
                f"candidate:nulls:{column}",
                status,
                "nulls" in policy.hard_evidence_domains or True,
                candidate.full_name,
                metrics,
                "candidate null-rate check",
            )
        )

    for item in policy.distributions:
        column = str(item["column"])
        expected = item["expected"]
        tolerance = float(item["tolerance"])
        if column not in right.columns:
            missing_categories = len(expected)
            unexpected_rows = 0
            observed_distinct = 0
            mismatches = 1
        else:
            field_types = {field.name: field.dataType.simpleString() for field in right.schema.fields}
            type_name = field_types[column]
            def _value(value: str, *, spark_type: str = type_name) -> Any:
                if spark_type.startswith(("tinyint", "smallint", "int", "bigint")):
                    return int(value)
                if spark_type.startswith(("float", "double", "decimal")):
                    return float(value)
                if spark_type == "boolean":
                    return value.casefold() == "true"
                return value
            counts: dict[str, int] = {}
            for key in expected:
                actual_value = _value(str(key))
                counts[str(key)] = right.where(
                    _column(F, column).eqNullSafe(F.lit(actual_value))
                ).count()
            observed_distinct = right.select(_column(F, column)).distinct().count()
            expected_rows = sum(counts.values())
            unexpected_rows = candidate_count - expected_rows
            missing_categories = sum(
                counts[key] == 0 for key in expected
            )
            mismatches = sum(
                abs((counts[key] / candidate_count if candidate_count else 0.0) - float(target))
                > tolerance
                for key, target in expected.items()
            )
            if unexpected_rows and (
                unexpected_rows / candidate_count if candidate_count else 0.0
            ) > tolerance:
                mismatches += 1
        status = "PASS" if mismatches == 0 else "FAIL"
        distribution_metrics = DistributionEvidenceMetrics(
            columns_evaluated=1,
            metrics_evaluated=len(expected),
            outlier_findings=mismatches,
            unavailable_metrics=1 if column not in right.columns else 0,
        )
        hard_gate = bool(item["hard_gate"])
        checks.append(
            {
                "check_id": str(item["id"]),
                "status": status,
                "message": "candidate distribution is within the declared tolerance"
                if status == "PASS"
                else "candidate distribution is outside the declared tolerance",
                "evidence": {
                    "column": column,
                    "observed_distinct": observed_distinct,
                    "missing_expected_categories": missing_categories,
                    "unexpected_rows": unexpected_rows,
                    "mismatches": mismatches,
                    "tolerance": tolerance,
                },
                "hard_gate": hard_gate,
            }
        )
        generated_receipts.append(
            _metric_receipt(
                "distribution",
                f"candidate:{item['id']}",
                status,
                hard_gate,
                candidate.full_name,
                distribution_metrics,
                "candidate distribution check",
            )
        )

    for item in policy.rules:
        generated_receipts.append(
            _rule_receipt(right, item, source=candidate.full_name, checks=checks)
        )
    for item in policy.relationships:
        generated_receipts.append(
            _relationship_receipt(
                spark,
                item,
                domain="relationships",
                baseline=baseline,
                candidate=candidate,
                checks=checks,
            )
        )
    for item in policy.joins:
        generated_receipts.append(
            _relationship_receipt(
                spark,
                item,
                domain="joins",
                baseline=baseline,
                candidate=candidate,
                checks=checks,
            )
        )
    for item in policy.topology:
        generated_receipts.append(
            _topology_receipt(
                spark,
                item,
                baseline=baseline,
                candidate=candidate,
                checks=checks,
            )
        )

    noise_status = "PASS" if expected_defects_status else "FAIL"
    try:
        noise_metrics = NoiseEvidenceMetrics(
            clean_rows=baseline_count,
            noisy_rows=candidate_count,
            requested_defects=resolved_expected_defects,
            applied_defects=max(candidate_defects or 0, 0),
        )
    except QualityEvidenceError:
        noise_metrics = NoiseEvidenceMetrics(
            clean_rows=baseline_count,
            noisy_rows=candidate_count,
            requested_defects=min(resolved_expected_defects, baseline_count),
            applied_defects=min(max(candidate_defects or 0, 0), max(baseline_count, candidate_count)),
        )
    generated_receipts.append(
        _metric_receipt(
            "noise",
            f"candidate:noise:{run_id}",
            noise_status,
            True,
            f"{candidate.full_name}+{ledger.full_name if ledger else 'marker-fallback'}",
            noise_metrics,
            "candidate controlled-noise accounting",
        )
    )

    try:
        if supporting_artifacts is not None and supporting_receipts:
            raise QualityEvidenceError("provide supporting receipts or prior artifacts, not both")
        if supporting_artifacts is not None:
            if isinstance(supporting_artifacts, Mapping):
                prior_receipts = PriorEvidenceArtifacts.from_mapping(supporting_artifacts).to_receipts()
            else:
                prior_receipts = supporting_artifacts.to_receipts()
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
        raise QualitySparkError(str(exc)) from exc

    for receipt in supporting.receipts:
        checks.append(
            {
                "check_id": f"evidence:{receipt.domain}:{receipt.receipt_id}",
                "status": receipt.status,
                "message": "typed quality evidence receipt",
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
            "message": "typed quality evidence is recorded without a universal score",
            "hard_gate": bool(supporting.hard_failures),
            "evidence": supporting.to_dict(),
        }
    )
    missing_required = sorted(set(policy.required_evidence_domains) - set(supporting.domains))
    if policy.required_evidence_domains:
        checks.append(
            {
                "check_id": "required_evidence",
                "status": "FAIL" if missing_required else "PASS",
                "message": "required quality evidence domains are present"
                if not missing_required
                else "required quality evidence domains are missing",
                "evidence": {
                    "required_domains": list(policy.required_evidence_domains),
                    "missing_domains": missing_required,
                },
                "hard_gate": True,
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
        "quality_policy": policy.to_dict(),
        "supporting_evidence": supporting.to_dict(),
        "checks": checks,
        "quality_report": quality_report_dict,
        "quality_report_fingerprint": quality_report_dict["fingerprint"],
    }
    payload["report_fingerprint"] = fingerprint(payload)

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {report.catalog}.{report.schema}")
    report_row = {
        "run_id": run_id,
        "intended_use": intended_use,
        "technical_disposition": status,
        "report_fingerprint": payload["report_fingerprint"],
        "report_json": json.dumps(payload, sort_keys=True),
    }
    if spark.catalog.tableExists(report.full_name):
        if report_format == "delta":
            escaped_run_id = run_id.replace("'", "''")
            try:
                spark.sql(
                    f"DELETE FROM {report.full_name} WHERE run_id = '{escaped_run_id}'"
                )
            except Exception as exc:
                raise QualitySparkError(
                    "quality report table exists but could not replace this run"
                ) from exc
        else:
            spark.sql(f"DROP TABLE {report.full_name}")
    write_mode = "append" if report_format == "delta" else "overwrite"
    spark.createDataFrame([report_row]).write.format(report_format).mode(write_mode).option(
        "mergeSchema", "true"
    ).saveAsTable(report.quoted)

    if manifest is not None:
        manifest_columns = set(spark.table(manifest.quoted).columns)
        if "run_id" not in manifest_columns or "status" not in manifest_columns:
            raise QualitySparkError("manifest table must contain run_id and status columns")
        if "validation_report_fingerprint" not in manifest_columns:
            spark.sql(
                f"ALTER TABLE {manifest.full_name} ADD COLUMNS (validation_report_fingerprint STRING)"
            )
        escaped_status = "VALIDATED" if status == "PASS" else "QUALITY_FAILED"
        escaped_fp = payload["quality_report_fingerprint"].replace("'", "''")
        escaped_run_id = run_id.replace("'", "''")
        spark.sql(
            f"UPDATE {manifest.full_name} SET status = '{escaped_status}', "
            f"validation_report_fingerprint = '{escaped_fp}' WHERE run_id = '{escaped_run_id}'"
        )

    if status != "PASS":
        raise QualitySparkError("quality output failed a hard validation gate")
    return payload
