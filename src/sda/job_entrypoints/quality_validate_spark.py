"""Databricks entrypoint for the SDA 14 quality-validation smoke flow."""

from __future__ import annotations

import argparse
import json

from sda.quality_evidence import PriorEvidenceArtifacts, QualityEvidenceError
from sda.quality_policy import QualityPolicy, QualityPolicyError
from sda.quality_spark import QualitySparkError, validate_quality_spark


def _optional_int(value: str) -> int | None:
    value = value.strip()
    return None if not value else int(value)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="sda14-smoke")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--baseline-table", required=True)
    parser.add_argument("--candidate-table", required=True)
    parser.add_argument("--report-table", required=True)
    parser.add_argument("--truth-ledger-table", default="")
    parser.add_argument("--expected-count", default=40, type=int)
    parser.add_argument("--expected-baseline-count", default=None, type=_optional_int)
    parser.add_argument("--expected-defects", default=4, type=int)
    parser.add_argument("--expected-defect-type", default="")
    parser.add_argument("--intended-use", default="qa")
    parser.add_argument("--supporting-receipts-json", default="[]")
    parser.add_argument("--supporting-artifacts-json", default="{}")
    parser.add_argument("--quality-policy-json", default="{}")
    parser.add_argument("--manifest-table", default="")
    parser.add_argument("--report-format", default="delta", choices=("delta", "parquet"))
    return parser.parse_args()


def _supporting_receipts(raw: str) -> list[dict[str, object]]:
    try:
        value = json.loads(raw or "[]")
    except json.JSONDecodeError as exc:
        raise SystemExit("supporting receipts must be a JSON object list") from exc
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise SystemExit("supporting receipts must be a JSON object list")
    return value


def _supporting_artifacts(raw: str) -> PriorEvidenceArtifacts | None:
    try:
        value = json.loads(raw or "{}")
    except json.JSONDecodeError as exc:
        raise SystemExit("supporting artifacts must be a JSON object") from exc
    if not value:
        return None
    if not isinstance(value, dict):
        raise SystemExit("supporting artifacts must be a JSON object")
    try:
        return PriorEvidenceArtifacts.from_mapping(value)
    except QualityEvidenceError as exc:
        raise SystemExit(str(exc)) from exc


def _quality_policy(raw: str) -> QualityPolicy | None:
    try:
        value = json.loads(raw or "{}")
    except json.JSONDecodeError as exc:
        raise SystemExit("quality policy must be a JSON object") from exc
    if not value:
        return None
    if not isinstance(value, dict):
        raise SystemExit("quality policy must be a JSON object")
    try:
        return QualityPolicy.from_mapping(value)
    except QualityPolicyError as exc:
        raise SystemExit(str(exc)) from exc


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture != "sda14-smoke":
        raise SystemExit("only the sda14-smoke fixture is supported by this entrypoint")
    try:
        result = validate_quality_spark(
            SparkSession.builder.getOrCreate(),
            baseline_table=args.baseline_table,
            candidate_table=args.candidate_table,
            report_table=args.report_table,
            run_id=args.run_id,
            expected_count=args.expected_count,
            expected_baseline_count=args.expected_baseline_count,
            expected_defects=args.expected_defects,
            truth_ledger_table=args.truth_ledger_table or None,
            expected_defect_type=args.expected_defect_type or None,
            intended_use=args.intended_use,
            supporting_receipts=_supporting_receipts(args.supporting_receipts_json),
            supporting_artifacts=_supporting_artifacts(args.supporting_artifacts_json),
            quality_policy=_quality_policy(args.quality_policy_json),
            manifest_table=args.manifest_table or None,
            report_format=args.report_format,
        )
    except QualitySparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
