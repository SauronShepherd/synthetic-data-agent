"""Databricks entrypoint for the raw-value-free privacy gate."""

from __future__ import annotations

import argparse
import json

from sda.privacy_spark import PrivacySparkError, validate_privacy_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="sda14-privacy-smoke")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--candidate-table", required=True)
    parser.add_argument("--report-table", required=True)
    parser.add_argument("--direct-identifier-columns", default="")
    parser.add_argument("--approved-columns", default="")
    parser.add_argument("--quasi-identifier-columns", default="")
    parser.add_argument("--reference-table", default="")
    parser.add_argument("--max-duplicate-rows", default=0, type=int)
    parser.add_argument("--max-reference-matches", default=0, type=int)
    parser.add_argument("--min-quasi-group-size", default=2, type=int)
    return parser.parse_args()


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture != "sda14-privacy-smoke":
        raise SystemExit("only the sda14-privacy-smoke fixture is supported")
    try:
        result = validate_privacy_spark(
            SparkSession.builder.getOrCreate(),
            candidate_table=args.candidate_table,
            report_table=args.report_table,
            run_id=args.run_id,
            direct_identifier_columns=args.direct_identifier_columns,
            approved_columns=args.approved_columns,
            quasi_identifier_columns=args.quasi_identifier_columns,
            reference_table=args.reference_table or None,
            max_duplicate_rows=args.max_duplicate_rows,
            max_reference_matches=args.max_reference_matches,
            min_quasi_group_size=args.min_quasi_group_size,
        )
    except PrivacySparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
