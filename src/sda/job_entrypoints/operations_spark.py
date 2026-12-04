"""Databricks entrypoint for run-scoped operational actions."""

from __future__ import annotations

import argparse
import json

from sda.operations_spark import OperationsSparkError, execute_operation_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="sda19-action-smoke")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--operation", required=True, choices=("retry", "quarantine", "revoke"))
    parser.add_argument("--target-table", required=True)
    parser.add_argument("--staging-schema", required=True)
    parser.add_argument("--approved", default="false")
    parser.add_argument("--max-rows", default=100_000, type=int)
    return parser.parse_args()


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture != "sda19-action-smoke":
        raise SystemExit("only the sda19-action-smoke fixture is supported")
    try:
        result = execute_operation_spark(
            SparkSession.builder.getOrCreate(),
            run_id=args.run_id,
            operation=args.operation,
            target_table=args.target_table,
            staging_schema=args.staging_schema,
            approved=args.approved.lower() == "true",
            max_rows=args.max_rows,
        )
    except OperationsSparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
