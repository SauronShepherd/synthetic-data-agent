"""Databricks entrypoint for the approved semantic view surface."""

from __future__ import annotations

import argparse
import json

from sda.semantic_surface_spark import SemanticSurfaceSparkError, publish_semantic_surface_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="semantic-smoke")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--source-table", required=True)
    parser.add_argument("--view-table", required=True)
    parser.add_argument("--registry-table", required=True)
    parser.add_argument("--columns", required=True)
    parser.add_argument("--approved", default="false")
    parser.add_argument("--approval-evidence", required=True)
    return parser.parse_args()


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture != "semantic-smoke":
        raise SystemExit("only the semantic-smoke fixture is supported")
    try:
        result = publish_semantic_surface_spark(
            SparkSession.builder.getOrCreate(),
            run_id=args.run_id,
            source_table=args.source_table,
            view_table=args.view_table,
            registry_table=args.registry_table,
            columns=args.columns,
            approved=args.approved.lower() == "true",
            approval_evidence=args.approval_evidence,
        )
    except SemanticSurfaceSparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
