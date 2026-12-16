"""Databricks entrypoint for reviewed semantic benchmark questions."""

from __future__ import annotations

import argparse
import json

from sda.semantic_query_spark import SemanticQuerySparkError, execute_semantic_query_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="sda15-semantic-query-smoke")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--view-table", required=True)
    parser.add_argument("--registry-table", required=True)
    parser.add_argument("--answer-table", required=True)
    parser.add_argument("--question-id", required=True)
    parser.add_argument("--evidence-status", default="APPROVED")
    parser.add_argument("--stale", type=str.lower, choices=("true", "false"), default="false")
    return parser.parse_args()


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture != "sda15-semantic-query-smoke":
        raise SystemExit("only the sda15-semantic-query-smoke fixture is supported")
    try:
        result = execute_semantic_query_spark(
            SparkSession.builder.getOrCreate(),
            run_id=args.run_id,
            view_table=args.view_table,
            registry_table=args.registry_table,
            answer_table=args.answer_table,
            question_id=args.question_id,
            evidence_status=args.evidence_status,
            stale=args.stale.lower() == "true",
        )
    except SemanticQuerySparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
