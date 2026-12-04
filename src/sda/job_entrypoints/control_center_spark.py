"""Databricks entrypoint for the safe control-center projection."""

from __future__ import annotations

import argparse
import json

from sda.control_center_spark import ControlCenterSparkError, project_control_center_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="sda16-control-center-smoke")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output-table", required=True)
    parser.add_argument("--source-tables", required=True)
    return parser.parse_args()


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture != "sda16-control-center-smoke":
        raise SystemExit("only the sda16-control-center-smoke fixture is supported")
    try:
        result = project_control_center_spark(
            SparkSession.builder.getOrCreate(),
            run_id=args.run_id,
            output_table=args.output_table,
            source_tables=args.source_tables,
        )
    except ControlCenterSparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
