"""Databricks entrypoint for the SDA 13 controlled-noise smoke flow."""

from __future__ import annotations

import argparse
import json

from sda.noise import SUPPORTED_DEFECTS
from sda.noise_spark import NoiseSparkError, generate_noise_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="sda13-smoke")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--staging-schema", required=True)
    parser.add_argument("--noise-id", default="sda13-noise")
    parser.add_argument("--profile", default="qa")
    parser.add_argument("--defect-type", default="malformed_value")
    parser.add_argument("--budget", default=0, type=int)
    parser.add_argument("--rate", default="")
    parser.add_argument("--seed", default=1729, type=int)
    parser.add_argument("--row-count", default=40, type=int)
    parser.add_argument("--scenario", default="")
    return parser.parse_args()


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture not in {"sda13-smoke", "sda13-all-defects"}:
        raise SystemExit("only the sda13-smoke and sda13-all-defects fixtures are supported")
    try:
        spark = SparkSession.builder.getOrCreate()
        defect_types = (
            tuple(sorted(SUPPORTED_DEFECTS)) if args.defect_type == "all" else (args.defect_type,)
        )
        result = [
            generate_noise_spark(
                spark,
                run_id=f"{args.run_id}-{defect_type}",
                staging_schema=args.staging_schema,
                noise_id=f"{args.noise_id}-{defect_type}",
                profile=args.profile,
                defect_type=defect_type,
                budget=args.budget,
                rate=float(args.rate) if args.rate else None,
                seed=args.seed,
                row_count=args.row_count,
                scenario=args.scenario,
            )
            for defect_type in defect_types
        ]
    except NoiseSparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result[0] if len(result) == 1 else result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
