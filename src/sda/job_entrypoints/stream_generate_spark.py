"""Databricks entrypoint for deterministic stream generation."""

from __future__ import annotations

import argparse
import json

from sda.streaming_spark import StreamingSparkError, generate_stream_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="sda-stream-smoke")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--staging-schema", required=True)
    parser.add_argument("--stream-id", default="sda-stream")
    parser.add_argument("--plan-fingerprint", required=True)
    parser.add_argument("--event-count", default=20, type=int)
    parser.add_argument("--events-per-second", default=1.0, type=float)
    parser.add_argument("--start-time", default="2020-01-01T00:00:00+00:00")
    parser.add_argument("--schema-version", default="1")
    parser.add_argument("--checkpoint-id", default="")
    parser.add_argument("--query-id", default="")
    parser.add_argument("--watermark-delay-seconds", default=0.0, type=float)
    parser.add_argument("--mode", default="bounded")
    parser.add_argument("--seed", default=1729, type=int)
    parser.add_argument("--max-events", default=100_000, type=int)
    return parser.parse_args()


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture != "sda-stream-smoke":
        raise SystemExit("only the sda-stream-smoke fixture is supported")
    try:
        result = generate_stream_spark(
            SparkSession.builder.getOrCreate(),
            run_id=args.run_id,
            staging_schema=args.staging_schema,
            stream_id=args.stream_id,
            plan_fingerprint=args.plan_fingerprint,
            event_count=args.event_count,
            events_per_second=args.events_per_second,
            start_time=args.start_time,
            schema_version=args.schema_version,
            checkpoint_id=args.checkpoint_id,
            query_id=args.query_id,
            watermark_delay_seconds=args.watermark_delay_seconds,
            mode=args.mode,
            seed=args.seed,
            max_events=args.max_events,
        )
    except StreamingSparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
