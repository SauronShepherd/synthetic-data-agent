"""Databricks entrypoint for the SDA 12 topology smoke flow."""

from __future__ import annotations

import argparse
import json

from sda.topology_spark import TopologySparkError, generate_topology_spark


def _optional_int(value: str) -> int | None:
    return None if not value.strip() else int(value)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="sda12-smoke")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--staging-schema", required=True)
    parser.add_argument("--plan-fingerprint", default="sda12-plan")
    parser.add_argument("--node-count", default="8", type=int)
    parser.add_argument("--edge-count", default="8", type=int)
    parser.add_argument("--acyclic", default="false")
    parser.add_argument("--bipartite", default="false")
    parser.add_argument("--kind", default="directed")
    parser.add_argument("--allow-self-loops", default="false")
    parser.add_argument("--allow-parallel-edges", default="false")
    parser.add_argument("--max-degree", default="", type=_optional_int)
    parser.add_argument("--max-in-degree", default="", type=_optional_int)
    parser.add_argument("--max-out-degree", default="", type=_optional_int)
    parser.add_argument("--community-count", default="1", type=int)
    parser.add_argument("--weighted", default="false")
    parser.add_argument("--temporal", default="false")
    return parser.parse_args()


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture != "sda12-smoke":
        raise SystemExit("only the sda12-smoke fixture is supported by this entrypoint")
    try:
        result = generate_topology_spark(
            SparkSession.builder.getOrCreate(),
            plan_fingerprint=args.plan_fingerprint,
            run_id=args.run_id,
            staging_schema=args.staging_schema,
            node_count=args.node_count,
            edge_count=args.edge_count,
            acyclic=args.acyclic.lower() == "true",
            bipartite=args.bipartite.lower() == "true",
            kind=args.kind,
            allow_self_loops=args.allow_self_loops.lower() == "true",
            allow_parallel_edges=args.allow_parallel_edges.lower() == "true",
            max_degree=args.max_degree,
            max_in_degree=args.max_in_degree,
            max_out_degree=args.max_out_degree,
            community_count=args.community_count,
            weighted=args.weighted.lower() == "true",
            temporal=args.temporal.lower() == "true",
        )
    except TopologySparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
