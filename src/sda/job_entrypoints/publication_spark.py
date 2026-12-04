"""Databricks entrypoint for Delta-backed publication transitions."""

from __future__ import annotations

import argparse
import json

from sda.publication_spark import PublicationSparkError, transition_publication_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default="sda20-publication-smoke")
    parser.add_argument("--action", required=True, choices=("stage", "validate", "approve", "publish", "revoke"))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dataset-id", required=True)
    parser.add_argument("--dataset-version", required=True)
    parser.add_argument("--source-table", required=True)
    parser.add_argument("--registry-table", required=True)
    parser.add_argument("--validation-table", default="")
    parser.add_argument("--privacy-table", default="")
    parser.add_argument("--validation-fingerprint", default="")
    parser.add_argument("--privacy-policy-ref", default="strict-spark-v1")
    parser.add_argument("--actor", default="")
    parser.add_argument("--alias", default="")
    parser.add_argument("--reason", default="")
    parser.add_argument("--approved", default="false")
    return parser.parse_args()


def main() -> None:
    from pyspark.sql import SparkSession

    args = parse_args()
    if args.fixture != "sda20-publication-smoke":
        raise SystemExit("only the sda20-publication-smoke fixture is supported")
    try:
        result = transition_publication_spark(
            SparkSession.builder.getOrCreate(),
            action=args.action,
            run_id=args.run_id,
            dataset_id=args.dataset_id,
            dataset_version=args.dataset_version,
            source_table=args.source_table,
            registry_table=args.registry_table,
            validation_table=args.validation_table,
            privacy_table=args.privacy_table,
            validation_fingerprint=args.validation_fingerprint,
            privacy_policy_ref=args.privacy_policy_ref,
            actor=args.actor,
            alias=args.alias,
            reason=args.reason,
            approved=args.approved.lower() == "true",
        )
    except PublicationSparkError as exc:
        raise SystemExit(str(exc)) from exc
    print(json.dumps(result, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
