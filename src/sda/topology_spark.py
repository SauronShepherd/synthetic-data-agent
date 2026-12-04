"""Distributed Spark implementation of the SDA 12 topology contract."""

from __future__ import annotations

import re
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.runtime.identifiers import QualifiedName


class TopologySparkError(ValueError):
    """Raised when a Spark topology fixture cannot satisfy its contract."""


def _safe_run_id(run_id: str) -> str:
    token = re.sub(r"[^A-Za-z0-9_]+", "_", run_id).strip("_") or "run"
    return token[:80]


def _schema_parts(schema: str) -> tuple[str, str]:
    parts = schema.split(".")
    if len(parts) != 2 or any(not part.strip() for part in parts):
        raise TopologySparkError("staging schema must be catalog.schema")
    QualifiedName.parse(f"{parts[0]}.{parts[1]}.placeholder")
    return parts[0], parts[1]


def topology_table_names(staging_schema: str, run_id: str) -> tuple[str, str, str]:
    """Return run-scoped node, edge, and manifest table names."""
    catalog, schema = _schema_parts(staging_schema)
    suffix = _safe_run_id(run_id)
    return (
        f"{catalog}.{schema}.sda12_nodes__{suffix}",
        f"{catalog}.{schema}.sda12_edges__{suffix}",
        f"{catalog}.{schema}.sda12_manifest__{suffix}",
    )


def generate_topology_spark(
    spark: Any,
    *,
    plan_fingerprint: str,
    run_id: str,
    staging_schema: str,
    node_count: int,
    edge_count: int,
    acyclic: bool = False,
    bipartite: bool = False,
    kind: str = "directed",
    allow_self_loops: bool = False,
    allow_parallel_edges: bool = False,
    max_degree: int | None = None,
    max_in_degree: int | None = None,
    max_out_degree: int | None = None,
    community_count: int = 1,
    weighted: bool = False,
    temporal: bool = False,
) -> dict[str, Any]:
    """Generate and validate a deterministic bounded topology in Spark.

    The fixture uses a stable path for acyclic graphs and a stable ring for
    cyclic graphs.  Both are expressed as DataFrame columns.  Counts and
    validation flags are the only compact values brought to the driver.
    """
    if not plan_fingerprint.strip():
        raise TopologySparkError("plan fingerprint is required")
    if node_count < 1:
        raise TopologySparkError("node_count must be positive for a Spark topology")
    if edge_count < 0:
        raise TopologySparkError("edge_count must not be negative")
    normalized_kind = kind.strip().lower()
    if normalized_kind not in {"directed", "undirected"}:
        raise TopologySparkError("kind must be directed or undirected")
    if community_count < 1:
        raise TopologySparkError("community_count must be positive")
    if any(value is not None and value < 0 for value in (max_degree, max_in_degree, max_out_degree)):
        raise TopologySparkError("degree limits must not be negative")
    capacity = node_count - 1 if acyclic else node_count
    if acyclic and edge_count > node_count - 1:
        raise TopologySparkError("acyclic topology cannot exceed node_count - 1 edges")
    if not allow_parallel_edges:
        capacity = (
            node_count * max(node_count - 1, 0)
            if normalized_kind == "directed" and allow_self_loops is False
            else node_count * node_count
            if normalized_kind == "directed"
            else node_count * max(node_count - 1, 0) // 2
            if not allow_self_loops
            else node_count * (node_count + 1) // 2
        )
    if max_degree is not None and 2 * edge_count > node_count * max_degree:
        raise TopologySparkError("edge_count exceeds max_degree capacity")
    if normalized_kind == "directed" and max_in_degree is not None and edge_count > node_count * max_in_degree:
        raise TopologySparkError("edge_count exceeds max_in_degree capacity")
    if normalized_kind == "directed" and max_out_degree is not None and edge_count > node_count * max_out_degree:
        raise TopologySparkError("edge_count exceeds max_out_degree capacity")
    if edge_count > capacity:
        raise TopologySparkError(
            f"edge_count {edge_count} cannot be realized by the selected topology fixture"
        )
    staging_catalog, staging_schema_name = _schema_parts(staging_schema)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{staging_catalog}`.`{staging_schema_name}`")
    F = __import__("pyspark.sql.functions", fromlist=["functions"])
    nodes_name, edges_name, manifest_name = topology_table_names(staging_schema, run_id)

    node_index = F.col("node_index")
    node_token = F.concat_ws("|", F.lit(plan_fingerprint), F.lit("node"), node_index.cast("string"))
    community_expr = F.pmod(F.col("node_index"), F.lit(community_count))
    nodes = (
        spark.range(node_count)
        .withColumnRenamed("id", "node_index")
        .withColumn("node_id", F.substring(F.sha2(node_token, 256), 1, 24))
        .withColumn("community_id", community_expr)
        .withColumn("run_id", F.lit(run_id))
    )
    edges = spark.range(edge_count).withColumnRenamed("id", "edge_index")
    if acyclic:
        source_index = F.col("edge_index")
        target_index = F.col("edge_index") + F.lit(1)
    elif bipartite:
        left_size = max(node_count // 2, 1)
        right_start = left_size
        right_size = node_count - right_start
        if right_size < 1 or edge_count > min(left_size, right_size):
            raise TopologySparkError("bipartite fixture cannot realize requested edge count")
        source_index = F.col("edge_index")
        target_index = F.lit(right_start) + F.col("edge_index")
    else:
        source_index = F.col("edge_index")
        target_index = F.pmod(F.col("edge_index") + F.lit(1), F.lit(node_count))
    edge_token = F.concat_ws("|", F.lit(plan_fingerprint), F.lit("edge"), F.col("edge_index"))
    source_token = F.concat_ws("|", F.lit(plan_fingerprint), F.lit("node"), source_index)
    target_token = F.concat_ws("|", F.lit(plan_fingerprint), F.lit("node"), target_index)
    edges = (
        edges.withColumn("source_index", source_index)
        .withColumn("target_index", target_index)
        .withColumn("edge_id", F.substring(F.sha2(edge_token, 256), 1, 24))
        .withColumn("source", F.substring(F.sha2(source_token, 256), 1, 24))
        .withColumn("target", F.substring(F.sha2(target_token, 256), 1, 24))
        .withColumn("run_id", F.lit(run_id))
        .withColumn(
            "weight",
            F.when(
                F.lit(weighted),
                F.pmod(F.abs(F.xxhash64(edge_token)), F.lit(1_000_000))
                / F.lit(1_000_000.0),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "edge_time",
            F.when(
                F.lit(temporal),
                F.from_unixtime(
                    F.unix_timestamp(F.lit("2020-01-01 00:00:00")) + F.col("edge_index")
                ).cast("timestamp"),
            ).otherwise(F.lit(None).cast("timestamp")),
        )
    )
    node_columns = ["run_id", "node_id", "node_index", "community_id"]
    edge_columns = [
        "run_id",
        "edge_id",
        "source",
        "target",
        "source_index",
        "target_index",
        "weight",
        "edge_time",
    ]
    nodes.select(*node_columns).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(nodes_name)
    edges.select(*edge_columns).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(edges_name)

    node_rows = nodes.count()
    edge_rows = edges.count()
    duplicate_nodes = nodes.groupBy("node_id").count().where(F.col("count") > 1).limit(1).count()
    edge_pairs = edges.withColumn(
        "pair_source",
        F.least(F.col("source"), F.col("target"))
        if normalized_kind == "undirected"
        else F.col("source"),
    ).withColumn(
        "pair_target",
        F.greatest(F.col("source"), F.col("target"))
        if normalized_kind == "undirected"
        else F.col("target"),
    )
    duplicate_edges = (
        edge_pairs.groupBy("pair_source", "pair_target")
        .count()
        .where(F.col("count") > 1)
        .limit(1)
        .count()
    )
    unknown_endpoints = (
        edges.select("source")
        .union(edges.select("target"))
        .join(nodes.select("node_id"), F.col("source") == F.col("node_id"), "left_anti")
        .limit(1)
        .count()
    )
    self_loops = edges.where(F.col("source") == F.col("target")).count()
    degree_frame = edges.select("source").union(edges.select("target")).groupBy("source").count()
    max_observed_degree = degree_frame.agg(F.max("count").alias("max_degree")).first()["max_degree"] or 0
    out_degree_frame = edges.groupBy("source").count()
    max_observed_out_degree = out_degree_frame.agg(F.max("count").alias("max_degree")).first()["max_degree"] or 0
    in_degree_frame = edges.groupBy("target").count()
    max_observed_in_degree = in_degree_frame.agg(F.max("count").alias("max_degree")).first()["max_degree"] or 0
    degree_ok = (
        (max_degree is None or max_observed_degree <= max_degree)
        and (normalized_kind != "directed" or max_in_degree is None or max_observed_in_degree <= max_in_degree)
        and (normalized_kind != "directed" or max_out_degree is None or max_observed_out_degree <= max_out_degree)
    )
    status = (
        "PASS"
        if (
            node_rows == node_count
            and edge_rows == edge_count
            and duplicate_nodes == 0
            and duplicate_edges == 0
            and unknown_endpoints == 0
            and (allow_self_loops or self_loops == 0)
            and (allow_parallel_edges or duplicate_edges == 0)
            and degree_ok
        )
        else "FAIL"
    )
    output_fingerprint = fingerprint(
        {
            "plan_fingerprint": plan_fingerprint,
            "node_count": node_count,
            "edge_count": edge_count,
            "acyclic": acyclic,
            "bipartite": bipartite,
            "kind": normalized_kind,
            "allow_self_loops": allow_self_loops,
            "allow_parallel_edges": allow_parallel_edges,
            "community_count": community_count,
            "weighted": weighted,
            "temporal": temporal,
        }
    )
    manifest = spark.createDataFrame(
        [
            {
                "run_id": run_id,
                "plan_fingerprint": plan_fingerprint,
                "output_fingerprint": output_fingerprint,
                "node_count": node_rows,
                "edge_count": edge_rows,
                "duplicate_nodes": duplicate_nodes,
                "duplicate_edges": duplicate_edges,
                "unknown_endpoints": unknown_endpoints,
                "self_loops": self_loops,
                "max_observed_degree": max_observed_degree,
                "max_observed_in_degree": max_observed_in_degree,
                "max_observed_out_degree": max_observed_out_degree,
                "kind": normalized_kind,
                "community_count": community_count,
                "weighted": weighted,
                "temporal": temporal,
                "status": status,
                "nodes_table": nodes_name,
                "edges_table": edges_name,
            }
        ]
    )
    manifest.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        manifest_name
    )
    result = {
        "run_id": run_id,
        "status": status,
        "node_count": node_rows,
        "edge_count": edge_rows,
        "duplicate_nodes": duplicate_nodes,
        "duplicate_edges": duplicate_edges,
        "unknown_endpoints": unknown_endpoints,
        "self_loops": self_loops,
        "nodes_table": nodes_name,
        "edges_table": edges_name,
        "manifest_table": manifest_name,
        "output_fingerprint": output_fingerprint,
    }
    if status != "PASS":
        raise TopologySparkError("topology output failed structural validation")
    return result
