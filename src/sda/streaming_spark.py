"""Spark-native deterministic stream generation and replay evidence."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.runtime.identifiers import QualifiedName
from sda.streaming import StreamMode


class StreamingSparkError(ValueError):
    """Raised when a Spark stream plan cannot be executed safely."""


def _name(value: str) -> QualifiedName:
    try:
        return QualifiedName.parse(value)
    except Exception as exc:
        raise StreamingSparkError("expected a safe catalog.schema.table name") from exc


def _schema_parts(value: str) -> tuple[str, str]:
    parts = value.split(".")
    if len(parts) != 2 or any(not part.strip() for part in parts):
        raise StreamingSparkError("staging schema must be catalog.schema")
    _name(f"{parts[0]}.{parts[1]}.placeholder")
    return parts[0], parts[1]


def _safe(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", value).strip("_")[:80] or "run"


def stream_table_names(staging_schema: str, run_id: str) -> tuple[str, str]:
    catalog, schema = _schema_parts(staging_schema)
    suffix = _safe(run_id)
    return (
        f"{catalog}.{schema}.sda_stream_events__{suffix}",
        f"{catalog}.{schema}.sda_stream_manifest__{suffix}",
    )


def _stream_source_name(staging_schema: str, run_id: str) -> str:
    catalog, schema = _schema_parts(staging_schema)
    return f"{catalog}.{schema}.sda_stream_source__{_safe(run_id)}"


def _checkpoint_path(checkpoint_id: str, run_id: str) -> str:
    """Resolve a checkpoint identity to a stable, run-scoped path."""
    if checkpoint_id.startswith(("dbfs:/", "/Volumes/", "s3://", "abfss://")):
        return checkpoint_id.rstrip("/")
    return f"dbfs:/tmp/sda-stream-checkpoints/{_safe(run_id)}-{_safe(checkpoint_id)}"


def generate_stream_spark(
    spark: Any,
    *,
    run_id: str,
    staging_schema: str,
    stream_id: str,
    plan_fingerprint: str,
    event_count: int,
    events_per_second: float = 1.0,
    start_time: str = "2020-01-01T00:00:00+00:00",
    schema_version: str = "1",
    checkpoint_id: str = "",
    query_id: str = "",
    watermark_delay_seconds: float = 0.0,
    mode: str = "bounded",
    seed: int = 1729,
    max_events: int = 100_000,
) -> dict[str, Any]:
    """Write deterministic events and a replay manifest without collecting rows."""
    try:
        normalized_mode = StreamMode(mode)
    except ValueError as exc:
        raise StreamingSparkError(f"unsupported stream mode: {mode}") from exc
    if not run_id.strip() or not stream_id.strip() or not plan_fingerprint.strip():
        raise StreamingSparkError("run_id, stream_id, and plan_fingerprint are required")
    if event_count < 0 or event_count > max_events or max_events < 1:
        raise StreamingSparkError("event_count exceeds max_events")
    if events_per_second <= 0:
        raise StreamingSparkError("events_per_second must be positive")
    inter_arrival_seconds = 1.0 / events_per_second
    if watermark_delay_seconds < 0 or seed < 0:
        raise StreamingSparkError("watermark delay and seed must not be negative")
    if normalized_mode is StreamMode.CONTINUOUS and not checkpoint_id.strip():
        raise StreamingSparkError("continuous streams require checkpoint_id")
    try:
        datetime.fromisoformat(start_time.replace("Z", "+00:00"))
    except ValueError as exc:
        raise StreamingSparkError("start_time must be an ISO timestamp") from exc

    catalog, schema = _schema_parts(staging_schema)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    events_name, manifest_name = stream_table_names(staging_schema, run_id)
    F = __import__("pyspark.sql.functions", fromlist=["functions"])

    base_seconds = F.unix_timestamp(F.to_timestamp(F.lit(start_time)))
    offsets = spark.range(event_count).withColumnRenamed("id", "offset")
    source_name = _stream_source_name(staging_schema, run_id)
    if normalized_mode is StreamMode.CONTINUOUS:
        # Materialise a deterministic source once, then exercise the actual
        # Structured Streaming read/write path with an available-now trigger.
        offsets.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(source_name)
        offsets = spark.readStream.table(source_name)
    event_seconds = base_seconds + F.col("offset") * F.lit(inter_arrival_seconds)
    event_time = F.to_timestamp(F.from_unixtime(event_seconds))
    event_token = F.concat_ws(
        "|", F.lit(plan_fingerprint), F.lit(stream_id), F.lit(str(seed)), F.col("offset")
    )
    events = (
        offsets.withColumn("stream_id", F.lit(stream_id))
        .withColumn("event_id", F.substring(F.sha2(event_token, 256), 1, 32))
        .withColumn("event_time", event_time)
        .withColumn("arrival_time", event_time)
        .withColumn(
            "processing_time",
            F.to_timestamp(
                F.from_unixtime(event_seconds + F.lit(watermark_delay_seconds))
            ),
        )
        .withColumn("watermark_time", F.col("processing_time"))
        .withColumn("schema_version", F.lit(schema_version))
        .withColumn("query_id", F.lit(query_id))
        .withColumn("mode", F.lit(normalized_mode.value))
        .withColumn("plan_fingerprint", F.lit(plan_fingerprint))
        .withColumn("run_id", F.lit(run_id))
    )
    event_columns = [
        "run_id",
        "stream_id",
        "event_id",
        "offset",
        "event_time",
        "arrival_time",
        "processing_time",
        "watermark_time",
        "schema_version",
        "query_id",
        "mode",
        "plan_fingerprint",
    ]
    query_id_actual = query_id
    if normalized_mode is StreamMode.CONTINUOUS:
        query = (
            events.select(*event_columns)
            .writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", _checkpoint_path(checkpoint_id, run_id))
            .trigger(availableNow=True)
            .toTable(events_name)
        )
        query.awaitTermination()
        query_id_actual = str(query.id)
        events = spark.table(events_name)
    else:
        events.select(*event_columns).write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(events_name)
    event_count_actual = events.count()
    replay_fingerprint = fingerprint(
        {
            "stream_id": stream_id,
            "plan_fingerprint": plan_fingerprint,
            "seed": seed,
            "event_count": event_count_actual,
            "events_table": events_name,
        }
    )
    manifest = spark.createDataFrame(
        [
            {
                "run_id": run_id,
                "stream_id": stream_id,
                "plan_fingerprint": plan_fingerprint,
                "mode": normalized_mode.value,
                "event_count": event_count_actual,
                "events_per_second": events_per_second,
                "inter_arrival_seconds": inter_arrival_seconds,
                "start_time": start_time,
                "schema_version": schema_version,
                "checkpoint_id": checkpoint_id,
                "query_id": query_id_actual,
                "watermark_delay_seconds": watermark_delay_seconds,
                "seed": seed,
                "replay_fingerprint": replay_fingerprint,
                "status": "STREAM_READY",
                "events_table": events_name,
                "source_table": source_name if normalized_mode is StreamMode.CONTINUOUS else "",
                "checkpoint_path": (
                    _checkpoint_path(checkpoint_id, run_id)
                    if normalized_mode is StreamMode.CONTINUOUS
                    else ""
                ),
                "execution_engine": (
                    "structured_streaming"
                    if normalized_mode is StreamMode.CONTINUOUS
                    else "batch_dataframe"
                ),
            }
        ]
    )
    manifest.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(manifest_name)
    return {
        "run_id": run_id,
        "stream_id": stream_id,
        "mode": normalized_mode.value,
        "event_count": event_count_actual,
        "events_table": events_name,
        "manifest_table": manifest_name,
        "replay_fingerprint": replay_fingerprint,
        "query_id": query_id_actual,
        "source_table": source_name if normalized_mode is StreamMode.CONTINUOUS else "",
        "status": "STREAM_READY",
    }
