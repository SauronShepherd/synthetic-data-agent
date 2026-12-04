"""Distributed Spark adapter for the controlled-noise contract."""

from __future__ import annotations

import re
from typing import Any

from sda.artifacts.fingerprint import fingerprint
from sda.noise import PROFILE_DEFAULT_RATES, SUPPORTED_DEFECTS, NoiseProfile
from sda.runtime.identifiers import QualifiedName


class NoiseSparkError(ValueError):
    """Raised when a Spark noise plan cannot be applied safely."""


def _schema_parts(schema: str) -> tuple[str, str]:
    parts = schema.split(".")
    if len(parts) != 2 or any(not part.strip() for part in parts):
        raise NoiseSparkError("staging schema must be catalog.schema")
    QualifiedName.parse(f"{parts[0]}.{parts[1]}.placeholder")
    return parts[0], parts[1]


def _safe_run_id(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", run_id).strip("_")[:80] or "run"


def noise_table_names(staging_schema: str, run_id: str) -> tuple[str, str, str, str]:
    """Return separate clean, noisy, ledger, and manifest destinations."""
    catalog, schema = _schema_parts(staging_schema)
    suffix = _safe_run_id(run_id)
    return (
        f"{catalog}.{schema}.sda13_clean__{suffix}",
        f"{catalog}.{schema}.sda13_noisy__{suffix}",
        f"{catalog}.{schema}.sda13_truth_ledger__{suffix}",
        f"{catalog}.{schema}.sda13_manifest__{suffix}",
    )


def _target_defects(profile: NoiseProfile, row_count: int, budget: int, rate: float | None) -> int:
    if budget < 0:
        raise NoiseSparkError("noise budget must not be negative")
    if rate is not None and not 0.0 <= rate <= 1.0:
        raise NoiseSparkError("noise rate must be between zero and one")
    if budget and rate is not None:
        raise NoiseSparkError("noise budget and rate are mutually exclusive")
    desired = (
        budget
        if budget
        else int((rate if rate is not None else PROFILE_DEFAULT_RATES[profile]) * row_count + 0.5)
    )
    return min(max(desired, 0), row_count)


_TARGET_COLUMNS = {
    "null_injection": "email",
    "casing": "email",
    "misspelling": "email",
    "malformed_value": "email",
    "invalid_category": "status",
    "out_of_range": "numeric_value",
    "omission": "email",
    "duplicate": "email",
    "near_duplicate": "email",
    "future_timestamp": "event_at",
    "invalid_state": "status",
    "out_of_order_timestamp": "event_at",
    "late_stream_event": "event_at",
    "missing_stream_event": "event_id",
    "duplicate_stream_event": "event_id",
    "broken_foreign_key": "parent_id",
    "drift": "numeric_value",
}


def _target_column(defect_type: str) -> str:
    try:
        return _TARGET_COLUMNS[defect_type]
    except KeyError as exc:
        raise NoiseSparkError(f"unsupported defect type: {defect_type}") from exc


def generate_noise_spark(
    spark: Any,
    *,
    run_id: str,
    staging_schema: str,
    noise_id: str,
    profile: str = "qa",
    defect_type: str = "malformed_value",
    budget: int = 0,
    rate: float | None = None,
    seed: int = 1729,
    row_count: int = 40,
    scenario: str = "",
) -> dict[str, Any]:
    """Write a clean baseline and a deterministic Spark derivative for every local defect family."""
    try:
        normalized_profile = NoiseProfile(profile)
    except ValueError as exc:
        raise NoiseSparkError(f"unsupported noise profile: {profile}") from exc
    if defect_type not in SUPPORTED_DEFECTS:
        raise NoiseSparkError(f"unsupported defect type: {defect_type}")
    if not noise_id.strip() or seed < 0 or row_count < 1:
        raise NoiseSparkError("noise_id, non-negative seed, and positive row_count are required")
    if defect_type == "duplicate" and row_count < 2:
        raise NoiseSparkError("duplicate defects require at least two baseline rows")
    if scenario and not scenario.strip():
        raise NoiseSparkError("scenario must not be whitespace")
    target_defects = _target_defects(normalized_profile, row_count, budget, rate)
    target_column = _target_column(defect_type)
    catalog, schema = _schema_parts(staging_schema)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    clean_name, noisy_name, ledger_name, manifest_name = noise_table_names(staging_schema, run_id)
    F = __import__("pyspark.sql.functions", fromlist=["functions"])

    clean_schema = [
        "record_id",
        "event_id",
        "email",
        "status",
        "numeric_value",
        "event_at",
        "arrival_at",
        "parent_id",
    ]
    baseline_fingerprint = fingerprint(
        {
            "noise_id": noise_id,
            "row_count": row_count,
            "profile": normalized_profile.value,
            "seed": seed,
            "scenario": scenario,
            "clean_schema": clean_schema,
        }
    )
    clean = (
        spark.range(row_count)
        .withColumnRenamed("id", "record_id")
        .withColumn("event_id", F.concat(F.lit("event-"), F.col("record_id")))
        .withColumn("email", F.concat(F.lit("user-"), F.col("record_id"), F.lit("@example.test")))
        .withColumn(
            "status",
            F.when(F.pmod(F.col("record_id"), F.lit(2)) == 0, F.lit("active")).otherwise(
                F.lit("inactive")
            ),
        )
        .withColumn("numeric_value", F.col("record_id").cast("double") + F.lit(0.5))
        .withColumn(
            "event_at",
            F.to_timestamp(
                F.date_add(F.to_date(F.lit("2025-01-01")), F.col("record_id").cast("int"))
            ),
        )
        .withColumn("arrival_at", F.expr("event_at + INTERVAL 1 DAY"))
        .withColumn("parent_id", F.floor(F.col("record_id") / F.lit(2)).cast("long"))
    )
    selection_token = F.concat_ws(
        "|", F.lit(noise_id), F.lit(str(seed)), F.lit(scenario), F.lit("selection"), F.col("record_id")
    )
    selected = (
        clean.select("record_id", F.xxhash64(selection_token).alias("__selection_key"))
        .orderBy(F.col("__selection_key"), F.col("record_id"))
        .limit(target_defects)
        .select("record_id")
        .withColumn("__noise_selected", F.lit(True))
    )
    marked = clean.join(selected, on="record_id", how="left")
    selected_flag = F.coalesce(F.col("__noise_selected"), F.lit(False))
    selected_records = marked.where(selected_flag).select("record_id")

    if defect_type == "malformed_value":
        noisy = marked.withColumn(
            "email", F.when(selected_flag, F.concat(F.col("email"), F.lit("__MALFORMED"))).otherwise(F.col("email"))
        )
    elif defect_type == "null_injection":
        noisy = marked.withColumn(
            "email", F.when(selected_flag, F.lit(None).cast("string")).otherwise(F.col("email"))
        )
    elif defect_type == "casing":
        noisy = marked.withColumn(
            "email", F.when(selected_flag, F.upper(F.col("email"))).otherwise(F.col("email"))
        )
    elif defect_type == "misspelling":
        replacement = F.when(
            F.lower(F.substring(F.col("email"), 1, 1)) == F.lit("x"), F.lit("z")
        ).otherwise(F.lit("x"))
        noisy = marked.withColumn(
            "email",
            F.when(
                selected_flag,
                F.concat(replacement, F.substring(F.col("email"), 2, 1000)),
            ).otherwise(F.col("email")),
        )
    elif defect_type == "invalid_category":
        noisy = marked.withColumn(
            "status",
            F.when(
                selected_flag,
                F.concat(F.lit("__INVALID_CATEGORY_"), F.lit(scenario or "synthetic")),
            ).otherwise(F.col("status")),
        )
    elif defect_type == "invalid_state":
        noisy = marked.withColumn(
            "status",
            F.when(
                selected_flag,
                F.concat(F.lit("__INVALID_STATE_"), F.lit(scenario or "synthetic")),
            ).otherwise(F.col("status")),
        )
    elif defect_type == "broken_foreign_key":
        noisy = marked.withColumn(
            "parent_id", F.when(selected_flag, F.lit(-1).cast("long")).otherwise(F.col("parent_id"))
        )
    elif defect_type == "drift":
        noisy = marked.withColumn(
            "numeric_value",
            F.when(selected_flag, F.col("numeric_value") + F.lit(1.0)).otherwise(F.col("numeric_value")),
        )
    elif defect_type == "out_of_range":
        noisy = marked.withColumn(
            "numeric_value",
            F.when(
                selected_flag, F.col("numeric_value") * F.lit(10.0) + F.lit(1.0)
            ).otherwise(F.col("numeric_value")),
        )
    elif defect_type == "near_duplicate":
        last_char = F.substring(F.col("email"), -1, 1)
        replacement = F.when(last_char == F.lit("_"), F.lit("-")).otherwise(F.lit("_"))
        noisy = marked.withColumn(
            "email",
            F.when(
                selected_flag,
                F.concat(F.substring(F.col("email"), 1, 999), replacement),
            ).otherwise(F.col("email")),
        )
    elif defect_type == "future_timestamp":
        noisy = marked.withColumn(
            "event_at",
            F.when(selected_flag, F.expr("event_at + INTERVAL 365 DAYS")).otherwise(F.col("event_at")),
        )
    elif defect_type in {"out_of_order_timestamp", "late_stream_event"}:
        days = 365 if defect_type == "out_of_order_timestamp" else 1
        noisy = marked.withColumn(
            "event_at",
            F.when(selected_flag, F.expr(f"event_at - INTERVAL {days} DAYS")).otherwise(F.col("event_at")),
        )
    elif defect_type == "omission":
        noisy = (
            marked.withColumn(
                "email", F.when(selected_flag, F.lit(None).cast("string")).otherwise(F.col("email"))
            ).withColumn(
                "omitted_columns",
                F.when(selected_flag, F.lit("email")).otherwise(F.lit(None).cast("string")),
            )
        )
    elif defect_type == "duplicate":
        from pyspark.sql import Window

        window = Window.orderBy(F.col("record_id"))
        previous_email = F.lag("email").over(window)
        last_email = F.last("email").over(window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))
        noisy = marked.withColumn(
            "email",
            F.when(selected_flag, F.coalesce(previous_email, last_email)).otherwise(F.col("email")),
        )
    elif defect_type == "duplicate_stream_event":
        duplicates = marked.where(selected_flag).drop("__noise_selected")
        noisy = clean.unionByName(duplicates)
    elif defect_type == "missing_stream_event":
        noisy = marked.where(~selected_flag).drop("__noise_selected")
    else:
        raise NoiseSparkError(f"defect type is not implemented: {defect_type}")

    noisy = noisy.drop("__noise_selected")
    ledger = selected_records.select(
        F.lit(run_id).alias("run_id"),
        F.col("record_id"),
        F.lit(defect_type).alias("defect_type"),
        F.lit(target_column).alias("target_column"),
        F.lit(scenario).alias("scenario"),
        F.sha2(F.concat_ws("|", F.lit(noise_id), F.lit(str(seed)), F.col("record_id")), 256).alias(
            "selection_fingerprint"
        ),
        F.lit(baseline_fingerprint).alias("baseline_fingerprint"),
    )
    clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(clean_name)
    noisy.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(noisy_name)
    ledger.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(ledger_name)
    ledger_count = ledger.count()
    noisy_count = noisy.count()
    output_fingerprint = fingerprint(
        {
            "baseline_fingerprint": baseline_fingerprint,
            "noise_id": noise_id,
            "defect_type": defect_type,
            "target_column": target_column,
            "scenario": scenario,
            "seed": seed,
            "ledger_count": ledger_count,
            "noisy_rows": noisy_count,
        }
    )
    manifest = spark.createDataFrame(
        [
            {
                "run_id": run_id,
                "noise_id": noise_id,
                "profile": normalized_profile.value,
                "defect_type": defect_type,
                "target_column": target_column,
                "scenario": scenario,
                "seed": seed,
                "requested_defects": target_defects,
                "applied_defects": ledger_count,
                "clean_rows": row_count,
                "noisy_rows": noisy_count,
                "baseline_fingerprint": baseline_fingerprint,
                "output_fingerprint": output_fingerprint,
                "status": "NOISY_AWAITING_VALIDATION",
                "clean_table": clean_name,
                "noisy_table": noisy_name,
                "truth_ledger_table": ledger_name,
            }
        ]
    )
    manifest.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(manifest_name)
    return {
        "run_id": run_id,
        "status": "NOISY_AWAITING_VALIDATION",
        "clean_rows": row_count,
        "noisy_rows": noisy_count,
        "requested_defects": target_defects,
        "applied_defects": ledger_count,
        "defect_type": defect_type,
        "target_column": target_column,
        "scenario": scenario,
        "clean_table": clean_name,
        "noisy_table": noisy_name,
        "truth_ledger_table": ledger_name,
        "manifest_table": manifest_name,
        "baseline_fingerprint": baseline_fingerprint,
        "output_fingerprint": output_fingerprint,
    }
