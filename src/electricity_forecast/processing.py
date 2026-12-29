"""Reading validation, conflict resolution and hourly aggregation shared with streaming."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from .config import Settings
from .contracts import HOURLY_KEY, READING_KEY, ReadingEvent
from .replay import DATASET, HistoryWindow, _energy_key, _history_implementation
from .storage import StorageError

HISTORY_SOURCE = f"{DATASET}_history"
UNCLASSIFIED_SOURCE = f"{DATASET}_history_unclassified"
HISTORY_ISSUES = {
    "BAD_ENCODING", "INVALID_CSV_RECORD", "INVALID_HOUSEHOLD", "INVALID_TIMESTAMP",
    "OFF_GRID_TIMESTAMP", "MISSING_ENERGY", "NONFINITE_ENERGY", "INVALID_ENERGY",
    "NEGATIVE_ENERGY", "ENERGY_OUT_OF_RANGE",
}
PARSED_SCHEMA = """
    run_id STRING, event_id STRING, source STRING, raw_payload STRING,
    source_file STRING, source_row_number LONG, customer_id STRING,
    interval_start TIMESTAMP_NTZ, reading_end TIMESTAMP_NTZ, power_kw DOUBLE,
    energy_key STRING, issues ARRAY<STRING>
"""


def _validated_reading(
    row: Any, customer: str, reading_end: datetime | None, energy: str | None, issues: list[str],
) -> tuple[ReadingEvent | None, str | None, list[str]]:
    if energy is None:
        return None, None, issues
    energy_key, energy_issue = _energy_key(energy)
    if energy_issue:
        issues.append(energy_issue)
    if issues:
        return None, None, issues

    reading = ReadingEvent(
        row.run_id, customer, reading_end - timedelta(minutes=30), reading_end,
        float(energy.strip()) * 2, row.source,
    )
    return reading, energy_key, []


def _reconcile_readings(parsed: Any, existing: Any, timestamp: Any) -> tuple[Any, Any]:
    from pyspark.sql import Window, functions as F

    valid = parsed.where(F.size("issues") == 0)
    values_by_slot = valid.groupBy(*READING_KEY).agg(
        (F.min("energy_key") != F.max("energy_key")).alias("mixed_values"),
    )
    if existing.groupBy(*READING_KEY).count().where(F.col("count") > 1).limit(1).count():
        raise StorageError("Silver contains duplicate historical reading keys")

    # Resolve the value that won a previous write from its original Bronze event.
    # Retain the exact decimal comparison even when two values round to the same double.
    original = valid.select(
        *READING_KEY, F.col("event_id").alias("source_event_id"), "energy_key",
        F.col("power_kw").alias("input_kw"), F.col("source").alias("input_source"),
    )
    retained = existing.join(original, [*READING_KEY, "source_event_id"], "left")
    if retained.where(
        F.col("energy_key").isNull() | ~F.col("power_kw").eqNullSafe(F.col("input_kw")) |
        ~F.col("source").eqNullSafe(F.col("input_source")),
    ).limit(1).count():
        raise StorageError("Saved Silver readings do not match their source in the pinned Bronze snapshot")

    candidates = (valid.join(values_by_slot, list(READING_KEY))
                  .join(retained.select(*READING_KEY, F.col("energy_key").alias("saved_energy")), list(READING_KEY), "left"))
    no_saved_reading = F.col("saved_energy").isNull()
    conflicting = candidates.where(
        (no_saved_reading & F.col("mixed_values")) |
        (~no_saved_reading & (F.col("energy_key") != F.col("saved_energy"))),
    )
    order = Window.partitionBy(*READING_KEY).orderBy("source_file", "source_row_number", "event_id")
    accepted = (candidates.where(no_saved_reading & ~F.col("mixed_values"))
                .withColumn("preference", F.row_number().over(order)).where(F.col("preference") == 1)
                .select("run_id", "customer_id", "interval_start", "reading_end", "power_kw", "source",
                        F.col("event_id").alias("source_event_id"), timestamp.alias("processed_at")))
    detail = F.to_json(F.struct("source_file", "source_row_number"))
    invalid = parsed.where(F.size("issues") > 0).select(
        "run_id", "event_id", "raw_payload", F.explode("issues").alias("reason_code"),
        detail.alias("reason_detail"), timestamp.alias("quarantined_at"),
    )
    conflict_rows = conflicting.select(
        "run_id", "event_id", "raw_payload", F.lit("CONFLICTING_READING").alias("reason_code"),
        detail.alias("reason_detail"), timestamp.alias("quarantined_at"),
    )
    return accepted, invalid.unionByName(conflict_rows)


def _aggregate_hours(
    spark: Any, readings: Any, run_id: str, customers: list[str], start_time: datetime, end_time: datetime,
    source_snapshot: int, timestamp: Any,
) -> Any:
    from pyspark.sql import functions as F

    hours = (end_time - start_time) // timedelta(hours=1)
    start = F.lit(start_time.isoformat()).cast("timestamp_ntz")
    grid = spark.range(hours).select((start + F.expr("id * INTERVAL 1 HOUR")).alias("hour_start"))
    cohort = spark.createDataFrame([(customer,) for customer in customers], "customer_id STRING")
    slots = (grid.crossJoin(cohort).withColumn("run_id", F.lit(run_id))
             .select(*HOURLY_KEY, F.explode(F.array(
                 F.expr("hour_start + INTERVAL 30 MINUTES"), F.expr("hour_start + INTERVAL 1 HOUR"),
             )).alias("reading_end")))
    aggregated = slots.join(readings.select(*READING_KEY, "power_kw"), list(READING_KEY), "left").groupBy(
        *HOURLY_KEY,
    ).agg(
        F.count("power_kw").cast("int").alias("sample_count"),
        F.sum(F.col("power_kw") / 2).alias("average"),
        F.array_sort(F.collect_list(F.when(F.col("power_kw").isNull(), F.col("reading_end")))).alias("missing_intervals"),
    )
    complete = F.col("sample_count") == 2
    return aggregated.select(
        "run_id", "customer_id", "hour_start", F.expr("hour_start + INTERVAL 1 HOUR").alias("hour_end"),
        F.when(complete, F.col("average")).alias("hourly_avg_kw"), "sample_count",
        F.when(complete, "COMPLETE").otherwise("WAITING_FOR_DATA").alias("status"),
        "missing_intervals", F.lit(source_snapshot).cast("long").alias("source_snapshot_id"),
        timestamp.alias("updated_at"),
    )


def _parse_reading(row: Any, *, window: HistoryWindow, customers: frozenset[str], source_dir: str):
    """Compatibility wrapper for historical row validation."""
    return _history_implementation()._parse_reading(row, window=window, customers=customers, source_dir=source_dir)


def process_history(spark: Any, settings: Settings, run_id: str, *, bronze_snapshot_id: int | None = None) -> dict[str, Any]:
    """Compatibility wrapper; the implementation lives in scripts/prepare_history.py."""
    return _history_implementation().process_history(spark, settings, run_id, bronze_snapshot_id=bronze_snapshot_id)
