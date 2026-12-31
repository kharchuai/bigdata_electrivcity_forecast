"""Validate historical Bronze events and materialize Silver readings and hourly power."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from functools import partial
import json
import re
from typing import Any

from .config import Settings
from .contracts import HOURLY_KEY, READING_KEY, ReadingEvent
from .metrics import track_job
from .replay import DATASET, HOUSEHOLD, HistoryWindow, _energy_key, history_writer, parse_london_clock
from .storage import StorageError, current_snapshot_id, merge_hourly, merge_quarantine, merge_readings, read_iceberg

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


def _parse_reading(
    row: Any, *, window: HistoryWindow, customers: frozenset[str], source_dir: str,
) -> tuple[ReadingEvent | None, str | None, list[str]]:
    if row.source not in (HISTORY_SOURCE, UNCLASSIFIED_SOURCE):
        return None, None, ["INVALID_HISTORY_SOURCE"]
    if not re.fullmatch(r"[0-9a-f]{64}", row.event_id):
        return None, None, ["INVALID_EVENT_ID"]
    parent, _, name = (row.source_file or "").rpartition("/")
    if (parent != source_dir or not re.fullmatch(r"LCL-June2015v2_[0-9]+\.csv", name)
            or row.source_row_number is None or row.source_row_number < 2 or row.kafka_topic is not None):
        return None, None, ["INVALID_SOURCE_PROVENANCE"]
    try:
        payload = json.loads(row.raw_payload)
    except (ValueError, TypeError):
        return None, None, ["INVALID_BRONZE_PAYLOAD"]
    scope = "history" if row.source == HISTORY_SOURCE else "unclassified"
    if (not isinstance(payload, dict) or type(payload.get("version")) is not int or payload["version"] != 1
            or payload.get("scope") != scope or not isinstance(payload.get("raw_line"), str)
            or payload.get("energy_unit") != "kWh" or type(payload.get("sample_minutes")) is not int
            or payload["sample_minutes"] != 30):
        return None, None, ["INVALID_BRONZE_PAYLOAD"]
    fields = payload.get("csv_fields")
    issues = payload.get("issues")
    if (not isinstance(fields, list) or not all(isinstance(value, str) for value in fields)
            or not isinstance(issues, list)
            or any(not isinstance(issue, str) or issue not in HISTORY_ISSUES for issue in issues)):
        return None, None, ["INVALID_BRONZE_PAYLOAD"]
    if issues:
        return None, None, sorted(set(issues))
    if scope != "history" or len(fields) != 4:
        return None, None, ["INVALID_BRONZE_PAYLOAD"]

    customer = fields[0].strip()
    if not HOUSEHOLD.fullmatch(customer):
        issues.append("INVALID_HOUSEHOLD")
    elif customer not in customers:
        issues.append("OUTSIDE_HISTORY_COHORT")
    reading_end, fraction = parse_london_clock(fields[2])
    if reading_end is None:
        issues.append("INVALID_TIMESTAMP")
    elif fraction or reading_end.second or reading_end.minute % 30:
        issues.append("OFF_GRID_TIMESTAMP")
    elif window.scope(reading_end, after_second=False) != "history":
        issues.append("OUTSIDE_HISTORY_WINDOW")
    return _validated_reading(row, customer, reading_end, fields[3], issues)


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


def _normalize(row: Any, **options: Any) -> tuple:
    reading, energy_key, issues = _parse_reading(row, **options)
    values = (None, None, None, None) if reading is None else (
        reading.customer_id, reading.interval_start, reading.reading_end, reading.power_kw,
    )
    return (row.run_id, row.event_id, row.source, row.raw_payload, row.source_file, row.source_row_number,
            *values, energy_key, issues)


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


def _build_hourly(
    spark: Any, readings: Any, run_id: str, customers: list[str], window: HistoryWindow,
    source_snapshot: int, timestamp: Any,
) -> Any:
    return _aggregate_hours(spark, readings, run_id, customers, window.start, window.demo_start,
                            source_snapshot, timestamp)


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


def _history_job(connection: Any, settings: Settings, run_id: str, requested: int | None) -> tuple[int, list[str], str, int]:
    run = connection.execute("SELECT config, status FROM ops.runs WHERE run_id = %s", (run_id,)).fetchone()
    if run is None or run[1] != "RUNNING" or run[0] != settings.data:
        raise StorageError("process-history requires an active run with the original load-history configuration")
    job = connection.execute(
        "SELECT metrics FROM ops.job_runs WHERE run_id = %s AND job_key = 'load_history' "
        "AND status = 'SUCCESS' ORDER BY attempt DESC LIMIT 1", (run_id,),
    ).fetchone()
    if job is None:
        raise StorageError("process-history requires a successful load-history job")
    metrics = job[0]
    snapshot = metrics.get("bronze_snapshot_id")
    customers = metrics.get("customer_ids")
    manifest = metrics.get("manifest_uri")
    rows = metrics.get("bronze_rows")
    window = {key: value.isoformat() for key, value in asdict(HistoryWindow.from_settings(settings)).items()}
    archive = f"{settings.hdfs_root}/source/{DATASET}/archives/"
    if (metrics.get("run_id") != run_id or metrics.get("bronze_table") != settings.table("bronze")
            or metrics.get("window") != window or type(snapshot) is not int or snapshot <= 0
            or not isinstance(customers, list) or len(customers) != settings["source"]["customer_count"]
            or any(not isinstance(value, str) or not HOUSEHOLD.fullmatch(value) for value in customers)
            or len(set(customers)) != len(customers)
            or not isinstance(manifest, str) or not re.fullmatch(re.escape(archive) + r"[0-9a-f]{64}/manifest\.json", manifest)
            or type(rows) is not int or rows <= 0):
        raise StorageError("load-history metadata is incomplete or inconsistent with this run")
    if requested is not None and requested != snapshot:
        raise StorageError("Bronze snapshot does not match the latest successful load-history attempt")
    return snapshot, customers, manifest, rows


def process_history(spark: Any, settings: Settings, run_id: str, *, bronze_snapshot_id: int | None = None) -> dict[str, Any]:
    """Process the pinned batch for a run through the existing idempotent Silver merges."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    bronze_table = settings.table("bronze")
    readings_table = settings.table("readings")
    window = HistoryWindow.from_settings(settings)
    timestamp = F.lit(datetime.now(timezone.utc).replace(tzinfo=None).isoformat()).cast("timestamp_ntz")

    with history_writer(settings) as connection:
        snapshot, customers, manifest, input_rows = _history_job(connection, settings, run_id, bronze_snapshot_id)
        with track_job(settings, run_id, "process_history", source_snapshots={bronze_table: snapshot}) as job:
            bronze = read_iceberg(spark, bronze_table, snapshot).where(
                (F.col("run_id") == run_id) & (F.col("kafka_topic").isNull() |
                                              F.col("source").isin(HISTORY_SOURCE, UNCLASSIFIED_SOURCE)),
            )
            normalize = partial(_normalize, window=window, customers=frozenset(customers),
                                source_dir=manifest.rsplit("/", 1)[0] + "/csv")
            parsed = spark.createDataFrame(bronze.rdd.map(normalize), PARSED_SCHEMA).persist(StorageLevel.DISK_ONLY)
            try:
                if parsed.count() != input_rows:
                    raise StorageError("Pinned Bronze row count differs from load-history metadata")
                scope = ((F.col("run_id") == run_id) & F.col("customer_id").isin(customers)
                         & (F.col("reading_end") > F.lit(window.start.isoformat()).cast("timestamp_ntz"))
                         & (F.col("reading_end") <= F.lit(window.demo_start.isoformat()).cast("timestamp_ntz")))
                existing = read_iceberg(spark, readings_table).where(scope)
                accepted, quarantined = _reconcile_readings(parsed, existing, timestamp)
                accepted.persist(StorageLevel.DISK_ONLY)
                quarantined.persist(StorageLevel.DISK_ONLY)
                try:
                    reading_rows = accepted.count()
                    quarantine_rows = quarantined.count()
                    quarantine_snapshot = (merge_quarantine(spark, settings, quarantined) if quarantine_rows
                                           else current_snapshot_id(spark, settings.table("quarantine")))
                    readings_snapshot = (merge_readings(spark, settings, accepted) if reading_rows
                                         else current_snapshot_id(spark, readings_table))
                finally:
                    accepted.unpersist()
                    quarantined.unpersist()

                saved_readings = read_iceberg(spark, readings_table, readings_snapshot).where(scope)
                # An empty Silver table has no snapshot; the Bronze input defines the zero-sample hours.
                hourly_source_table = readings_table if readings_snapshot is not None else bronze_table
                hourly_source_snapshot = readings_snapshot if readings_snapshot is not None else snapshot
                hourly = _build_hourly(spark, saved_readings, run_id, customers, window, hourly_source_snapshot, timestamp)
                hourly.persist(StorageLevel.DISK_ONLY)
                try:
                    counts = {row.status: row["count"] for row in hourly.groupBy("status").count().collect()}
                    hourly_snapshot = merge_hourly(spark, settings, hourly)
                finally:
                    hourly.unpersist()

                result = {
                    "run_id": run_id, "bronze_snapshot_id": snapshot, "bronze_rows": input_rows,
                    "new_reading_rows": reading_rows, "quarantine_rows": quarantine_rows,
                    "complete_hours": counts.get("COMPLETE", 0), "waiting_hours": counts.get("WAITING_FOR_DATA", 0),
                    "readings_snapshot_id": readings_snapshot, "quarantine_snapshot_id": quarantine_snapshot,
                    "hourly_snapshot_id": hourly_snapshot, "hourly_source_table": hourly_source_table,
                    "hourly_source_snapshot_id": hourly_source_snapshot,
                }
                job.update(input_rows=input_rows, output_rows=sum(counts.values()), metrics=dict(result))
                return result
            finally:
                parsed.unpersist()
