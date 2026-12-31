"""Run-scoped Kafka ingestion for the London replay."""

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import PurePosixPath
import re
from typing import Any

from .config import Settings
from .metrics import start_run, track_job
from .processing import HISTORY_ISSUES, PARSED_SCHEMA, _aggregate_hours, _reconcile_readings, _validated_reading
from .replay import DATASET, HOUSEHOLD, HistoryWindow, _json_bytes, history_writer, parse_london_clock
from .storage import (StorageError, append_bronze, current_snapshot_id, merge_hourly, merge_quarantine,
                      merge_readings, postgres_connection, read_iceberg)

STREAM_SOURCE = f"{DATASET}_kafka"
RUN_HEADER = "run_id"
PHASES = {"replay": frozenset({"replay"}), "actual": frozenset({"actual"}),
          "both": frozenset({"replay", "actual"})}


@dataclass(frozen=True)
class StreamPlan:
    run_id: str
    history_run_id: str
    hourly_snapshot_id: int
    customers: tuple[str, ...]
    manifest_uri: str
    window: HistoryWindow
    phase: str
    history_cohort_size: int | None = None

    @property
    def source_dir(self) -> str:
        return self.manifest_uri.rsplit("/", 1)[0] + "/csv"

    @property
    def hour_bounds(self) -> tuple[datetime, datetime]:
        start = self.window.replay_end if self.phase == "actual" else self.window.demo_start
        end = self.window.replay_end if self.phase == "replay" else self.window.actual_end
        return start, end


def hdfs_json(spark: Any, uri: str) -> Any:
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    stream = fs.open(path)
    try:
        return json.loads(stream.readAllBytes())
    finally:
        stream.close()


def stream_plan(spark: Any, settings: Settings, run_id: str) -> StreamPlan:
    stream = settings["streaming"]
    history_run = stream.get("history_run_id")
    snapshot = stream.get("history_hourly_snapshot_id")
    cohort_hash = stream.get("history_cohort_sha256")
    phase = stream.get("phase", "replay")
    query_name = stream["query_name"]
    safe_component = r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}"
    if not re.fullmatch(safe_component, run_id) or not re.fullmatch(safe_component, query_name):
        raise StorageError("Streaming run_id and query name must be safe HDFS path components")
    if not isinstance(history_run, str) or not history_run or history_run == run_id:
        raise StorageError("Streaming requires a distinct history run")
    if not isinstance(snapshot, (str, int)) or not re.fullmatch(r"[1-9][0-9]{0,18}", str(snapshot)):
        raise StorageError("Streaming requires an explicit hour snapshot ID")
    snapshot = int(snapshot)
    if snapshot > 2**63 - 1 or not isinstance(cohort_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", cohort_hash):
        raise StorageError("Invalid hour snapshot ID or history cohort SHA-256")
    if not isinstance(phase, str) or phase not in PHASES:
        raise StorageError("streaming.phase must be replay, actual or both")

    with postgres_connection(settings) as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        record = connection.execute(
            "SELECT l.metrics FROM ops.job_runs p JOIN ops.job_runs l ON l.run_id = p.run_id "
            "AND l.metrics->>'bronze_snapshot_id' = p.metrics->>'bronze_snapshot_id' "
            "WHERE p.run_id = %s AND p.job_key = 'process_history' AND p.status = 'SUCCESS' "
            "AND p.metrics->>'hourly_snapshot_id' = %s AND l.job_key = 'load_history' AND l.status = 'SUCCESS' "
            "ORDER BY p.attempt DESC, l.attempt DESC LIMIT 1", (history_run, str(snapshot)),
        ).fetchone()
    if record is None:
        raise StorageError("No successful history job matches the streaming history snapshot")
    metrics = record[0]
    archive = f"{settings.hdfs_root}/source/{DATASET}/archives/"
    run_root = f"{settings.hdfs_root}/source/{DATASET}/runs/"
    manifest_uri, cohort_uri = metrics.get("manifest_uri"), metrics.get("cohort_uri")
    if (not isinstance(manifest_uri, str)
            or not re.fullmatch(re.escape(archive) + r"[0-9a-f]{64}/manifest\.json", manifest_uri)
            or not isinstance(cohort_uri, str)
            or not re.fullmatch(re.escape(run_root) + r"[0-9a-f]{64}\.cohort\.json", cohort_uri)):
        raise StorageError("Invalid history manifest or cohort URI")
    cohort = hdfs_json(spark, cohort_uri)
    ids = cohort.get("customer_ids")
    if (cohort.get("run_id") != history_run or cohort.get("manifest_uri") != manifest_uri
            or not isinstance(ids, list) or not ids
            or any(not isinstance(cid, str) or not HOUSEHOLD.fullmatch(cid) for cid in ids)
            or len(set(ids)) != len(ids) or ids != metrics.get("customer_ids")
            or hashlib.sha256(_json_bytes(sorted(ids))).hexdigest() != cohort_hash):
        raise StorageError("History cohort metadata or SHA-256 does not match")
    window = HistoryWindow.from_settings(settings)
    if (cohort.get("window", {}).get("demo_start") != window.demo_start.isoformat()
            or cohort.get("window", {}).get("start") != window.start.isoformat()):
        raise StorageError("Streaming and historical runs must share the cutoff and history start")
    requested = settings["source"]["customer_ids"]
    count = settings["source"]["customer_count"]
    if count > len(ids) or (requested and not set(requested).issubset(ids)):
        raise StorageError("Streaming cohort must come from the verified history cohort")
    return StreamPlan(run_id, history_run, snapshot, tuple(sorted(requested) if requested else sorted(ids)[:count]),
                      manifest_uri, window, phase, len(ids))


def _parse_stream(row: Any, plan: StreamPlan) -> tuple:
    issues = []
    customer, clock, energy = "", None, None
    try:
        payload = json.loads(row.raw_payload, parse_float=str, parse_constant=str)
    except (ValueError, TypeError):
        payload = None
    if not isinstance(payload, dict) or type(payload.get("schema_version")) is not int or payload["schema_version"] != 1:
        issues.append("INVALID_STREAM_PAYLOAD")
    elif payload.get("run_id") != plan.run_id:
        issues.append("RUN_ID_MISMATCH")
    else:
        customer = payload.get("customer_id")
        if not isinstance(customer, str) or not HOUSEHOLD.fullmatch(customer):
            issues.append("INVALID_HOUSEHOLD")
        elif customer not in plan.customers:
            issues.append("OUTSIDE_STREAM_COHORT")
        raw_clock = payload.get("reading_end")
        if isinstance(raw_clock, str) and raw_clock[10:11] == "T":
            clock, fraction = parse_london_clock(raw_clock.replace("T", " ", 1))
        if clock is None:
            issues.append("INVALID_TIMESTAMP")
        elif fraction or clock.second or clock.minute % 30:
            issues.append("OFF_GRID_TIMESTAMP")
        else:
            phase = plan.window.scope(clock, after_second=False)
            if phase not in PHASES[plan.phase] or phase != payload.get("phase"):
                issues.append("OUTSIDE_STREAM_WINDOW")
        path = payload.get("source_file")
        line = payload.get("source_row")
        if (not isinstance(path, str) or path.rpartition("/")[0] != plan.source_dir
                or not re.fullmatch(r"LCL-June2015v2_[0-9]+\.csv", PurePosixPath(path).name)
                or type(line) is not int or not 2 <= line <= 2**63 - 1):
            issues.append("INVALID_SOURCE_PROVENANCE")
        flags = payload.get("issues", [])
        if not isinstance(flags, list) or any(not isinstance(flag, str) or flag not in HISTORY_ISSUES for flag in flags):
            issues.append("INVALID_STREAM_PAYLOAD")
        else:
            issues.extend(flags)
        value = payload.get("energy_kwh")
        if isinstance(value, str) or type(value) is int:
            energy = str(value)
        elif value is not None:
            issues.append("INVALID_ENERGY")
        elif not any(flag.endswith("ENERGY") or flag == "ENERGY_OUT_OF_RANGE" for flag in issues):
            energy = ""
    reading, energy_key, issues = _validated_reading(row, customer, clock, energy, sorted(set(issues)))
    values = (None, None, None, None) if reading is None else (
        reading.customer_id, reading.interval_start, reading.reading_end, reading.power_kw,
    )
    return (row.run_id, row.event_id, row.source, row.raw_payload, row.source_file, row.source_row_number,
            *values, energy_key, sorted(set(issues)))


def _kafka_bronze(batch: Any, run_id: str) -> Any:
    from pyspark.sql import functions as F

    headers = F.filter("headers", lambda h: h["key"] == RUN_HEADER)
    owned = batch.where((F.size(headers) == 1) & (F.get(headers, 0)["value"].cast("string") == run_id))
    payload = F.coalesce(F.col("value").cast("string"), F.lit(""))
    return (owned.withColumn("raw_payload", payload)
            .select(
                F.sha2(F.concat_ws(":", "topic", "partition", "offset"), 256).alias("event_id"),
                F.lit(run_id).alias("run_id"), F.lit(STREAM_SOURCE).alias("source"), "raw_payload",
                F.current_timestamp().cast("timestamp_ntz").alias("received_at"),
                F.expr("try_cast(get_json_object(raw_payload, '$.emitted_at') as timestamp_ntz)")
                .alias("producer_sent_at"),
                F.col("topic").alias("kafka_topic"), F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                F.get_json_object("raw_payload", "$.source_file").alias("source_file"),
                F.expr("try_cast(get_json_object(raw_payload, '$.source_row') as bigint)").alias("source_row_number"),
            ))


def _replay_silver(
    spark: Any, settings: Settings, plan: StreamPlan, bronze_snapshot: int,
) -> dict[str, Any]:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    bronze = read_iceberg(spark, settings.table("bronze"), bronze_snapshot).where(
        (F.col("run_id") == plan.run_id) & (F.col("source") == STREAM_SOURCE),
    )
    parsed = spark.createDataFrame(bronze.rdd.map(lambda row: _parse_stream(row, plan)), PARSED_SCHEMA)
    parsed.persist(StorageLevel.DISK_ONLY)
    timestamp = F.lit(datetime.now(timezone.utc).replace(tzinfo=None).isoformat()).cast("timestamp_ntz")
    readings_table = settings.table("readings")
    scope = F.col("run_id") == plan.run_id
    try:
        accepted, rejected = _reconcile_readings(parsed, read_iceberg(spark, readings_table).where(scope), timestamp)
        accepted.persist(StorageLevel.DISK_ONLY)
        provenance = bronze.select("run_id", "event_id", "kafka_topic", "kafka_partition", "kafka_offset",
                                  "source_file", "source_row_number")
        quarantine = (rejected.join(provenance, ["run_id", "event_id"])
                      .withColumn("reason_detail", F.to_json(F.struct(
                          "kafka_topic", "kafka_partition", "kafka_offset", "source_file", "source_row_number",
                      )))
                      .select(*rejected.columns).persist(StorageLevel.DISK_ONLY))
        try:
            new_rows, rejected_rows = accepted.count(), quarantine.count()
            quarantine_snapshot = (merge_quarantine(spark, settings, quarantine) if rejected_rows
                                   else current_snapshot_id(spark, settings.table("quarantine")))
            readings_snapshot = (merge_readings(spark, settings, accepted) if new_rows
                                 else current_snapshot_id(spark, readings_table))
        finally:
            accepted.unpersist()
            quarantine.unpersist()

        start, end = plan.hour_bounds
        hourly = _aggregate_hours(spark, read_iceberg(spark, readings_table, readings_snapshot).where(scope),
                                  plan.run_id, list(plan.customers), start, end,
                                  readings_snapshot or bronze_snapshot, timestamp)
        hourly.persist(StorageLevel.DISK_ONLY)
        try:
            counts = {row.status: row["count"] for row in hourly.groupBy("status").count().collect()}
            hourly_snapshot = merge_hourly(spark, settings, hourly)
        finally:
            hourly.unpersist()
        return {
            "new_reading_rows": new_rows, "quarantine_rows": rejected_rows,
            "complete_hours": counts.get("COMPLETE", 0), "waiting_hours": counts.get("WAITING_FOR_DATA", 0),
            "bronze_snapshot_id": str(bronze_snapshot),
            "readings_snapshot_id": str(readings_snapshot) if readings_snapshot else None,
            "quarantine_snapshot_id": str(quarantine_snapshot) if quarantine_snapshot else None,
            "hourly_snapshot_id": str(hourly_snapshot) if hourly_snapshot else None,
        }
    finally:
        parsed.unpersist()


def ingest(spark: Any, settings: Settings, run_id: str, *, trigger: str = "available-now") -> dict[str, Any]:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    plan = stream_plan(spark, settings, run_id)
    stream, kafka = settings["streaming"], settings["kafka"]
    checkpoint = f"{settings.hdfs_root}/checkpoints/{run_id}/{stream['query_name']}"
    start_run(settings, run_id, run_type=stream.get("run_type", "DEMO"))
    with history_writer(settings), track_job(
        settings, run_id, "stream_ingest",
        source_snapshots={settings.table("hourly"): str(plan.hourly_snapshot_id)},
    ) as job:
        metrics = {"run_id": run_id, "history_run_id": plan.history_run_id, "checkpoint": checkpoint,
                   "phase": plan.phase, "batches": 0, "kafka_offsets": {}, "new_reading_rows": 0}
        job.update(input_rows=0, output_rows=0, metrics=metrics)

        def write_batch(batch: Any, batch_id: int) -> None:
            batch.persist(StorageLevel.DISK_ONLY)
            try:
                offsets = batch.groupBy("topic", "partition").agg(
                    F.min("offset").alias("first"), F.max("offset").alias("last"),
                ).collect()
                bronze = _kafka_bronze(batch, run_id)
                owned_rows = bronze.count()
                if owned_rows:
                    # Spark registers temporary MERGE views in the micro-batch session.
                    batch_spark = batch.sparkSession
                    bronze_snapshot = append_bronze(batch_spark, settings, bronze)
                    result = _replay_silver(batch_spark, settings, plan, bronze_snapshot)
                    result["new_reading_rows"] += metrics["new_reading_rows"]
                    metrics.update(result)
                    job["input_rows"] += owned_rows
                    job["output_rows"] = result["complete_hours"] + result["waiting_hours"]
                for row in offsets:
                    partitions = metrics["kafka_offsets"].setdefault(row.topic, {})
                    span = partitions.setdefault(str(row.partition), {"first": str(row.first)})
                    span["end_exclusive"] = str(row.last + 1)
                if offsets:
                    metrics["batches"] += 1
                    metrics["last_batch_id"] = str(batch_id)
            finally:
                batch.unpersist()

        reader = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", settings.required_env(kafka["bootstrap_servers_env"]))
                  .option("subscribe", kafka["topic"]).option("includeHeaders", "true")
                  .option("startingOffsets", stream["starting_offsets"])
                  .option("maxOffsetsPerTrigger", stream["max_offsets_per_trigger"])
                  .option("failOnDataLoss", str(stream["fail_on_data_loss"]).lower()))
        writer = (reader.load().writeStream.queryName(stream["query_name"])
                  .option("checkpointLocation", checkpoint).foreachBatch(write_batch))
        writer = (writer.trigger(availableNow=True) if trigger == "available-now"
                  else writer.trigger(processingTime=f"{stream['trigger_seconds']} seconds"))
        query = writer.start()
        try:
            query.awaitTermination()
        finally:
            if query.isActive:
                query.stop()
        execution = settings["demo"].get("execution_id", "")
        if (not metrics.get("hourly_snapshot_id") and execution.endswith("-step14")
                and run_id.startswith(execution + "-")):
            # An interruption after the last commit can leave a drained checkpoint without a published job result.
            hourly_table = settings.table("hourly")
            snapshot = current_snapshot_id(spark, hourly_table)
            if snapshot is not None:
                counts = {row.status: row["count"] for row in read_iceberg(spark, hourly_table, snapshot)
                          .where(F.col("run_id") == run_id).groupBy("status").count().collect()}
                if counts:
                    metrics.update(hourly_snapshot_id=str(snapshot), complete_hours=counts.get("COMPLETE", 0),
                                   waiting_hours=counts.get("WAITING_FOR_DATA", 0))
                    job["output_rows"] = sum(counts.values())
        return dict(metrics)
