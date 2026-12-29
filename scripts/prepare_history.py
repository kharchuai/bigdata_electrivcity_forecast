"""Batch CSV -> Bronze -> Silver, using existing tables and shared pipeline primitives.

Defaults: configs/local.yaml, Docker runner from compose.yaml.
Example: python scripts/prepare_history.py --source data/demo --run-id history-001
Use --start/--end to limit reading-end timestamps, or --no-docker to run natively.
Requires the project's src package; creates no tables and trains no model.
"""
from __future__ import annotations

import argparse
import csv
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from functools import partial
import hashlib
import json
import logging
from pathlib import Path
import re
import subprocess
import sys
from typing import Any
from uuid import uuid4

SCRIPT_ROOT = Path(__file__).resolve().parent
DEFAULT_ROOT = SCRIPT_ROOT.parent if SCRIPT_ROOT.name == "scripts" else SCRIPT_ROOT
sys.path.insert(0, str(DEFAULT_ROOT / "src"))

from electricity_forecast.config import ConfigError, Settings, load_config
# Dùng chung với streaming: cấu hình, tracking và các phép ghi Iceberg.
from electricity_forecast.metrics import safe_error, start_run, finish_run, track_job
from electricity_forecast.contracts import ReadingEvent
from electricity_forecast.processing import (
    HISTORY_SOURCE, UNCLASSIFIED_SOURCE, HISTORY_ISSUES, PARSED_SCHEMA,
    _aggregate_hours, _reconcile_readings, _validated_reading,
)
from electricity_forecast.replay import (
    DATASET, HEADER, HOUSEHOLD, SCANNED_SCHEMA, HistoryWindow, SourceFile,
    _json_bytes, _scan_file, history_writer, parse_london_clock, source_manifest,
)
from electricity_forecast.storage import (
    StorageError, append_bronze, create_spark, current_snapshot_id,
    merge_hourly, merge_quarantine, merge_readings, postgres_connection, read_iceberg,
)

LOG = logging.getLogger(__name__)


# History: CSV → Bronze (phần này không được streaming sử dụng).


# Đếm độ phủ theo khách hàng; chỉ dùng khi chuẩn bị history cho demo.
def _coverage(frame: Any, window: HistoryWindow) -> list[dict[str, Any]]:
    from pyspark.sql import functions as F

    households = (frame.where(F.col("scope") == "file")
                  .select(F.explode("households").alias("customer_id")).distinct())
    slots = (frame.where(F.col("scope").isin("history", "replay", "actual") & (F.size("issues") == 0))
             .groupBy("customer_id", "reading_end", "scope")
             .agg((F.min("energy_key") == F.max("energy_key")).alias("valid")))
    expected = window.expected_counts()
    counts = slots.groupBy("customer_id").agg(
        *(F.count_if((F.col("scope") == scope) & F.col("valid")).alias(scope) for scope in expected),
        F.count_if(~F.col("valid")).alias("conflicting_slots"),
    )
    return [
        {
            "customer_id": row.customer_id,
            "valid_slots": {scope: row[scope] for scope in expected},
            "missing_slots": {scope: count - row[scope] for scope, count in expected.items()},
            "conflicting_slots": row.conflicting_slots,
        }
        for row in households.join(counts, "customer_id", "left").fillna(0)
        .orderBy("customer_id").toLocalIterator()
    ]


# Chọn khách hàng đủ lịch sử cho demo; batch cho phép thiếu dữ liệu sẽ bỏ qua bước này.
def _select_customers(
    coverage: list[dict[str, Any]], requested: list[str], count: int,
) -> list[str]:
    eligible = sorted(row["customer_id"] for row in coverage if row["missing_slots"]["history"] == 0)
    if requested:
        missing = sorted(set(requested) - set(eligible))
        if missing:
            raise StorageError(f"Requested households with insufficient historical coverage: {', '.join(missing)}")
        return sorted(requested)
    if len(eligible) < count:
        raise StorageError(f"Only {len(eligible)} households have complete historical coverage; need {count}")
    return eligible[:count]


# Lưu nguyên bản CSV và manifest bất biến trên HDFS để kiểm tra nguồn dữ liệu.
class _HistoryArchive:
    """Publish immutable archive directories and plans using HDFS no-overwrite rename."""

    def __init__(self, spark: Any, root: str):
        context = spark.sparkContext
        jvm = spark._jvm
        self.root = root + "/source/" + DATASET
        self.path = jvm.org.apache.hadoop.fs.Path
        base = self.path(self.root)
        conf = context._jsc.hadoopConfiguration()
        self.fs = base.getFileSystem(conf)
        self.context = jvm.org.apache.hadoop.fs.FileContext.getFileContext(self.fs.getUri(), conf)
        rename = jvm.org.apache.hadoop.fs.Options.Rename
        self.rename_options = context._gateway.new_array(rename, 1)
        self.rename_options[0] = rename.NONE
        self.digest = jvm.org.apache.commons.codec.digest.DigestUtils

    def _write(self, path: str, payload: bytes) -> None:
        stream = self.fs.create(self.path(path), False)
        try:
            stream.write(bytearray(payload))
        finally:
            stream.close()

    def _verify(self, path: str, size: int, digest: str) -> None:
        location = self.path(path)
        if self.fs.getFileStatus(location).getLen() != size:
            raise StorageError(f"Archive size mismatch: {path}")
        stream = self.fs.open(location)
        try:
            if self.digest.sha256Hex(stream) != digest:
                raise StorageError(f"Archive SHA-256 mismatch: {path}")
        finally:
            stream.close()

    def archive(self, directory: Path, files: list[SourceFile]) -> str:
        manifest = _json_bytes({"dataset": DATASET, "files": [asdict(file) for file in files], "version": 1})
        manifest_sha = hashlib.sha256(manifest).hexdigest()
        final = f"{self.root}/archives/{manifest_sha}"
        if self.fs.exists(self.path(final)):
            self._verify(f"{final}/manifest.json", len(manifest), manifest_sha)
            for file in files:
                self._verify(f"{final}/csv/{file.name}", file.size, file.sha256)
            return final

        staging = final + ".partial-" + uuid4().hex
        self.fs.mkdirs(self.path(f"{staging}/csv"))
        try:
            for file in files:
                dest = f"{staging}/csv/{file.name}"
                # Hadoop Path encodes the literal local path, including spaces.
                self.fs.copyFromLocalFile(False, False, self.path(str(directory / file.name)), self.path(dest))
                self._verify(dest, file.size, file.sha256)
            self._write(f"{staging}/manifest.json", manifest)
            self._verify(f"{staging}/manifest.json", len(manifest), manifest_sha)
            self.context.rename(self.path(staging), self.path(final), self.rename_options)
        finally:
            if self.fs.exists(self.path(staging)):
                self.fs.delete(self.path(staging), True)
        return final

    def publish_plan(self, run_id: str, name: str, plan: dict[str, Any]) -> str:
        payload = _json_bytes(plan)
        parent = f"{self.root}/runs"
        self.fs.mkdirs(self.path(parent))
        key = hashlib.sha256(run_id.encode()).hexdigest()
        final = f"{parent}/{key}.{name}.json"
        if self.fs.exists(self.path(final)):
            self._verify(final, len(payload), hashlib.sha256(payload).hexdigest())
            return final
        staging = final + ".partial-" + uuid4().hex
        try:
            self._write(staging, payload)
            self.context.rename(self.path(staging), self.path(final), self.rename_options)
        finally:
            if self.fs.exists(self.path(staging)):
                self.fs.delete(self.path(staging), False)
        return final


# Đóng gói dòng CSV thành schema Bronze, giữ nguyên payload và vị trí dòng nguồn.
def _bronze_events(frame: Any, run_id: str, archived: str, customers: list[str]) -> Any:
    from pyspark.sql import functions as F

    history = (F.col("scope") == "history") & F.col("customer_id").isin(customers)
    unclassified = (F.col("scope") == "unclassified") & (F.col("customer_id").isNull()
                                                         | F.col("customer_id").isin(customers))
    payload = F.struct(
        F.lit(1).alias("version"), F.col("scope"), F.col("raw_line"),
        F.col("fields").alias("csv_fields"), F.col("issues"),
        F.lit("kWh").alias("energy_unit"), F.lit(30).alias("sample_minutes"),
    )
    return frame.where(history | unclassified).select(
        F.sha2(F.to_json(F.struct(F.lit(DATASET).alias("dataset"), "file_name", "file_sha256", "row_number")), 256)
        .alias("event_id"),
        F.lit(run_id).alias("run_id"),
        F.when(history, f"{DATASET}_history").otherwise(f"{DATASET}_history_unclassified").alias("source"),
        F.to_json(payload).alias("raw_payload"),
        F.lit(datetime.now(timezone.utc).replace(tzinfo=None).isoformat()).cast("timestamp_ntz").alias("received_at"),
        F.lit(None).cast("timestamp_ntz").alias("producer_sent_at"),
        F.lit(None).cast("string").alias("kafka_topic"),
        F.lit(None).cast("int").alias("kafka_partition"),
        F.lit(None).cast("long").alias("kafka_offset"),
        F.concat(F.lit(archived + "/csv/"), "file_name").alias("source_file"),
        F.col("row_number").alias("source_row_number"),
    )


# CSV → archive HDFS → Bronze; trả snapshot và metadata để xử lý Silver.
def load_history(
    spark: Any, settings: Settings, run_id: str, *, run_type: str = "DEMO",
    allow_incomplete_cohort: bool = False,
) -> dict[str, Any]:
    """Archive CSVs and merge history into Bronze; bulk callers may retain gaps."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    source = settings["source"]
    window = HistoryWindow.from_settings(settings)
    directory = settings.path(source["path"])
    archive = _HistoryArchive(spark, settings.hdfs_root)
    with history_writer(settings):
        start_run(settings, run_id, run_type=run_type)
        with track_job(settings, run_id, "load_history") as job:
            files = source_manifest(directory, source["file_glob"])
            archived = archive.archive(directory, files)
            manifest_uri = archived + "/manifest.json"
            bronze = settings.table("bronze")
            binding = {"run_id": run_id, "bronze_table": bronze, "manifest_uri": manifest_uri,
                       "window": {key: value.isoformat() for key, value in asdict(window).items()}}
            archive.publish_plan(run_id, "source", binding)
            scanner = partial(_scan_file, directory=str(directory), window=window,
                              customers=frozenset(source["customer_ids"]) if allow_incomplete_cohort and source["customer_ids"] else None)
            rows = spark.sparkContext.parallelize(files, len(files)).flatMap(scanner)
            frame = spark.createDataFrame(rows, SCANNED_SCHEMA).persist(StorageLevel.DISK_ONLY)
            try:
                coverage = [] if allow_incomplete_cohort else _coverage(frame, window)
                coverage_uri = archive.publish_plan(run_id, "coverage", {
                    **binding, "policy": "bulk_allow_gaps" if allow_incomplete_cohort else "complete_demo_history_replay_actual", "expected_slots": window.expected_counts(),
                    "households": coverage,
                })
                try:
                    if allow_incomplete_cohort:
                        customers = source["customer_ids"] or [row.customer_id for row in
                            frame.where(F.col("scope").isin("history", "unclassified") & F.col("customer_id").isNotNull())
                            .select("customer_id").distinct().orderBy("customer_id").toLocalIterator()]
                        if not customers:
                            raise StorageError("No households found inside the batch window")
                    else:
                        customers = _select_customers(coverage, source["customer_ids"], source["customer_count"])
                except StorageError as exc:
                    raise StorageError(f"{exc}. Coverage report: {coverage_uri}") from exc
                plan_uri = archive.publish_plan(run_id, "cohort", {**binding, "customer_ids": customers,
                                                                  "coverage_uri": coverage_uri})
                scanned = frame.where(F.col("scope") == "file").agg(F.sum("scanned_rows")).first()[0]
                events = _bronze_events(frame, run_id, archived, customers)
                counts = {row.source: row["count"] for row in events.groupBy("source").count().toLocalIterator()}
                snapshot = append_bronze(spark, settings, events)
                result = {**binding, "file_count": len(files), "source_bytes": sum(file.size for file in files),
                          "coverage_uri": coverage_uri, "cohort_uri": plan_uri, "customer_ids": customers,
                          "scanned_rows": scanned, "bronze_rows": sum(counts.values()),
                          "bronze_history_rows": counts.get(f"{DATASET}_history", 0),
                          "bronze_unclassified_rows": counts.get(f"{DATASET}_history_unclassified", 0),
                          "bronze_snapshot_id": snapshot}
                job.update(input_rows=scanned, output_rows=result["bronze_rows"], metrics=dict(result))
                # Leave the run active for the subsequent processing and demo jobs.
                return result
            finally:
                frame.unpersist()


# History: Bronze → Silver (các phép kiểm tra/tổng hợp dùng chung vẫn được import).


# Kiểm tra payload, provenance, khách hàng và timestamp của riêng dòng history.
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


# Chuyển kết quả kiểm tra một dòng history thành tuple theo PARSED_SCHEMA.
def _normalize(row: Any, **options: Any) -> tuple:
    reading, energy_key, issues = _parse_reading(row, **options)
    values = (None, None, None, None) if reading is None else (
        reading.customer_id, reading.interval_start, reading.reading_end, reading.power_kw,
    )
    return (row.run_id, row.event_id, row.source, row.raw_payload, row.source_file, row.source_row_number,
            *values, energy_key, issues)


# Áp dụng hàm tổng hợp giờ dùng chung vào đúng khoảng thời gian history.
def _build_hourly(
    spark: Any, readings: Any, run_id: str, customers: list[str], window: HistoryWindow,
    source_snapshot: int, timestamp: Any,
) -> Any:
    return _aggregate_hours(spark, readings, run_id, customers, window.start, window.demo_start,
                            source_snapshot, timestamp)


# Đọc metadata job nạp history và xác nhận snapshot/cohort/cấu hình khớp nhau.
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
            or not isinstance(customers, list) or ("batch" not in settings.data and len(customers) != settings["source"]["customer_count"])
            or any(not isinstance(value, str) or not HOUSEHOLD.fullmatch(value) for value in customers)
            or len(set(customers)) != len(customers)
            or not isinstance(manifest, str) or not re.fullmatch(re.escape(archive) + r"[0-9a-f]{64}/manifest\.json", manifest)
            or type(rows) is not int or rows <= 0):
        raise StorageError("load-history metadata is incomplete or inconsistent with this run")
    if requested is not None and requested != snapshot:
        raise StorageError("Bronze snapshot does not match the latest successful load-history attempt")
    return snapshot, customers, manifest, rows


# Đọc snapshot Bronze → kiểm tra/xử lý trùng → ghi readings, quarantine và hourly.
def process_history(spark: Any, settings: Settings, run_id: str, *, bronze_snapshot_id: int | None = None) -> dict[str, Any]:
    """Process the pinned batch for a run through the existing idempotent Silver merges."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    # Cho Spark worker import được các hàm history khi CLI cũ gọi module này.
    spark.sparkContext.addPyFile(str(Path(__file__).resolve()))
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


def load_batch_config(config_path, *, project_root=None, env_file=None, start=None, end=None):
    """Reuse local.yaml settings; CLI boundaries are independent of demo dates."""
    path = Path(config_path).resolve()
    root = Path(project_root).resolve() if project_root else (path.parent.parent if path.parent.name == "configs" else path.parent)
    settings = load_config(path, project_root=root, env_file=env_file)
    batch = {"start": start, "end": end}
    for key, value in batch.items():
        if value is not None:
            batch[key] = parse_batch_boundary(value, key).isoformat()
    if all(batch.values()) and batch["end"] <= batch["start"]:
        raise ConfigError("end must be later than start")
    settings.data["batch"] = batch
    return settings


def parse_batch_boundary(value, name):
    try:
        clock = datetime.fromisoformat(value)
    except (ValueError, TypeError) as exc:
        raise ConfigError(f"{name} must be an ISO timestamp without a timezone") from exc
    if clock.tzinfo is not None or clock.minute or clock.second or clock.microsecond:
        raise ConfigError(f"{name} must be a whole hour without a timezone")
    return clock


def resolve_batch_window(settings, files=None):
    """Infer omitted limits by scanning timestamps with constant memory.

    Invalid timestamps cannot define bounds, but are still ingested/quarantined
    by the main scanner. Both explicit limits avoid this additional CSV pass.
    """
    batch = settings["batch"]
    if all(batch.values()):
        return batch
    source = settings["source"]
    directory = settings.path(source["path"])
    files = files if files is not None else source_manifest(directory, source["file_glob"])
    lower = datetime.fromisoformat(batch["start"]) if batch["start"] else None
    upper = datetime.fromisoformat(batch["end"]) if batch["end"] else None
    customers = frozenset(source["customer_ids"])
    earliest = latest = None
    LOG.info("Scanning CSV timestamps to infer omitted batch boundaries")
    for source_file in files:
        with (directory / source_file.name).open(encoding="utf-8-sig", errors="replace", newline="") as handle:
            next(handle, None)
            for line in handle:
                try:
                    fields = next(csv.reader([line], strict=True))
                except csv.Error:
                    continue
                if len(fields) != len(HEADER) or (customers and fields[0].strip() not in customers):
                    continue
                clock, fraction = parse_london_clock(fields[2])
                if clock is None or (lower and (clock, fraction) <= (lower, False)) or (upper and (clock, fraction) > (upper, False)):
                    continue
                position = (clock, fraction)
                earliest = position if earliest is None or position < earliest else earliest
                latest = position if latest is None or position > latest else latest
    if earliest is None:
        raise ConfigError("Cannot infer batch boundaries: no parseable timestamps match the selected customers/range; supply --start and --end to ingest malformed rows")
    try:
        if lower is None:
            lower = (earliest[0] - timedelta(minutes=30)).replace(minute=0, second=0, microsecond=0)
        if upper is None:
            upper = latest[0].replace(minute=0, second=0, microsecond=0)
            if latest > (upper, False):
                upper += timedelta(hours=1)
    except OverflowError as exc:
        raise ConfigError("CSV timestamps are outside the supported aggregation range") from exc
    if upper <= lower:
        raise ConfigError("Inferred end must be later than start")
    batch.update(start=lower.isoformat(), end=upper.isoformat())
    LOG.info("Batch range: %s < reading_end <= %s", batch["start"], batch["end"])
    return batch


def successful_job(settings, run_id, key):
    with postgres_connection(settings) as connection:
        row = connection.execute(
            "SELECT metrics FROM ops.job_runs WHERE run_id=%s AND job_key=%s "
            "AND status='SUCCESS' ORDER BY attempt DESC LIMIT 1", (run_id, key),
        ).fetchone()
    return row[0] if row else None


def load_history_data(settings, run_id, *, bronze_only=False):
    """Resume successful jobs from PostgreSQL; failed/partial jobs use idempotent merges."""
    if settings.postgres_kwargs()["dbname"] == settings.postgres_kwargs(catalog=True)["dbname"]:
        raise ConfigError("Application and Iceberg catalog must use distinct databases")
    if not re.fullmatch(r"local\[(?:[1-9][0-9]*|\*)\]", settings.required_env(settings["spark"]["master_env"])):
        raise ConfigError("CSV batch ingestion requires a local Spark master")
    directory = settings.path(settings["source"]["path"])
    if not directory.is_dir():
        raise ConfigError(f"Source CSV directory does not exist: {directory}")
    LOG.info("Inspecting CSV headers and checksums in %s", directory)
    files = source_manifest(directory, settings["source"]["file_glob"])
    resolve_batch_window(settings, files)
    manifest = _json_bytes({"dataset": DATASET, "files": [asdict(file) for file in files], "version": 1})
    expected_manifest = f"{settings.hdfs_root}/source/{DATASET}/archives/{hashlib.sha256(manifest).hexdigest()}/manifest.json"
    spark = create_spark(settings, "electricity-bulk-history")
    try:
        # Serialize standalone executions, including the interval between load/process.
        with postgres_connection(settings) as lock:
            if not lock.execute("SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                                ("electricity_forecast:standalone_history",)).fetchone()[0]:
                raise StorageError("Another standalone historical import is active")
            with postgres_connection(settings) as connection:
                prior = connection.execute("SELECT config, status FROM ops.runs WHERE run_id=%s", (run_id,)).fetchone()
            if prior and prior[1] == "SUCCESS":
                if prior[0] != settings.data:
                    raise StorageError("run_id already exists with a different configuration")
                loaded = successful_job(settings, run_id, "load_history")
                processed = successful_job(settings, run_id, "process_history")
                if not loaded or loaded.get("manifest_uri") != expected_manifest:
                    raise StorageError("CSV source changed for this run; use a new --run-id")
                if not processed or processed.get("bronze_snapshot_id") != loaded["bronze_snapshot_id"]:
                    raise StorageError("Completed import has inconsistent processing metadata")
                LOG.info("Import %s already completed; reusing saved snapshots", run_id)
                return {"run_id": run_id, "load": loaded, **({} if bronze_only else {"process": processed})}
            start_run(settings, run_id)
            loaded = successful_job(settings, run_id, "load_history")
            if loaded is not None:
                if loaded.get("manifest_uri") != expected_manifest:
                    raise StorageError("CSV source changed for this run; use a new --run-id")
                LOG.info("Resuming successful load_history for %s", run_id)
            else:
                LOG.info("Loading %d CSV files directly into Bronze", len(files))
                loaded = load_history(spark, settings, run_id, allow_incomplete_cohort=True)
            result = {"run_id": run_id, "load": loaded}
            if not bronze_only:
                processed = successful_job(settings, run_id, "process_history")
                if processed is not None and processed.get("bronze_snapshot_id") != loaded["bronze_snapshot_id"]:
                    raise StorageError("Saved processing result refers to a different Bronze snapshot")
                if processed is None:
                    LOG.info("Validating Bronze, quarantining errors and aggregating Silver")
                    processed = process_history(spark, settings, run_id, bronze_snapshot_id=loaded["bronze_snapshot_id"])
                else:
                    LOG.info("Resuming successful process_history for %s", run_id)
                result["process"] = processed
                finish_run(settings, run_id)
            # Bronze-only runs stay active so a later invocation can process Silver.
            return result
    finally:
        spark.stop()


def run_in_docker(options, settings):
    """Run this exact file, rather than the image's copy of the application package."""
    compose_file = Path(options.compose_file).resolve()
    if not compose_file.is_file():
        raise ConfigError(f"Compose file does not exist: {compose_file}")
    arguments = ["docker", "compose", "-f", str(compose_file), "run", "--rm", "--no-deps", "-T",
                 "-v", f"{Path(__file__).resolve()}:/batch/prepare_history.py:ro",
                 "-v", f"{settings.config_path}:/batch/config.yaml:ro",
                 "-v", f"{DEFAULT_ROOT / 'src'}:/app/src:ro",
                 "-v", f"{settings.path(settings['source']['path'])}:/batch/source:ro"]
    if options.env_file:
        arguments += ["-v", f"{Path(options.env_file).resolve()}:/batch/credentials.env:ro"]
    arguments += ["runner", "python3", "/batch/prepare_history.py", "--config", "/batch/config.yaml",
                  "--source", "/batch/source", "--project-root", "/batch", "--run-id", options.run_id, "--no-docker"]
    for key in ("start", "end"):
        if getattr(options, key) is not None:
            arguments += ["--" + key, getattr(options, key)]
    if options.env_file:
        arguments += ["--env-file", "/batch/credentials.env"]
    if options.bronze_only:
        arguments.append("--bronze-only")
    if options.check_only:
        arguments.append("--check-only")
    return subprocess.run(arguments, cwd=compose_file.parent).returncode


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=str(DEFAULT_ROOT / "configs" / "local.yaml"), help="Shared configuration; default: configs/local.yaml")
    parser.add_argument("--start", help="Exclusive lower reading-end boundary, ISO whole hour; default: infer from CSV")
    parser.add_argument("--end", help="Inclusive upper reading-end boundary, ISO whole hour; default: infer from CSV")
    parser.add_argument("--run-id", "--run-prefix", dest="run_id", help="Reuse the same ID to resume; defaults to a new timestamp/UUID")
    parser.add_argument("--project-root", help="Base for relative CSV paths; default: project root for configs/*.yaml")
    parser.add_argument("--source", help="Override source.path")
    parser.add_argument("--env-file", help="Optional credentials file; process environment takes precedence")
    parser.add_argument("--bronze-only", action="store_true", help="Archive and load Bronze without processing Silver")
    parser.add_argument("--check-only", action="store_true", help="Validate config and local CSVs without database writes")
    parser.add_argument("--docker", action=argparse.BooleanOptionalAction, default=True, help="Use the existing Compose runner (default); --no-docker runs natively")
    parser.add_argument("--compose-file", default=str(DEFAULT_ROOT / "compose.yaml"), help="Existing Compose file; default: project compose.yaml")
    options = parser.parse_args(argv)
    settings = None
    try:
        settings = load_batch_config(options.config, project_root=options.project_root, env_file=options.env_file, start=options.start, end=options.end)
        if options.source:
            settings.data["source"]["path"] = str(Path(options.source).resolve())
        logging.basicConfig(level=settings["app"].get("log_level", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
        options.run_id = options.run_id or f"bulk-{datetime.now():%Y%m%d-%H%M%S}-{uuid4().hex[:8]}"
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", options.run_id):
            raise ConfigError("run-id must be 1-128 letters, digits, dots, underscores or hyphens")
        directory = settings.path(settings["source"]["path"])
        if not directory.is_dir():
            raise ConfigError(f"Source CSV directory does not exist: {directory}. Set source.path in local.yaml or pass --source")
        if options.docker:
            return run_in_docker(options, settings)
        if options.check_only:
            files = source_manifest(settings.path(settings["source"]["path"]), settings["source"]["file_glob"])
            resolve_batch_window(settings, files)
            print(json.dumps({"status": "valid", "file_count": len(files), "source_bytes": sum(f.size for f in files),
                              "batch": settings["batch"], "customers": settings["source"]["customer_ids"] or "all"}, indent=2))
            return 0
        print(json.dumps(load_history_data(settings, options.run_id, bronze_only=options.bronze_only), indent=2))
        return 0
    except KeyboardInterrupt:
        LOG.error("Interrupted; reuse the same run ID to resume")
        return 130
    except Exception as exc:
        LOG.error("%s", safe_error(exc, settings) if settings else f"{type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
