"""Load the archived Low Carbon London CSVs into Bronze for the demo."""

from __future__ import annotations

import csv
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from functools import partial
import hashlib
import json
from pathlib import Path
import re
import sys
from typing import Any, Iterator
from uuid import uuid4

from .config import Settings
from .metrics import start_run, track_job
from .storage import StorageError, append_bronze, postgres_connection

DATASET = "low_carbon_london"
HEADER = ("LCLid", "stdorToU", "DateTime", "KWH/hh (per half hour)")
HOUSEHOLD = re.compile(r"MAC[0-9]{6}")
SOURCE_CLOCK = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]{1,7}))?")
ENERGY = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
SCANNED_SCHEMA = """
    file_name STRING, file_sha256 STRING, row_number LONG, raw_line STRING,
    customer_id STRING, fields ARRAY<STRING>, reading_end TIMESTAMP_NTZ,
    energy_key STRING, issues ARRAY<STRING>, scope STRING, scanned_rows LONG,
    households ARRAY<STRING>
"""


@dataclass(frozen=True)
class SourceFile:
    name: str
    size: int
    sha256: str


@dataclass(frozen=True)
class HistoryWindow:
    start: datetime
    demo_start: datetime
    replay_end: datetime
    actual_end: datetime

    @classmethod
    def from_settings(cls, settings: Settings) -> HistoryWindow:
        demo = settings["demo"]
        demo_start = datetime.combine(date.fromisoformat(demo["date"]), time())
        replay_end = datetime.combine(date.fromisoformat(demo["end_date"]), time())
        replay_days = (replay_end - demo_start).days
        forecast = settings["forecast"]
        last_origin = demo_start + timedelta(
            days=replay_days - 1,
            minutes=(forecast["origin_count"] - 1) * forecast["origin_step_minutes"],
        )
        actual_end = replay_end + timedelta(hours=demo["extra_actual_hours"])
        if actual_end < last_origin + timedelta(minutes=forecast["target_delay_minutes"]
                                               + forecast["target_duration_minutes"]):
            raise StorageError("The actual window does not cover the last demo target")
        return cls(demo_start - timedelta(days=demo["history_days"]), demo_start, replay_end, actual_end)

    def scope(self, clock: datetime, *, after_second: bool) -> str | None:
        # The source timestamp labels the end of its preceding half hour.
        position = (clock, after_second)
        if position <= (self.start, False) or position > (self.actual_end, False):
            return None
        if position <= (self.demo_start, False):
            return "history"
        if position <= (self.replay_end, False):
            return "replay"
        return "actual"

    def expected_counts(self) -> dict[str, int]:
        return {
            "history": (self.demo_start - self.start) // timedelta(minutes=30),
            "replay": (self.replay_end - self.demo_start) // timedelta(minutes=30),
            "actual": (self.actual_end - self.replay_end) // timedelta(minutes=30),
        }


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def _check_header(header: bytes, name: str) -> None:
    try:
        columns = next(csv.reader([header.decode("utf-8-sig")], strict=True))
    except (UnicodeError, csv.Error) as exc:
        raise StorageError(f"Invalid London CSV header in {name}") from exc
    if tuple(column.strip() for column in columns) != HEADER:
        raise StorageError(f"Unexpected London CSV header in {name}")


def source_manifest(directory: Path, pattern: str) -> list[SourceFile]:
    paths = sorted(directory.glob(pattern))
    if not paths:
        raise StorageError(f"No London CSV files matching {pattern} in {directory}")
    files = []
    for path in paths:
        if not path.is_file() or not re.fullmatch(r"LCL-June2015v2_[0-9]+\.csv", path.name):
            raise StorageError(f"Invalid London source file: {path}")
        digest = hashlib.sha256()
        size = 0
        with path.open("rb") as handle:
            header = handle.readline()
            _check_header(header, path.name)
            digest.update(header)
            size += len(header)
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
                size += len(chunk)
        files.append(SourceFile(path.name, size, digest.hexdigest()))
    return files


def _energy_key(raw: str) -> tuple[str | None, str | None]:
    value = raw.strip()
    if value.lower() in ("", "null"):
        return None, "MISSING_ENERGY"
    if value.lower().lstrip("+-") in ("nan", "inf", "infinity"):
        return None, "NONFINITE_ENERGY"
    if not ENERGY.fullmatch(value):
        return None, "INVALID_ENERGY"
    try:
        number = Decimal(value)
    except ArithmeticError:
        return None, "INVALID_ENERGY"
    if number < 0:
        return None, "NEGATIVE_ENERGY"
    if number.is_zero():
        return "0", None
    if float(number) == 0 or number > sys.float_info.max / 2:
        return None, "ENERGY_OUT_OF_RANGE"
    _, digits, exponent = number.as_tuple()
    coefficient = "".join(map(str, digits))
    trimmed = coefficient.rstrip("0")
    return f"{trimmed}e{exponent + len(coefficient) - len(trimmed)}", None


def parse_london_clock(raw: str) -> tuple[datetime | None, bool]:
    match = SOURCE_CLOCK.fullmatch(raw.strip())
    if match:
        try:
            return datetime.fromisoformat(match[1]), bool((match[2] or "").strip("0"))
        except ValueError:
            pass
    return None, False


def _scan_file(
    source: SourceFile, *, directory: str, window: HistoryWindow, customers: frozenset[str] | None = None,
) -> Iterator[tuple]:
    digest = hashlib.sha256()
    households = set()
    row_number = 1
    with (Path(directory) / source.name).open("rb") as handle:
        header = handle.readline()
        _check_header(header, source.name)
        digest.update(header)
        for row_number, raw in enumerate(handle, start=2):
            digest.update(raw)
            issues = []
            try:
                line = raw.decode("utf-8").rstrip("\r\n")
            except UnicodeDecodeError:
                line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
                issues.append("BAD_ENCODING")
            try:
                fields = next(csv.reader([line], strict=True))
            except csv.Error:
                fields = []
            if len(fields) != len(HEADER):
                issues.append("INVALID_CSV_RECORD")

            customer = fields[0].strip() if fields else ""
            if customers is not None and customer not in customers:
                continue
            if HOUSEHOLD.fullmatch(customer):
                households.add(customer)
            else:
                customer = None
                issues.append("INVALID_HOUSEHOLD")

            clock, fraction = parse_london_clock(fields[2] if len(fields) > 2 else "")
            if clock is None:
                scope = "unclassified"
                issues.append("INVALID_TIMESTAMP")
            else:
                scope = window.scope(clock, after_second=fraction)
                if scope is None:
                    continue
                if fraction or clock.second or clock.minute % 30:
                    issues.append("OFF_GRID_TIMESTAMP")
                    clock = None
                if customer is None and scope == "history":
                    scope = "unclassified"

            energy_key, energy_issue = _energy_key(fields[3] if len(fields) > 3 else "")
            if energy_issue:
                issues.append(energy_issue)
            yield (source.name, source.sha256, row_number, line, customer, fields, clock, energy_key, issues, scope,
                   None, None)

    if digest.hexdigest() != source.sha256:
        raise StorageError(f"London source changed while reading {source.name}")
    yield (source.name, source.sha256, None, None, None, None, None, None, None, "file",
           row_number - 1, sorted(households))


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


@contextmanager
def history_writer(settings: Settings) -> Iterator[Any]:
    """Serialize batch history writers from input resolution through the last commit."""
    with postgres_connection(settings) as lock:
        acquired = lock.execute(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))", ("electricity_forecast:load_history",),
        ).fetchone()[0]
        if not acquired:
            raise StorageError("Another history job is active")
        yield lock


def load_history(spark: Any, settings: Settings, run_id: str, *, run_type: str = "DEMO") -> dict[str, Any]:
    """Archive source bytes, choose the demo cohort and merge only history into Bronze."""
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
            scanner = partial(_scan_file, directory=str(directory), window=window)
            rows = spark.sparkContext.parallelize(files, len(files)).flatMap(scanner)
            frame = spark.createDataFrame(rows, SCANNED_SCHEMA).persist(StorageLevel.DISK_ONLY)
            try:
                coverage = _coverage(frame, window)
                coverage_uri = archive.publish_plan(run_id, "coverage", {
                    **binding, "policy": "complete_demo_history_replay_actual", "expected_slots": window.expected_counts(),
                    "households": coverage,
                })
                try:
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
