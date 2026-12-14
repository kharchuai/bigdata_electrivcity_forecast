"""Replay verified London source readings through Kafka."""

from collections import Counter
from datetime import datetime, timezone
from functools import partial
import hashlib
from itertools import groupby
import json
import math
import time
from typing import Any, Iterator

from .config import Settings
from .contracts import parse_timestamp
from .metrics import start_run, track_job
from .replay import DATASET, HistoryWindow, _json_bytes, _scan_file, parse_london_clock, source_manifest
from .storage import StorageError
from .stream import PHASES, RUN_HEADER, StreamPlan, hdfs_json, stream_plan


def _pack_rows(rows: Iterator[tuple], *, plan: StreamPlan, phase: str) -> Iterator[dict[str, Any]]:
    for file_name, _, row_number, raw_line, customer, fields, _, _, issues, scope, *_ in rows:
        if scope not in PHASES[phase]:
            continue
        clock, _ = parse_london_clock(fields[2])
        if clock is None:
            continue
        yield {
            "schema_version": 1, "run_id": plan.run_id, "customer_id": customer,
            # Keep a nonzero fractional timestamp so the consumer can quarantine it.
            "reading_end": fields[2].strip().replace(" ", "T", 1), "phase": scope,
            "energy_kwh": fields[3].strip() if len(fields) == 4 and not any(
                flag.endswith("ENERGY") or flag == "ENERGY_OUT_OF_RANGE" for flag in issues
            ) else None,
            "source_file": f"{plan.source_dir}/{file_name}", "source_row": row_number,
            "raw_line": raw_line, "issues": issues,
        }


def _replay_summary(records: list[dict[str, Any]]) -> dict[str, Any]:
    by_phase = Counter(row["phase"] for row in records)
    slots = {(row["phase"], row["customer_id"], parse_london_clock(row["reading_end"].replace("T", " ", 1))[0])
             for row in records if not row["issues"]}
    unique = Counter(phase for phase, _, _ in slots)
    return {"messages": len(records), "messages_by_phase": dict(by_phase), "unique_keys_by_phase": dict(unique)}


def _send_records(
    spark: Any, settings: Settings, plan: StreamPlan, records: list[dict[str, Any]], delay: float,
) -> dict[str, dict[str, str]]:
    jvm = spark._jvm
    kafka = settings["kafka"]
    props = jvm.java.util.Properties()
    for key, value in {
        "bootstrap.servers": settings.required_env(kafka["bootstrap_servers_env"]),
        "key.serializer": "org.apache.kafka.common.serialization.StringSerializer",
        "value.serializer": "org.apache.kafka.common.serialization.StringSerializer",
        "acks": "all", "enable.idempotence": "true",
    }.items():
        props.setProperty(key, value)
    client = jvm.org.apache.kafka.clients.producer.KafkaProducer(props)
    offsets = {}
    try:
        for index, (_, group) in enumerate(groupby(records, key=lambda row: row["reading_end"][:19])):
            if index and delay:
                time.sleep(delay)
            sent_at = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
            pending = []
            for row in group:
                body = json.dumps({**row, "emitted_at": sent_at}, allow_nan=False, separators=(",", ":"))
                record = jvm.org.apache.kafka.clients.producer.ProducerRecord(kafka["topic"], row["customer_id"], body)
                record.headers().add(RUN_HEADER, bytearray(plan.run_id.encode()))
                pending.append(client.send(record))
            for future in pending:
                metadata = future.get()
                offset = metadata.offset()
                span = offsets.setdefault(str(metadata.partition()), {"first": str(offset)})
                span["end_exclusive"] = str(offset + 1)
    finally:
        client.close()
    return offsets


def replay(
    spark: Any, settings: Settings, run_id: str, *, phase: str | None = None, speed: float = 1,
    dry_run: bool = False, limit_customers: int | None = None,
    reading_after: str | None = None, reading_through: str | None = None,
) -> dict[str, Any]:
    plan = stream_plan(spark, settings, run_id)
    phase = phase or plan.phase
    if phase not in PHASES or not PHASES[phase].issubset(PHASES[plan.phase]):
        raise StorageError("Replay phase must be enabled in the run configuration")
    if not math.isfinite(speed) or speed < 0:
        raise StorageError("Replay speed must be finite and non-negative")
    if limit_customers is not None and not 1 <= limit_customers <= len(plan.customers):
        raise StorageError("Replay customer limit is outside the configured cohort")
    after = parse_timestamp(reading_after) if reading_after is not None else None
    through = parse_timestamp(reading_through) if reading_through is not None else None
    start, end = window_bounds(plan, phase)
    if (any(not start <= value <= end or value.minute % 30 or value.second or value.microsecond
            for value in (after, through) if value is not None)
            or (after is not None and through is not None and after >= through)):
        raise StorageError("Replay reading bounds must form a valid half-hour range within the phase")
    customers = plan.customers[:limit_customers]
    directory = settings.path(settings["source"]["path"])
    manifest = hdfs_json(spark, plan.manifest_uri)
    manifest_hash = plan.manifest_uri.split("/")[-2]
    if hashlib.sha256(_json_bytes(manifest)).hexdigest() != manifest_hash:
        raise StorageError("HDFS manifest does not match its content address")
    files = source_manifest(directory, settings["source"]["file_glob"])
    expected = {"dataset": DATASET, "version": 1,
                "files": [{"name": f.name, "size": f.size, "sha256": f.sha256} for f in files]}
    if manifest != expected:
        raise StorageError("Replay CSVs do not match the archived manifest")
    window = HistoryWindow(plan.window.demo_start, plan.window.demo_start,
                           plan.window.replay_end, plan.window.actual_end)
    scanner = partial(_scan_file, directory=str(directory), window=window, customers=frozenset(customers))
    scanned = spark.sparkContext.parallelize(files, len(files)).flatMap(scanner)
    records = scanned.mapPartitions(partial(_pack_rows, plan=plan, phase=phase)).collect()
    if after is not None or through is not None:
        records = [row for row in records if (after is None or row["reading_end"][:19] > after.isoformat())
                   and (through is None or row["reading_end"][:19] <= through.isoformat())]
    records.sort(key=lambda row: (row["reading_end"][:19], row["customer_id"], row["source_file"], row["source_row"]))
    summary = {"run_id": run_id, "phase": phase, "customer_count": len(customers), "dry_run": dry_run,
               "topic": settings["kafka"]["topic"], **_replay_summary(records)}
    if dry_run:
        return summary
    start_run(settings, run_id, run_type=settings["streaming"].get("run_type", "DEMO"))
    with track_job(settings, run_id, "stream_replay") as job:
        delay = settings["demo"]["replay_sleep_seconds"] / speed if speed else 0
        summary["kafka_offsets"] = _send_records(spark, settings, plan, records, delay)
        job.update(input_rows=len(records), output_rows=len(records), metrics=summary)
    return summary


def window_bounds(plan: StreamPlan, phase: str) -> tuple[datetime, datetime]:
    window = plan.window
    return (window.replay_end if phase == "actual" else window.demo_start,
            window.replay_end if phase == "replay" else window.actual_end)
