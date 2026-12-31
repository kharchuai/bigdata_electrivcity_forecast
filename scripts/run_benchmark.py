"""Step 15 benchmark entrypoint. Run from the host with Python and Docker Compose."""

import argparse
import csv
import hashlib
import json
import os
import re
import statistics
import subprocess
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from electricity_forecast.config import load_config


PINNED = {
    "history": ("london-demo-2013-12-31-step14-history", 6102591171771932134),
    "replay": ("london-demo-2013-12-31-step14-replay", 5838275609683324472),
    "actual": ("london-demo-2013-12-31-step14-actual", 2982223479076788515),
}
DAGS = ("electricity_training", "electricity_hourly_forecast")
SERVICES = ("postgres", "namenode", "datanode", "kafka", "airflow-postgres")
UNRESOLVED = (
    "The original handover names Step 15 Benchmarking without detailed acceptance criteria. "
    "No original plan found that confirms whether the configured recovery pause/catch-up "
    "or any additional workload is required. Recovery was not run."
)


@dataclass(frozen=True)
class Trial:
    run_id: str
    cell: str
    workload: str
    phase: str
    repetition: int
    hdfs_namespace: str
    topic: str | None = None
    customers: int | None = None
    history_days: int | None = None
    offered_messages_per_second: int | None = None


def validate(settings, benchmark_id):
    if not re.fullmatch(r"step15-[a-z0-9]+(?:-[a-z0-9]+)*", benchmark_id) or len(benchmark_id) > 64:
        raise ValueError("Benchmark ID must be a lowercase step15- slug of at most 64 characters")
    bench = settings["benchmark"]
    if bench["workload"] != "feature_job" or bench["cache_policy"] != "no_application_cache":
        raise ValueError("Step 15 requires feature_job and no_application_cache")
    if bench["warmup_runs"] != 1:
        raise ValueError("Step 15 requires exactly one warm-up per cell")
    for axis in ("customer_counts", "history_days", "producer_rates_messages_per_second"):
        if not bench[axis] or any(type(value) is not int or value < 1 for value in bench[axis]):
            raise ValueError(f"benchmark.{axis} must contain positive integers")
        if len(set(bench[axis])) != len(bench[axis]):
            raise ValueError(f"benchmark.{axis} must contain unique values")
    feature = settings["features"]
    min_hours = min(bench["history_days"]) * 24
    if min_hours < max(feature["rolling_hours"], 24 * feature["previous_day_lag_days"] - 1,
                       24 * feature["previous_week_lag_days"] - 1):
        raise ValueError("Benchmark history is shorter than the configured feature windows")
    if (settings["airflow"]["training_dag_id"], settings["airflow"]["forecast_dag_id"]) != DAGS:
        raise ValueError("Step 15 must verify both baseline DAGs")


def build_plan(settings, benchmark_id):
    validate(settings, benchmark_id)
    bench = settings["benchmark"]
    cells = [
        (f"feature-c{customers}-d{days}", "feature_job", {"customers": customers, "history_days": days})
        for customers in bench["customer_counts"] for days in bench["history_days"]
    ]
    cells += [
        (f"producer-r{rate}", "kafka_producer", {"offered_messages_per_second": rate})
        for rate in bench["producer_rates_messages_per_second"]
    ]
    trials = []
    for cell, workload, dimensions in cells:
        for phase, count in (("warmup", bench["warmup_runs"]), ("measured", bench["repeats"])):
            for repetition in range(1, count + 1):
                run_id = f"{benchmark_id}--{cell}-{phase}-{repetition:02d}"
                topic = run_id if workload == "kafka_producer" else None
                if topic and len(topic) > 249:
                    raise ValueError("Derived benchmark Kafka topic exceeds 249 characters")
                path = f"{settings.hdfs_root}/benchmark/{benchmark_id}/{run_id}"
                trials.append(Trial(run_id, cell, workload, phase, repetition, path, topic, **dimensions))
    return trials


def atomic_text(path, write):
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        with temporary.open("x", newline="", encoding="utf-8") as handle:
            write(handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def write_json(path, value):
    atomic_text(path, lambda handle: json.dump(value, handle, indent=2, allow_nan=False))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def reserve(directory, benchmark_id):
    root = directory / benchmark_id
    try:
        root.mkdir(parents=True, exist_ok=False)
    except FileExistsError as exc:
        raise ValueError(f"Benchmark output already exists: {root}. Use a new ID.") from exc
    return root


def check_fresh(existing_run, existing_topics, existing_hdfs):
    if existing_run or existing_topics or existing_hdfs:
        raise ValueError("Benchmark ID already exists in PostgreSQL, Kafka or HDFS; use a new ID")


def distribution(values):
    if not values:
        return None
    return {
        "min": min(values), "median": statistics.median(values), "max": max(values),
        "range": max(values) - min(values), "sample_stdev": statistics.stdev(values) if len(values) > 1 else None,
    }


def summarize(plan, records):
    by_id = {row["run_id"]: row for row in records}
    if len(by_id) != len(records) or set(by_id) - {trial.run_id for trial in plan}:
        raise ValueError("Duplicate or unexpected benchmark trial in raw results")
    cells = {}
    for trial in plan:
        cell = cells.setdefault(trial.cell, {"workload": trial.workload, "warmup_expected": 0,
                                             "measured_expected": 0, "successful": [], "failures": []})
        cell[f"{trial.phase}_expected"] += 1
        row = by_id.get(trial.run_id)
        if not row or row["status"] != "SUCCESS":
            cell["failures"].append({"run_id": trial.run_id, "phase": trial.phase,
                                     "error": row.get("error") if row else "Trial did not finish"})
        elif trial.phase == "measured":
            cell["successful"].append(row)
    for cell in cells.values():
        successful = cell.pop("successful")
        cell["measured_successful"] = len(successful)
        cell["elapsed_wall_seconds"] = distribution([row["elapsed_wall_seconds"] for row in successful])
        unit = "feature_rows_per_second" if cell["workload"] == "feature_job" else "acknowledged_messages_per_second"
        cell[unit] = distribution([row[unit] for row in successful])
        cell["verdict"] = "PASS" if not cell["failures"] else "NEEDS_FIX"
    return cells


CSV_COLUMNS = (*Trial.__dataclass_fields__, "status", "elapsed_wall_seconds", "input_rows", "output_rows",
               "history_rows", "origin_day_input_rows", "origin_count", "missing_feature_rows",
               "feature_rows_per_second", "messages_attempted", "messages_acknowledged",
               "broker_offset_delta", "acknowledged_messages_per_second", "error")


def write_results(output, records):
    write_json(output / "results.json", records)

    def write(handle):
        writer = csv.DictWriter(handle, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(records)

    atomic_text(output / "results.csv", write)


def command(args):
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", check=False)
    if result.returncode:
        raise RuntimeError(f"{args[0]} {args[1]} exited {result.returncode}: {result.stderr.strip()}")
    return result.stdout.strip()


def airflow_state():
    sql = """
        BEGIN READ ONLY;
        SELECT jsonb_object_agg(dag_id, jsonb_build_object('paused', is_paused, 'runs',
          (SELECT coalesce(jsonb_agg(jsonb_build_array(run_id, state) ORDER BY run_id), '[]'::jsonb)
           FROM dag_run WHERE dag_run.dag_id = dag.dag_id)))
        FROM dag WHERE dag_id IN ('electricity_training', 'electricity_hourly_forecast');
        COMMIT;
    """
    state = json.loads(command(["docker", "compose", "exec", "-T", "airflow-postgres", "psql", "-XqAt",
                                "-v", "ON_ERROR_STOP=1", "-U", "airflow_metadata", "-d", "airflow_metadata", "-c", sql]))
    if not state or set(state) != set(DAGS) or not all(record["paused"] is True for record in state.values()):
        raise ValueError("Both baseline Airflow DAGs must be paused")
    return state


def read_json(path, default):
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def demo_baseline(path):
    """Resolve a freshly run two-customer demo to exact Iceberg pins and its protected resources."""
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
        forecast = state["forecast"]
        training = state["training"]
        run = state["registered"]["run_id"]
        if not re.fullmatch(r"[a-z0-9-]+-demo-2013-12-31-step14", run):
            raise ValueError("Expected a Step 14 demo of 2013-12-31")
        if (forecast["run_id"] != f"{run}-forecast" or forecast["customers"] != 2
                or forecast["matched"] != 48 or forecast["status_counts"] != {"GENERATED": 48}
                or training["promoted"] is not False or training["model_version"] != forecast["model_version"]):
            raise ValueError("Expected a completed two-household demo and its unpromoted model")
        pins = {}
        reference = None
        if state.get("data_selection", {}).get("mode") == "reuse":
            from demo_data import dataset_reference

            reference = dataset_reference(state["data_selection"]["data"], state["prepared"])
        for label in PINNED:
            serialized = str(forecast["source_snapshots"][f"hourly_{label}_snapshot_id"])
            if not serialized.isdecimal() or not 0 < int(serialized) < 2**63:
                raise ValueError(f"Invalid exact int64 snapshot for {label}")
            step = "history-process" if label == "history" else f"{label}-ingest"
            source_run = reference[step]["run_id"] if reference else f"{run}-{label}"
            if reference and serialized != str(reference[step]["hourly_snapshot_id"]):
                raise ValueError(f"The {label} snapshot does not match the selected dataset")
            if forecast[f"{label}_run_id"] != source_run:
                raise ValueError(f"The {label} run does not belong to this demo")
            pins[label] = (source_run, int(serialized))
        topics = list(forecast.get("kafka_offsets", {}))
        if reference and len(topics) != 1:
            raise ValueError("A reused dataset must identify its source Kafka topic")
        return {"run": run, "pins": pins, "forecast": forecast["run_id"],
                "model_version": training["model_version"], "model_uri": training["model_uri"],
                "topic": topics[0] if len(topics) == 1 else run.replace("-", "_")}
    except (KeyError, TypeError) as exc:
        raise ValueError("--demo-state must point to a completed demo state.json") from exc


def host(settings, plan, output, benchmark_id, demo_state=None, baseline=None):
    from electricity_forecast.metrics import safe_error

    config_before = digest(settings.config_path)
    verification = {
        "schema_version": 1, "benchmark_id": benchmark_id, "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "config_path": str(settings.config_path), "config_sha256": config_before,
        "benchmark_config": settings["benchmark"],
        "pinned_hourly_inputs": {label: {"run_id": run_id, "snapshot_id": str(snapshot)}
                                 for label, (run_id, snapshot) in (baseline["pins"] if baseline else PINNED).items()},
        "baseline_demo_run": baseline["run"] if baseline else None,
        "original_plan": {"status": "UNRESOLVED", "detail": UNRESOLVED},
        "errors": [],
    }
    write_json(output / "plan.json", {"benchmark_id": benchmark_id, "config_sha256": config_before,
                                     "demo_state_sha256": digest(demo_state) if demo_state else None,
                                     "trials": [asdict(trial) for trial in plan]})
    airflow_before = None
    try:
        listed = command(["docker", "compose", "ps", "--format", "json", *SERVICES])
        containers = json.loads(listed) if listed.startswith("[") else [json.loads(line) for line in listed.splitlines()]
        active = {row["Service"]: row for row in containers}
        if any(service not in active or active[service]["State"] != "running"
               or active[service]["Health"] != "healthy" for service in SERVICES):
            raise RuntimeError("Existing PostgreSQL, HDFS, Kafka and Airflow metadata services must be healthy")
        verification["services"] = {service: {"image": active[service]["Image"], "health": active[service]["Health"]}
                                    for service in SERVICES}
        verification["runner_image_id"] = command(["docker", "image", "inspect", "--format", "{{.Id}}", "low-carbon-london-spark:4.1.3"])
        verification["docker_compose_version"] = command(["docker", "compose", "version", "--short"])
        airflow_before = airflow_state()
        write_json(output / "airflow-before.json", airflow_before)
        demo_mount = ["-v", f"{demo_state.as_posix()}:/benchmark-demo-state.json:ro"] if demo_state else []
        demo_argument = ["--demo-state", "/benchmark-demo-state.json"] if demo_state else []
        worker_command = ["docker", "compose", "run", "--rm", "--no-deps", "--pull", "never", "-T",
                          "--name", f"{benchmark_id}-runner", "-v", f"{output.as_posix()}:/benchmark",
                          "-v", f"{settings.config_path.as_posix()}:/benchmark-input.yaml:ro",
                          "-v", "./src:/app/src:ro", *demo_mount, "runner", "python3", "/app/scripts/run_benchmark.py",
                          "--worker", "--config", "/benchmark-input.yaml", "--benchmark-id", benchmark_id,
                          "--output-dir", "/benchmark", *demo_argument]
        with (output / "runner.log").open("xb") as log:
            result = subprocess.run(worker_command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=False)
        if result.returncode:
            verification["errors"].append(f"Benchmark runner exited {result.returncode}; see runner.log")
    except (OSError, RuntimeError, ValueError) as exc:
        verification["errors"].append(safe_error(exc, settings))
    finally:
        if airflow_before is not None:
            try:
                airflow_after = airflow_state()
                write_json(output / "airflow-after.json", airflow_after)
                if airflow_before != airflow_after:
                    verification["errors"].append("Baseline Airflow DAG state or run history changed")
            except (OSError, RuntimeError, ValueError) as exc:
                verification["errors"].append(safe_error(exc, settings))
        if not settings.config_path.is_file() or digest(settings.config_path) != config_before:
            verification["errors"].append("Benchmark config changed during execution")

    records = read_json(output / "raw-results.json", [])
    cells = summarize(plan, records)
    verification["matrix"] = {
        "cells": len(cells), "records_expected": len(plan), "records_observed": len(records),
        "warmups_expected": sum(trial.phase == "warmup" for trial in plan),
        "warmups_observed": sum(row["phase"] == "warmup" for row in records),
        "measured_expected": sum(trial.phase == "measured" for trial in plan),
        "measured_observed": sum(row["phase"] == "measured" for row in records), "per_cell": cells,
    }
    worker_report = read_json(output / "worker-verification.json", {})
    verification["worker"] = worker_report
    verification["confirmed_scope_verdict"] = "PASS" if (
        worker_report.get("protection_passed") is True and worker_report.get("tracking_passed") is True
        and not worker_report.get("errors") and not verification["errors"]
        and all(cell["verdict"] == "PASS" for cell in cells.values())
    ) else "NEEDS_FIX"
    verification["verdict"] = verification["confirmed_scope_verdict"]
    verification["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
    write_results(output, records)
    write_json(output / "verification.json", verification)
    print(f"{verification['verdict']} {output / 'verification.json'}", flush=True)
    return 0 if verification["verdict"] == "PASS" else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/local.yaml")
    parser.add_argument("--benchmark-id", "--run-prefix")
    parser.add_argument("--output-dir")
    parser.add_argument("--demo-state", type=Path, help="Use the pinned snapshots in a fresh local demo state.json")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    try:
        settings = load_config(args.config, project_root=ROOT)
        benchmark_id = args.benchmark_id or f"step15-{uuid4().hex}"
        plan = build_plan(settings, benchmark_id)
        demo_state = args.demo_state.resolve() if args.demo_state else None
        baseline = demo_baseline(demo_state) if demo_state else None
        output = settings.path(args.output_dir or settings["benchmark"]["output_dir"]).resolve()
        if args.worker:
            from benchmark_worker import run_worker

            return run_worker(settings, plan, output, benchmark_id, demo_state, baseline)
        return host(settings, plan, reserve(output, benchmark_id), benchmark_id, demo_state, baseline)
    except (ValueError, OSError) as exc:
        parser.exit(2, f"{exc}\n")


if __name__ == "__main__":
    sys.exit(main())
