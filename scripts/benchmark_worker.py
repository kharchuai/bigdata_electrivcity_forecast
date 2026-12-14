"""Benchmark execution inside the project's existing Spark runner image."""

import platform
import time
import traceback
from dataclasses import asdict

from electricity_forecast.metrics import finish_job, finish_run, safe_error, start_job, start_run
from electricity_forecast.storage import create_spark

from benchmark_protection import Hdfs, assert_protected, capture, existing_run, read_tracking
from benchmark_workloads import MESSAGES_PER_TRIAL, Kafka, check_feature, feature_trial, pinned_template
from run_benchmark import PINNED, check_fresh, digest, read_json, write_json


def finish_with_clock_retry(operation):
    """Retry only PostgreSQL's completed_at >= started_at guard after a backwards clock step."""
    deadline = time.monotonic() + 30
    retries = 0
    while True:
        try:
            operation()
            return retries
        except Exception as exc:
            constraint = getattr(getattr(exc, "diag", None), "constraint_name", None)
            if (getattr(exc, "sqlstate", None) != "23514" or constraint not in {"job_runs_check", "runs_check"}
                    or time.monotonic() >= deadline):
                raise
            retries += 1
            time.sleep(0.25)


def run_trial(spark, settings, trial, template, hdfs, kafka, pins=PINNED):
    result = {**asdict(trial), "status": "FAILED", "error": None}
    is_feature = trial.workload == "feature_job"
    labels = ("history", "replay") if is_feature else ()
    snapshots = {label: str(pins[label][1]) for label in labels}
    started = False
    execution_id = None
    job_finished = False
    job_clock = None
    try:
        start_run(settings, trial.run_id, run_type="BENCHMARK")
        started = True
        execution_id = start_job(settings, trial.run_id, f"benchmark_{trial.workload}", source_snapshots=snapshots)
        job_clock = time.perf_counter()
        if is_feature:
            result.update(feature_trial(spark, settings, trial, template, pins))
            check_feature(result)
        else:
            result.update(messages_attempted=0, messages_acknowledged=0)
            kafka.run_producer(trial, result)
        hdfs.write(f"{trial.hdfs_namespace}/output/measurements.json", {
            "result": result | {"status": "SUCCESS"}, "source_snapshots": snapshots,
        })
        tracked_metrics = {key: value for key, value in result.items() if key not in ("status", "error")}
        tracked_metrics["runtime_seconds"] = time.perf_counter() - job_clock
        result["job_completion_clock_retries"] = finish_with_clock_retry(lambda: finish_job(
            settings, execution_id, input_rows=result["input_rows"], output_rows=result["output_rows"],
            metrics=tracked_metrics,
        ))
        job_finished = True
        result["run_completion_clock_retries"] = finish_with_clock_retry(lambda: finish_run(settings, trial.run_id))
        result["status"] = "SUCCESS"
    except Exception as exc:
        result["error"] = safe_error(exc, settings)
        print(safe_error(RuntimeError(traceback.format_exc()), settings), flush=True)
        if execution_id is not None and not job_finished:
            try:
                tracked_metrics = {key: value for key, value in result.items() if key not in ("status", "error")}
                tracked_metrics["runtime_seconds"] = time.perf_counter() - job_clock
                result["job_completion_clock_retries"] = finish_with_clock_retry(lambda: finish_job(
                    settings, execution_id, status="FAILED", input_rows=result.get("input_rows"),
                    output_rows=result.get("output_rows"), metrics=tracked_metrics, error=result["error"],
                ))
            except Exception as tracking_error:
                result["error"] += "; job tracking: " + safe_error(tracking_error, settings)
        if started:
            try:
                result["run_completion_clock_retries"] = finish_with_clock_retry(lambda: finish_run(
                    settings, trial.run_id, status="FAILED", error=result["error"],
                ))
            except Exception as tracking_error:
                result["error"] += "; run tracking: " + safe_error(tracking_error, settings)
    return result


def check_tracking(plan, records, tracking):
    if set(tracking) != {trial.run_id for trial in plan} or len(records) != len(plan):
        raise ValueError("Tracked PostgreSQL runs do not match the planned matrix")
    for record in records:
        tracked = tracking[record["run_id"]]
        if (tracked["run_type"] != "BENCHMARK" or tracked["run_status"] != record["status"]
                or tracked["job_status"] != record["status"] or tracked["input_rows"] != record.get("input_rows")
                or tracked["output_rows"] != record.get("output_rows")):
            raise ValueError(f"PostgreSQL tracking disagrees with raw result for {record['run_id']}")


def environment(spark):
    return {
        "python": platform.python_version(), "platform": platform.platform(), "spark": spark.version,
        "spark_master": spark.sparkContext.master,
        "spark_default_parallelism": spark.sparkContext.defaultParallelism,
        "spark_shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "spark_timestamp_type": spark.conf.get("spark.sql.timestampType"),
        "java": spark._jvm.java.lang.System.getProperty("java.version"),
        "scala": spark._jvm.scala.util.Properties.versionNumberString(),
        "hadoop_client": spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
        "iceberg": spark._jvm.org.apache.iceberg.IcebergBuild.fullVersion(),
        "kafka_client": spark._jvm.org.apache.kafka.common.utils.AppInfoParser.getVersion(),
    }


def run_worker(settings, plan, output, benchmark_id, demo_state=None, demo=None):
    reserved = read_json(output / "plan.json", {})
    if (reserved.get("trials") != [asdict(trial) for trial in plan] or reserved.get("benchmark_id") != benchmark_id
            or reserved.get("config_sha256") != digest(settings.config_path)
            or reserved.get("demo_state_sha256") != (digest(demo_state) if demo_state else None)
            or any((output / name).exists() for name in ("raw-results.json", "protected-before.json",
                                                        "protected-after.json", "worker-verification.json"))):
        raise ValueError("Benchmark worker requires a fresh matching host plan and config")
    settings.validate_connections()
    pins = demo["pins"] if demo else PINNED
    report = {
        "protection_passed": False, "tracking_passed": False, "errors": [],
        "data": {
            "source": "UK Power Networks Low Carbon London smart-meter readings, Step 14 pinned Iceberg hourly table",
            "source_limitations": "Step 14 scanned 1,060 CSV rows and used two genuine customer profiles",
            "feature_expansion": "Alternating pinned customers. Repeat each 240-hour history profile to fill each "
                                 "30/60-day fixture; append the matching 24-hour Step 14 replay-day profile. "
                                 "All enlarged customer/time fixtures are generated, with timezone-naive timestamps.",
            "kafka_payload": "Generated JSON with a sequence number, synthetic customer ID and benchmark run ID",
        },
        "measurement": {
            "feature_job": "Wall time includes Spark generation, input count, application feature construction, "
                           "materializing feature counts and sums, and missing-row count. Excludes runner/Spark startup, "
                           "pinned-input reads, tracking, HDFS reporting and teardown. Throughput is ready feature rows / wall seconds.",
            "kafka_producer": "Wall time includes paced payload generation and sends through the last broker ACK; "
                              "excludes topic creation, producer setup/close, offset checks and reporting. Throughput is "
                              "broker-acknowledged messages / wall seconds. Offered rate is the pacing target.",
            "messages_per_trial": MESSAGES_PER_TRIAL,
            "cache_policy": "No application cache or persistence in the workloads; JVM/OS and service caches are untouched.",
            "spark_execution_metrics": "No stage-level metrics collected; feature counts/sums and wall time were measured.",
        },
    }
    if demo:
        report["data"].update(source="Pinned local demo fixture", source_limitations="Profiles come from the local demo; "
                              "the default portable input is generated and is not real meter data.")
    baseline = None
    spark = None
    kafka = None
    records = []
    try:
        print(f"Initializing {benchmark_id}", flush=True)
        spark = create_spark(settings, benchmark_id, read_only=True)
        hdfs = Hdfs(spark, settings, benchmark_id)
        kafka = Kafka(spark, settings)
        check_fresh(existing_run(settings, benchmark_id),
                    any(topic == benchmark_id or topic.startswith(benchmark_id + "--") for topic in kafka.topics()),
                    hdfs.exists(hdfs.namespace))
        baseline = capture(spark, settings, hdfs, kafka, plan, demo)
        write_json(output / "protected-before.json", baseline)
        report["environment"] = environment(spark)
        template, report["data"]["pinned_observations"] = pinned_template(spark, settings, pins)
        # No-overwrite creation also excludes concurrent execution with the same ID in different report directories.
        hdfs.write(f"{hdfs.namespace}/reservation.json", {"benchmark_id": benchmark_id, "trials": len(plan)})
        for trial in plan:
            print(f"Starting {trial.run_id}", flush=True)
            record = run_trial(spark, settings, trial, template, hdfs, kafka, pins)
            records.append(record)
            write_json(output / "raw-results.json", records)
            print(f"{record['status']} {trial.run_id} {record.get('elapsed_wall_seconds', '')} "
                  f"{record.get('error') or ''}", flush=True)
        tracking = read_tracking(settings, [trial.run_id for trial in plan])
        write_json(output / "tracking.json", tracking)
        check_tracking(plan, records, tracking)
        report["tracking_passed"] = True
    except Exception as exc:
        report["errors"].append(safe_error(exc, settings))
    finally:
        if baseline is not None:
            try:
                after = capture(spark, settings, hdfs, kafka, plan, demo)
                write_json(output / "protected-after.json", after)
                assert_protected(baseline, after)
                report["protection_passed"] = True
            except Exception as exc:
                report["errors"].append(safe_error(exc, settings))
        for resource, close in ((kafka, "close"), (spark, "stop")):
            if resource is not None:
                try:
                    getattr(resource, close)()
                except Exception as exc:
                    report["errors"].append(safe_error(exc, settings))
        for error in report["errors"]:
            print(error, flush=True)
        write_json(output / "worker-verification.json", report)
    return 1 if report["errors"] or any(row["status"] != "SUCCESS" for row in records) else 0
