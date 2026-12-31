"""Read-only fingerprints for the baseline and a benchmark-only HDFS writer."""

import hashlib
import json

from electricity_forecast.storage import current_snapshot_id, postgres_connection

from run_benchmark import PINNED


FORECAST_RUNS = {
    "step11": ("london-forecast-20131231-step11", 1200),
    "step13": ("london-forecast-20131231-step13-01", 50),
    "step14": ("london-demo-2013-12-31-step14-forecast", 48),
}
CHECKPOINTS = ("london-stream-20131231-step10", "london-stream-20131231-step11-actual",
               "london-demo-2013-12-31-step14-actual")
MODEL14 = "spark_xgboost-20131231T000000-s6102591171771932134-06b3fdfb"
TABLES = ("forecast.predictions", "forecast.actual_hourly", "ops.forecast_status", "ops.runs", "ops.job_runs")
BASELINE_TOPIC = "london_demo_2013_12_31_step14"


def sha256(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def assert_protected(before, after):
    diffs = [key for key in sorted(before.keys() | after.keys()) if before.get(key) != after.get(key)]
    if diffs:
        raise ValueError(f"Protected baseline fingerprints changed: {', '.join(diffs)}")


def existing_run(settings, benchmark_id):
    with postgres_connection(settings) as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        return connection.execute("SELECT EXISTS(SELECT 1 FROM ops.runs WHERE run_id = %s OR starts_with(run_id, %s))",
                                  (benchmark_id, benchmark_id + "--")).fetchone()[0]


def postgres_state(settings, trial_ids, demo=None):
    forecast_runs = {"step14": (demo["forecast"], 48)} if demo else FORECAST_RUNS
    model_version = demo["model_version"] if demo else MODEL14
    demo_run = demo["run"] if demo else "london-demo-2013-12-31-step14"
    with postgres_connection(settings) as connection:
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        tables = {}
        for table in TABLES:
            # Ignore only authorized run/job tracking. Forecast tables must be unchanged in full.
            excluded = trial_ids if table in ("ops.runs", "ops.job_runs") else []
            rows = connection.execute(f"SELECT to_jsonb(row_data)::text FROM {table} row_data "
                                      'WHERE run_id <> ALL(%s) ORDER BY to_jsonb(row_data)::text COLLATE "C"',
                                      (excluded,)).fetchall()
            tables[table] = {"rows": len(rows), "sha256": sha256([row[0] for row in rows])}
        views = {f"{schema}.{name}": sha256(definition) for schema, name, definition in connection.execute(
            "SELECT schemaname, viewname, definition FROM pg_views "
            "WHERE schemaname NOT IN ('pg_catalog', 'information_schema') "
            "UNION ALL SELECT schemaname, matviewname, definition FROM pg_matviews "
            "WHERE schemaname NOT IN ('pg_catalog', 'information_schema')"
        )}
        if not {"forecast_errors", "forecast_metrics_daily"}.issubset({name.split(".")[-1] for name in views}):
            raise ValueError("Expected baseline dbt views are missing")
        forecasts = {}
        for step, (run_id, count) in forecast_runs.items():
            row_counts = {label: connection.execute(f"SELECT count(*) FROM {table} WHERE run_id = %s", (run_id,)).fetchone()[0]
                          for label, table in zip(("predictions", "actuals", "statuses"), TABLES)}
            if set(row_counts.values()) != {count}:
                raise ValueError(f"Unexpected {step} baseline counts: {row_counts}")
            source_snapshots = connection.execute(
                "SELECT DISTINCT source_snapshots FROM forecast.predictions WHERE run_id = %s ORDER BY 1", (run_id,)
            ).fetchall()
            status_counts = dict(connection.execute("SELECT status, count(*) FROM ops.forecast_status WHERE run_id = %s "
                                                    "GROUP BY status", (run_id,)).fetchall())
            models = sorted(row[0] for row in connection.execute(
                "SELECT DISTINCT model_version FROM forecast.predictions WHERE run_id = %s", (run_id,)))
            actual_snapshots = {str(snapshot): rows for snapshot, rows in connection.execute(
                "SELECT source_snapshot_id, count(*) FROM forecast.actual_hourly WHERE run_id = %s "
                "GROUP BY source_snapshot_id", (run_id,))}
            wrong_window = connection.execute(
                "SELECT count(*) FROM forecast.predictions WHERE run_id = %s AND "
                "(target_start <> forecast_origin + interval '1 hour' OR target_end <> target_start + interval '1 hour')",
                (run_id,),
            ).fetchone()[0]
            forecasts[step] = {"run_id": run_id, **row_counts, "status_counts": status_counts, "model_versions": models,
                               "prediction_source_snapshots": [{k: str(v) for k, v in row[0].items()}
                                                               for row in source_snapshots],
                               "actual_source_snapshots": actual_snapshots, "wrong_window": wrong_window}
        if (forecasts["step14"]["model_versions"] != [model_version] or forecasts["step14"]["wrong_window"] != 0
                or forecasts["step14"]["status_counts"] != {"GENERATED": 48}):
            raise ValueError("Step 14 model, GENERATED results or forecast windows differ from the accepted baseline")
        model = connection.execute(
            "SELECT metrics->>'model_version', metrics->>'model_uri', metrics->'promoted' FROM ops.job_runs "
            "WHERE run_id = %s AND job_key = 'retrain_model' "
            "AND status = 'SUCCESS' ORDER BY attempt DESC LIMIT 1", (f"{demo_run}-training",),
        ).fetchone()
        forecast = forecasts["step14"]
        pins = demo["pins"] if demo else PINNED
        wanted = {f"hourly_{key}_snapshot_id": str(value[1]) for key, value in pins.items()}
        forecast_job = connection.execute(
            "SELECT source_snapshots FROM ops.job_runs WHERE run_id = %s "
            "AND job_key = 'forecast_generate' AND status = 'SUCCESS' ORDER BY attempt DESC LIMIT 1", (forecast["run_id"],),
        ).fetchone()
        prediction_pins = {key: val for key, val in wanted.items() if key != "hourly_actual_snapshot_id"}
        actual_pins = {wanted["hourly_replay_snapshot_id"]: 46, wanted["hourly_actual_snapshot_id"]: 2}
        if (not model or model[0] != model_version or model[2] is not False
                or not forecast_job or forecast_job[0] != wanted
                or forecast["prediction_source_snapshots"] != [prediction_pins]
                or forecast["actual_source_snapshots"] != actual_pins):
            raise ValueError("Step 14 forecast source pins or unpromoted model tracking differ from the accepted baseline")
        forecast["forecast_job_source_snapshots"] = forecast_job[0]
        forecast["training_model"] = {"version": model[0], "uri": model[1], "promoted": model[2]}
        return {"tables": tables, "dbt_views": views, "forecasts": forecasts,
                "postgres_version": connection.execute("SHOW server_version").fetchone()[0]}


def read_tracking(settings, trial_ids):
    with postgres_connection(settings) as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        return {run_id: {"run_type": run_type, "run_status": run_status, "job_status": job_status,
                         "input_rows": inputs, "output_rows": outputs, "source_snapshots": snapshots}
                for run_id, run_type, run_status, job_status, inputs, outputs, snapshots in connection.execute(
                    "SELECT r.run_id, run_type, r.status, j.status, input_rows, output_rows, source_snapshots "
                    "FROM ops.runs r LEFT JOIN ops.job_runs j USING(run_id) WHERE r.run_id = ANY(%s)", (trial_ids,)
                )}


class Hdfs:
    def __init__(self, spark, settings, benchmark_id):
        self.jvm = spark._jvm
        self.hadoop = spark.sparkContext._jsc.hadoopConfiguration()
        self.root = settings.hdfs_root
        self.namespace = f"{self.root}/benchmark/{benchmark_id}"

    def filesystem(self, uri):
        path = self.jvm.org.apache.hadoop.fs.Path(uri)
        return path.getFileSystem(self.hadoop), path

    def exists(self, uri):
        fs, path = self.filesystem(uri)
        return fs.exists(path)

    def manifest(self, uri):
        fs, path = self.filesystem(uri)
        stream = fs.open(path)
        try:
            return json.loads(self.jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
        finally:
            stream.close()

    def write(self, uri, value):
        if not uri.startswith(self.namespace + "/") or any(part in (".", "..") for part in uri.split("/")):
            raise ValueError("HDFS writes must stay inside the isolated benchmark namespace")
        fs, path = self.filesystem(uri)
        stream = fs.create(path, False)
        try:
            stream.write(bytearray(json.dumps(value, allow_nan=False).encode("utf-8")))
        finally:
            stream.close()

    def fingerprint(self, uri):
        fs, path = self.filesystem(uri)
        if not fs.exists(path):
            raise ValueError(f"Protected HDFS location is missing: {uri}")
        files = fs.listFiles(path, True)
        entries = []
        while files.hasNext():
            status = files.next()
            file_path = status.getPath()
            checksum = fs.getFileChecksum(file_path)
            if checksum is None:
                # Some Spark checkpoint files are stored with checksum type NONE.
                stream = fs.open(file_path)
                try:
                    checksum = "SHA-256:" + self.jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream)
                finally:
                    stream.close()
            entries.append((str(file_path), status.getLen(), str(checksum)))
        return {"files": len(entries), "sha256_paths_lengths_checksums": sha256(sorted(entries))}


def capture(spark, settings, hdfs, kafka, plan, demo=None):
    pg = postgres_state(settings, [trial.run_id for trial in plan], demo)
    root = settings.hdfs_root
    step13_root = root.rsplit("/", 1)[0] + "/electricity-step13-20261214"
    protected_paths = [f"{root}/models", f"{root}/step14", f"{root}/checkpoints", f"{root}/source"]
    demo_run = demo["run"] if demo else "london-demo-2013-12-31-step14"
    model_version = demo["model_version"] if demo else MODEL14
    if not demo or hdfs.exists(f"{step13_root}/models"):
        protected_paths.append(f"{step13_root}/models")
    checkpoints = tuple(demo["pins"][phase][0] for phase in ("replay", "actual")) if demo else CHECKPOINTS
    checkpoint_paths = [f"{root}/checkpoints/{identifier}/ingest" for identifier in checkpoints]
    protected_paths += checkpoint_paths
    step14_model = f"{root}/step14/{demo_run}/models/low_carbon_london/{model_version}"
    if demo and demo["model_uri"] != step14_model:
        raise ValueError("Demo model in state.json is outside its expected HDFS location")
    protected_paths.append(step14_model)
    hdfs_state = {uri: hdfs.fingerprint(uri) for uri in protected_paths}
    if any(not hdfs_state[uri]["files"] for uri in checkpoint_paths + [step14_model]):
        raise ValueError("A protected checkpoint or model directory is empty")
    topics = kafka.offsets(kafka.topics(), exclude={trial.topic for trial in plan if trial.topic})
    demo_topic = demo["topic"] if demo else BASELINE_TOPIC
    if demo_topic not in topics or settings["kafka"]["topic"] not in topics:
        raise ValueError("Required baseline Kafka topics are missing")
    manifests = {"step14": step14_model, **{step: f"{root}/models/low_carbon_london/{data['model_versions'][0]}"
                                         for step, data in pg["forecasts"].items() if step != "step14"}}
    model_references = {}
    for label, uri in manifests.items():
        manifest = hdfs.manifest(f"{uri}/manifest.json")
        if manifest["model_version"] not in pg["forecasts"][label]["model_versions"]:
            raise ValueError(f"Unexpected {label} HDFS model version")
        model_references[label] = {"uri": uri, "version": manifest["model_version"],
                                   "manifest_sha256": sha256(manifest)}
    tracked_model = pg["forecasts"]["step14"]["training_model"]
    if tracked_model["uri"] != step14_model:
        raise ValueError("Step 14 tracked model URI differs from its protected artifact")
    model_references["step14"]["promoted"] = tracked_model["promoted"]
    snapshots = {label: current_snapshot_id(spark, settings.table(label)) for label in settings["iceberg"]["tables"]}
    return {"postgres": pg, "hdfs": hdfs_state, "kafka_topic_offsets": topics, "kafka_group_offsets": kafka.group_offsets(),
            "iceberg_current_snapshots": {label: None if snap is None else str(snap) for label, snap in snapshots.items()},
            "references": {"checkpoints": checkpoint_paths, "models": model_references}}
