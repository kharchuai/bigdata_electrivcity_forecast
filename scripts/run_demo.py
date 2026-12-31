"""Run the London demo and recover isolated runs through the application CLI."""

from __future__ import annotations

import argparse
from datetime import date, timedelta
import hashlib
import json
import math
from pathlib import Path
import re
import subprocess
import sys
from time import monotonic, sleep

import yaml

from run_demo_history import HistoryPhase
from run_demo_stream import StreamPhase
from run_demo_forecast import ForecastPhase
from run_demo_recovery import RecoveryPhase
from demo_data import DataReuse

ROOT = Path(__file__).resolve().parents[1]
SERVICES = ("postgres", "namenode", "datanode", "kafka")
DB_COMMAND = ("exec", "-T", "postgres", "sh", "-ec",
              'exec psql -X -qAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v "run_id=$1"', "psql")


def emit(event, **data):
    print(json.dumps({"event": event, **data}, sort_keys=True), flush=True)


def compose(*arguments, stdin=None, check=True):
    return subprocess.run(["docker", "compose", *arguments], cwd=ROOT, input=stdin, check=check,
                          encoding="utf-8", stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def read_query(sql, run_id=""):
    return compose(*DB_COMMAND, run_id, stdin=f"begin read only;\n{sql}\nrollback;\n").stdout.strip()


def json_result(path):
    log = path.read_text(encoding="utf-8", errors="replace")
    for start in reversed(list(re.finditer(r"(?m)^\{", log))):
        try:
            result, _ = json.JSONDecoder().raw_decode(log[start.start():])
        except ValueError:
            continue
        if isinstance(result, dict):
            return result
    raise RuntimeError(f"No CLI result in {path.name}")


def wait_for(check, timeout, poll, message):
    deadline = monotonic() + timeout
    while True:
        value = check()
        if value:
            return value
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError(message)
        sleep(min(poll, remaining))


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def resolve_dates(data, day=None, end_day=None):
    demo = data["demo"]
    start = date.fromisoformat(str(day or demo.get("date", "2013-12-31")))
    end = date.fromisoformat(str(end_day or demo.get("end_date", (start + timedelta(days=1)).isoformat())))
    if end <= start:
        raise ValueError("Demo end date must be later than its start")
    return start, end


def require_coverage(replay, actual, num_customers, days, extra_hours):
    for rows, hours in ((replay, num_customers * days * 24), (actual, num_customers * extra_hours)):
        require(rows.get("complete_hours") == hours and rows.get("waiting_hours") == 0,
                "Ingest has not completed all source hours required by the forecast")
        snapshot = str(rows.get("hourly_snapshot_id", ""))
        require(snapshot.isdecimal() and 0 < int(snapshot) < 2**63, "Ingest did not publish a valid hourly snapshot")


def record_sample(phase, inputs, outputs):
    folder = ROOT / "artifacts" / "demo-sample"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{phase}.json"
    path.write_text(json.dumps({"input": inputs, "output": outputs}, indent=2), encoding="utf-8")
    emit("sample_pass", phase=phase, file=str(path), **outputs)


class Demo(DataReuse, HistoryPhase, StreamPhase, ForecastPhase, RecoveryPhase):
    def __init__(self, arguments):
        path = Path(arguments.config).resolve()
        raw = path.read_bytes()
        self.data = yaml.safe_load(raw)
        self.start, self.end = resolve_dates(self.data, arguments.date, arguments.end_date)
        prefix = arguments.run_prefix
        require(re.fullmatch(r"[a-z0-9][a-z0-9-]{0,55}", prefix), "Invalid demo run prefix")
        self.run = f"{prefix}-demo-{self.start}-step14"
        self.results = (ROOT / self.data["demo"].get("artifacts_dir", "artifacts/step14-20261214")).resolve()
        require(self.results.is_relative_to(ROOT / "artifacts"), "Demo artifacts must be under artifacts/")
        self.results.mkdir(parents=True, exist_ok=True)
        self.work = self.results / self.run
        self.work.mkdir(exist_ok=True)
        self.state_file = self.work / "state.json"
        self.source = (ROOT / self.data["source"]["path"]).resolve()
        self.speed = arguments.speed
        self.keep_services = arguments.keep_services
        self.data_mode = arguments.data_mode
        self.reuse_data_from = Path(arguments.reuse_data_from).resolve() if arguments.reuse_data_from else None
        self.reused_data = None
        self.services = SERVICES
        require(math.isfinite(self.speed) and self.speed >= 0, "Speed must be finite and non-negative")
        self.wait = self.data["wait"]
        self.customers = self.data["source"]["customer_count"]
        self.topic = self.run.replace("-", "_")
        self.data["demo"].update(date=self.start.isoformat(), end_date=self.end.isoformat(), execution_id=self.run)
        self.data["kafka"]["topic"] = self.topic
        self.data["source"]["path"] = "/step14-source"
        self.binding = hashlib.sha256(raw + f"{self.start}/{self.end}".encode()).hexdigest()
        self.state = {"binding": self.binding}

    def run_exclusively(self, phase):
        with (self.work / "execution.lock").open("a+b") as lock:
            if lock.tell() == 0:
                lock.write(b"\0")
                lock.flush()
            lock.seek(0)
            if sys.platform == "win32":
                from msvcrt import LK_NBLCK, locking

                locking(lock.fileno(), LK_NBLCK, 1)
            else:
                from fcntl import LOCK_EX, LOCK_NB, flock

                flock(lock.fileno(), LOCK_EX | LOCK_NB)
            if self.state_file.exists():
                self.state = json.loads(self.state_file.read_text(encoding="utf-8"))
            require(self.state["binding"] == self.binding, "This run prefix already has a different demo configuration")
            self.select_data(phase)
            self.run_phase(phase)

    def save(self, key, result):
        self.state[key] = result
        pending = self.state_file.with_suffix(".tmp")
        pending.write_text(json.dumps(self.state, indent=2), encoding="utf-8")
        pending.replace(self.state_file)

    def preflight(self):
        if compose("ps", "-q", "airflow-postgres").stdout.strip():
            paused = compose("exec", "-T", "airflow-postgres", "psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1",
                             "-U", "airflow_metadata", "-d", "airflow_metadata", "-c",
                             "select count(*) from dag where is_paused and dag_id in "
                             "('electricity_training','electricity_hourly_forecast')").stdout.strip()
            require(paused == "2", "Both London Airflow DAGs must be paused before a demo")
        state = compose("ps", "-a", "--format", "json", *self.services).stdout.strip()
        rows = json.loads(state) if state.startswith("[") else [json.loads(line) for line in state.splitlines()]
        if any(not any(row["Service"] == service and row.get("Health") == "healthy" for row in rows)
               for service in self.services):
            compose("up", "-d", "--wait", "--wait-timeout", str(self.wait["readiness_timeout_seconds"]), *self.services)
        expected = read_query("select count(*) from information_schema.tables where (table_schema,table_name) in "
                              "(('ops','runs'),('ops','job_runs'),('ops','forecast_status'),"
                              "('forecast','predictions'),('forecast','actual_hourly'));")
        require(expected == "5", "PostgreSQL application tables are missing")
        registered = compose("exec", "-T", "postgres", "sh", "-ec",
                             'exec psql -X -qAt -v ON_ERROR_STOP=1 -U "$ICEBERG_USER" -d "$ICEBERG_DATABASE" '
                             "-c 'select table_namespace || chr(46) || table_name from public.iceberg_tables'").stdout.splitlines()
        require(set(self.data["iceberg"]["tables"].values()) <= set(registered), "Demo Iceberg tables are missing")
        if self.reused_data:
            self.validate_reused_data()
            return
        kafka = self.data["kafka"]
        tool = ("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092")
        compose(*tool, "--create", "--if-not-exists", "--topic", self.topic, "--partitions", str(kafka["partitions"]),
                "--replication-factor", str(kafka["replication_factor"]))
        topic = compose(*tool, "--describe", "--topic", self.topic).stdout
        require(re.search(rf"PartitionCount:\s*{kafka['partitions']}\b", topic)
                and re.search(rf"ReplicationFactor:\s*{kafka['replication_factor']}\b", topic), "Kafka topic config differs")
        scratch = f"{self.data['hdfs']['root_uri'].rstrip('/')}/step14/{self.run}"
        compose("exec", "-T", "namenode", "hdfs", "dfs", "-mkdir", "-p", scratch)

    def config(self, label, values):
        path = self.work / (label + ".yaml")
        text = yaml.safe_dump(values, sort_keys=True)
        if path.exists():
            require(path.read_text(encoding="utf-8") == text, f"Configuration changed for {label}")
        else:
            path.write_text(text, encoding="utf-8")
        return path.name

    def command(self, label, command, run_id, config, *options):
        mount = f"{self.work}:/step14:ro"
        source_mount = [] if self.reused_data else ["-v", f"{self.source}:/step14-source:ro"]
        return ["docker", "compose", "run", "--rm", "--no-deps", "-T", "--name", f"{self.run}-{label}",
                "-v", mount, *source_mount, "-e", f"KAFKA_TOPIC={self.topic}", "runner", "python3", "-m",
                "electricity_forecast.cli", command, "--config", f"/step14/{config}", "--run-id", run_id, *options]

    def job(self, label, command, run_id, config, *options):
        logfile = self.work / f"{label}.log"
        emit("start", job=command, run_id=run_id, label=label)
        argv = self.command(label, command, run_id, config, *options)
        with logfile.open("wb") as output:
            result = subprocess.run(argv, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)
        if result.returncode:
            if command == "stream-ingest":
                failure_log = self.work / f"{label}-status.log"
                status = self.command(label + "-status", "demo-status", run_id, config, "--error-step", "stream_ingest")
                with failure_log.open("wb") as output:
                    subprocess.run(status, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)
            emit("failed", job=command, run_id=run_id, code=result.returncode, log=str(logfile.relative_to(ROOT)))
            raise RuntimeError(f"{label} failed with exit {result.returncode}. See {logfile.name}")
        metrics = json_result(logfile)
        emit("success", job=command, run_id=run_id, label=label, metrics=metrics)
        return metrics

    def remembered(self, label, command, run_id, config, *options):
        if label not in self.state:
            existing = None
            if command in {"load-history", "process-history", "retrain-model", "stream-replay", "stream-ingest", "forecast-generate"}:
                tracked_run = options[options.index("--job-run-id") + 1] if "--job-run-id" in options else run_id
                key = command.replace("-", "_")
                sql = f"""select coalesce((select metrics::text from ops.job_runs where run_id=:'run_id'
                    and job_key='{key}' and status='SUCCESS' order by attempt desc limit 1),'null');"""
                existing = json.loads(read_query(sql, tracked_run))
            if existing is not None:
                emit("resume", job=command, run_id=run_id, label=label)
            self.save(label, existing if existing is not None else self.job(label, command, run_id, config, *options))
        return self.state[label]

    def register(self):
        if "registered" not in self.state:
            count = read_query("select count(*) from ops.runs where run_id=:'run_id' "
                               "or starts_with(run_id, :'run_id' || '-');", self.run)
            require(count == "0", "Requested run ID already exists; use a fresh run prefix")
            self.remembered("registered", "demo-status", self.run, self.config("base", self.data))

    def run_phase(self, phase):
        if phase == "full" and "registered" in self.state:
            raise RuntimeError("Full demo requires a fresh prefix; resume a failed stage using --phase")
        required = {"stream": {"prepared"}, "forecast": {"replay-ingest", "actual-ingest"}, "recovery": {"forecast"}}
        require(required.get(phase, set()) <= self.state.keys(), "Finish the prerequisite demo phases first")
        try:
            self.preflight()
            self.register()
            if phase in ("full", "history"):
                self.history()
            if phase in ("full", "stream"):
                self.stream()
            if phase in ("full", "forecast"):
                self.forecast()
            if phase == "recovery":
                self.recover()
        except (Exception, KeyboardInterrupt):
            if "registered" in self.state:
                try:
                    self.job(f"error-{phase}", "demo-status", self.run, "base.yaml", "--error-step", phase)
                except (Exception, KeyboardInterrupt) as report_error:
                    emit("error_reporting_failed", message=str(report_error))
            raise
        finally:
            if phase in ("full", "forecast", "recovery") and not self.keep_services:
                compose("stop", *self.services)
                status = compose("ps", "-a", *self.services).stdout
                (self.results / "compose-ps-after-stop.txt").write_text(status, encoding="utf-8")


def main(argv=None, *, phase=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config")
    parser.add_argument("--sample", action="store_true", help="Generate and verify local sample data")
    parser.add_argument("--date")
    parser.add_argument("--end-date")
    parser.add_argument("--run-prefix", default="london")
    stages = (HistoryPhase, StreamPhase, ForecastPhase, RecoveryPhase)
    choices = (phase,) if phase else ("full", *(stage.phase for stage in stages))
    parser.add_argument("--phase", choices=choices, default=phase or "full")
    parser.add_argument("--speed", type=float, default=1)
    parser.add_argument("--keep-services", action="store_true", help="Leave the existing Compose services running")
    parser.add_argument("--data-mode", choices=("auto", "reuse", "reload"), default="auto",
                        help="Reuse compatible HDFS/Iceberg data by default; reload explicitly ingests CSV again")
    parser.add_argument("--reuse-data-from", help="Pin lakehouse inputs from an existing state.json; retrain a new model")
    options = parser.parse_args(argv)
    if not options.sample and not options.config:
        parser.error("--config is required unless using --sample")
    if options.reuse_data_from and options.data_mode == "reload":
        parser.error("--reuse-data-from cannot be combined with --data-mode reload")
    try:
        if options.sample:
            sys.path.insert(0, str(ROOT / "src"))
            sample = {}
            for stage in stages:
                sample = stage.sample(sample)
                if stage.phase == options.phase:
                    break
            return 0
        Demo(options).run_exclusively(options.phase)
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        emit("demo_failed", message=str(exc) if not isinstance(exc, subprocess.CalledProcessError) else
             f"{exc.cmd[0]} failed with exit {exc.returncode}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
