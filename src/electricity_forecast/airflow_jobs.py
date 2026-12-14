"""Validate Airflow inputs and call the same command line used by the Spark runner."""

from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

import yaml

from .contracts import parse_timestamp


def _snapshot_text(value):
    if (type(value) not in (int, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", str(value))
            or int(value) > 2**63 - 1):
        raise ValueError("Snapshot must be a positive int64 string or integer")
    return str(value)


def _clock(value):
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:00:00", value):
        raise ValueError("Source time must be a timezone-naive whole hour in YYYY-MM-DDTHH:00:00 format")
    return parse_timestamp(value).isoformat()


def build_job(command, conf, config_dir):
    common = {"config", "run_id"}
    required = ({"cutoff", "hourly_snapshot_id"} if command == "retrain-model" else {
        "forecast_origin", "history_hourly_snapshot_id", "replay_hourly_snapshot_id",
        "actual_hourly_snapshot_id", "model_version",
    })
    if command not in ("retrain-model", "forecast-generate") or not isinstance(conf, dict):
        raise ValueError("A supported command and JSON object are required")
    if not (required | {"run_id"}) <= conf.keys() <= (required | common):
        raise ValueError("Job configuration contains missing or unsupported fields")
    run_id = conf["run_id"]
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", run_id):
        raise ValueError("run_id must be a safe identifier")
    name = conf.get("config", "local.yaml")
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*\.ya?ml", name):
        raise ValueError("config must name a YAML file in the configured directory")
    config_dir = Path(config_dir).resolve()
    config = (config_dir / name).resolve()
    if config.parent != config_dir:
        raise ValueError("Configuration resolves outside the allowed directory")
    content = config.read_bytes()
    args = [command, "--config", str(config), "--run-id", run_id]
    if command == "retrain-model":
        args += ["--cutoff", _clock(conf["cutoff"]), "--hourly-snapshot-id", _snapshot_text(conf["hourly_snapshot_id"])]
    else:
        yaml_config = yaml.safe_load(content)
        expected = {
            "model_version": yaml_config["model"]["version"],
            "history_hourly_snapshot_id": _snapshot_text(yaml_config["streaming"]["history_hourly_snapshot_id"]),
            "replay_hourly_snapshot_id": _snapshot_text(yaml_config["forecast"]["replay_hourly_snapshot_id"]),
        }
        for key, value in expected.items():
            supplied = conf[key] if key == "model_version" else _snapshot_text(conf[key])
            if not value or supplied != value:
                raise ValueError(f"{key} does not match the configured input")
        args += ["--forecast-origin", _clock(conf["forecast_origin"])]
        if conf["actual_hourly_snapshot_id"] is not None:
            args += ["--actual-hourly-snapshot-id", _snapshot_text(conf["actual_hourly_snapshot_id"])]
    return {"arguments": args, "config_sha256": hashlib.sha256(content).hexdigest()}


def scheduled_forecast_conf(entries, interval_end: datetime):
    """UTC identifies the schedule slot; the entry supplies the original London clock explicitly."""
    if not isinstance(entries, dict) or interval_end is None:
        raise ValueError("Scheduled forecast requires an explicit configuration for its interval")
    item = entries.get(interval_end.isoformat())
    if not isinstance(item, dict):
        raise ValueError("No forecast config is mapped to this scheduled interval")
    return item


def execute_job(job, *, check_only=False):
    args = job["arguments"]
    if hashlib.sha256(Path(args[2]).read_bytes()).hexdigest() != job["config_sha256"]:
        raise ValueError("Job config changed after validation")
    python = os.environ.get("ELECTRICITY_CLI_PYTHON", "/opt/electricity-venv/bin/python")
    env = {**os.environ, "PYTHONPATH": "/opt/electricity/src:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip",
           "PYSPARK_PYTHON": python, "PYSPARK_DRIVER_PYTHON": python}
    argv = [python, "-m", "electricity_forecast.cli", *args]
    if check_only:
        argv.append("--check-only")
    result = subprocess.run(argv, env=env, check=True, text=True, stdout=subprocess.PIPE)
    report = json.loads(result.stdout)
    if not isinstance(report, dict):
        raise ValueError("Electricity CLI did not return job metadata")
    print(json.dumps(report, sort_keys=True), flush=True)
    return report
