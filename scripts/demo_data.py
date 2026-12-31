"""Select and pin existing lakehouse inputs independently of model runs."""

from copy import deepcopy
import hashlib
import json


DATA_STEPS = {"history-load": ("load_history", "bronze_snapshot_id"),
              "history-process": ("process_history", "hourly_snapshot_id"),
              "replay-ingest": ("stream_ingest", "hourly_snapshot_id"),
              "actual-ingest": ("stream_ingest", "hourly_snapshot_id")}


def snapshot_id(value):
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ValueError("Dataset snapshot must be a positive int64")
    if not str(value).isdecimal() or not 0 < int(value) < 2**63:
        raise ValueError("Dataset snapshot must be a positive int64")
    return str(value)


def dataset_reference(state, config):
    """Keep only data provenance; never copy a previous model or nested run state."""
    prepared = state["prepared"]
    for key in ("source", "hdfs", "iceberg"):
        if prepared[key] != config[key]:
            raise ValueError(f"Dataset has incompatible {key}")
    for key in ("date", "end_date", "history_days", "extra_actual_hours"):
        if prepared["demo"][key] != config["demo"][key]:
            raise ValueError(f"Dataset has incompatible demo.{key}")
    data = {key: deepcopy(state[key]) for key in DATA_STEPS}
    loaded, processed = data["history-load"], data["history-process"]
    ids = loaded["customer_ids"]
    count = config["source"]["customer_count"]
    if (not ids or len(ids) != count or len(set(ids)) != count
            or (config["source"]["customer_ids"] and sorted(ids) != sorted(config["source"]["customer_ids"]))):
        raise ValueError("Dataset cohort does not match the requested households")
    if loaded["run_id"] != processed["run_id"]:
        raise ValueError("Dataset history jobs belong to different runs")
    if snapshot_id(loaded["bronze_snapshot_id"]) != snapshot_id(processed["bronze_snapshot_id"]):
        raise ValueError("Dataset history jobs refer to different Bronze snapshots")
    if processed["complete_hours"] != count * config["demo"]["history_days"] * 24 or processed["waiting_hours"] != 0:
        raise ValueError("Dataset historical coverage is incomplete")
    stream = prepared["streaming"]
    cohort = json.dumps(sorted(ids), separators=(",", ":"), ensure_ascii=True).encode()
    if (stream["history_run_id"] != loaded["run_id"]
            or snapshot_id(stream["history_hourly_snapshot_id"]) != snapshot_id(processed["hourly_snapshot_id"])
            or stream["history_cohort_sha256"] != hashlib.sha256(cohort).hexdigest()):
        raise ValueError("Dataset history binding or cohort hash is inconsistent")
    runs = [loaded["run_id"]]
    for phase in ("replay", "actual"):
        row = data[f"{phase}-ingest"]
        if row["history_run_id"] != loaded["run_id"] or row["phase"] != phase:
            raise ValueError(f"Dataset {phase} does not belong to its verified history")
        runs.append(row["run_id"])
    if len(set(runs)) != 3:
        raise ValueError("Dataset history, replay and actual require distinct runs")
    for key, (_, field) in DATA_STEPS.items():
        snapshot_id(data[key][field])
    from run_demo import require_coverage, resolve_dates

    start, end = resolve_dates(config)
    require_coverage(data["replay-ingest"], data["actual-ingest"], count, (end-start).days,
                     config["demo"]["extra_actual_hours"])
    # The original config is needed to validate source/window/storage on later reuse.
    data["prepared"] = {key: deepcopy(prepared[key]) for key in ("source", "hdfs", "iceberg", "demo", "streaming")}
    return data


class DataReuse:
    def select_data(self, phase):
        from run_demo import emit, require

        selection = self.state.get("data_selection")
        explicit = self.reuse_data_from
        if selection is not None:
            require(self.data_mode == "auto" or self.data_mode == selection["mode"],
                    "Keep the original data mode when resuming this run")
            if explicit:
                require(selection.get("state_file") == str(explicit), "Keep the original dataset when resuming")
        elif "registered" in self.state:
            # Preserve the meaning of runs created before dataset reuse was introduced.
            require(not explicit and self.data_mode != "reuse", "An existing ingestion run cannot switch datasets")
            selection = {"mode": "reload"}
        elif self.data_mode == "reload" or (self.data_mode == "auto" and not explicit and self.data["model"]["version"]):
            selection = {"mode": "reload"}
        else:
            candidates = [explicit] if explicit else sorted(
                self.results.glob("*/state.json"), key=lambda p: (p.stat().st_mtime_ns, str(p)), reverse=True)
            selection = None
            for path in candidates:
                if path == self.state_file:
                    continue
                try:
                    reference = dataset_reference(json.loads(path.read_text(encoding="utf-8")), self.data)
                except (KeyError, TypeError, ValueError, RuntimeError, OSError) as exc:
                    if explicit:
                        raise ValueError(f"Cannot reuse dataset from {path}: {exc}") from exc
                    continue
                selection = {"mode": "reuse", "state_file": str(path.resolve()), "data": reference}
                break
            if selection is None:
                require(self.data_mode != "reuse" and not explicit,
                        "No compatible lakehouse dataset found; ingest once with --data-mode reload")
                selection = {"mode": "reload"}
        self.reused_data = None
        if selection["mode"] == "reuse":
            require(phase != "recovery", "Recovery mutates source streams; use an isolated --data-mode reload run")
            require(not self.data["model"]["version"], "Dataset reuse retrains a new model; set model.version to null")
            self.reused_data = dataset_reference(selection["data"], self.data)
        self.services = ("postgres", "namenode", "datanode") if self.reused_data else self.services
        self.save("data_selection", selection)
        emit("data_selected", mode=selection["mode"], source_state=selection.get("state_file"),
             history_run_id=self.reused_data["history-load"]["run_id"] if self.reused_data else self.run + "-history")

    def validate_reused_data(self):
        """Check pinned job metadata, rather than hashing/scanning source CSV again."""
        from run_demo import read_query, require

        for label, (job, field) in DATA_STEPS.items():
            expected = self.reused_data[label]
            snapshot = snapshot_id(expected[field])
            sql = f"""select coalesce((select metrics::text from ops.job_runs
                where run_id=:'run_id' and job_key='{job}' and status='SUCCESS'
                and metrics->>'{field}'='{snapshot}' order by attempt desc limit 1),'null');"""
            actual = json.loads(read_query(sql, expected["run_id"]))
            require(isinstance(actual, dict),
                    f"Pinned {label} input is missing from PostgreSQL; restore its catalog or use --data-mode reload")
            for key in ("run_id", field, "bronze_snapshot_id", "history_run_id", "phase", "customer_ids",
                        "manifest_uri", "cohort_uri", "complete_hours", "waiting_hours"):
                if key in expected:
                    require(str(actual.get(key)) == str(expected[key]), f"Pinned {label} metadata differs: {key}")
