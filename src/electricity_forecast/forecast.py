"""Apply an immutable London model to pinned hourly data and reconcile actuals."""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from datetime import datetime, time, timedelta, timezone
import math
import re
from typing import Any

from .config import Settings
from .contracts import parse_timestamp, target_window
from .features import build_feature_frames
from .metrics import start_run, track_job
from .ml import model_directory
from .storage import StorageError, postgres_connection, read_iceberg
from .stream import StreamPlan, hdfs_json, stream_plan

HOUR = timedelta(hours=1)
HALF_HOUR = HOUR / 2


def forecast_origins(settings: Settings, plan: StreamPlan, selected: datetime | None = None) -> list[datetime]:
    options = settings["forecast"]
    first_time = time.fromisoformat(options["first_origin"])
    first = datetime.combine(plan.window.demo_start.date(), first_time)
    step = timedelta(minutes=options["origin_step_minutes"])
    days = (plan.window.replay_end - plan.window.demo_start).days
    origins = [first + timedelta(days=day) + step * index
               for day in range(days) for index in range(options["origin_count"])]
    if (len(origins) != len(set(origins)) or origins[0] < plan.window.demo_start
            or origins[-1] >= plan.window.replay_end
            or target_window(origins[-1])[1] > plan.window.actual_end):
        raise StorageError("Forecast origins or targets are outside their configured windows")
    if selected is not None:
        if selected not in origins:
            raise StorageError("Forecast origin is outside the configured origin grid")
        return [selected]
    return origins


def _snapshot_id(value: Any) -> int:
    if (not isinstance(value, (str, int)) or not re.fullmatch(r"[1-9][0-9]{0,18}", str(value))
            or int(value) > 2**63 - 1):
        raise StorageError("Forecast requires a positive int64 hourly snapshot ID")
    return int(value)


def _ingest_source(settings: Settings, plan: StreamPlan, source_run: str, phase: str,
                   pinned: int | None = None) -> dict[str, Any]:
    with postgres_connection(settings) as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        row = connection.execute(
            "SELECT config FROM ops.runs WHERE run_id = %s", (source_run,),
        ).fetchone()
        if row is None:
            if phase == "actual":
                return {}
            raise StorageError("Forecast replay run does not exist")
        config = row[0]
        source_stream, stream = config.get("streaming", {}), settings["streaming"]
        history_keys = ("history_run_id", "history_hourly_snapshot_id", "history_cohort_sha256")
        window_keys = ("date", "end_date", "history_days", "extra_actual_hours")
        if (source_stream.get("phase") != phase
                or any(str(source_stream.get(key)) != str(stream[key]) for key in history_keys)
                or any(config.get("demo", {}).get(key) != settings["demo"][key] for key in window_keys)
                or config.get("source") != settings["source"]
                or config.get("iceberg") != settings["iceberg"] or config.get("hdfs") != settings["hdfs"]):
            raise StorageError(f"Forecast {phase} run has incompatible phase, window, cohort or storage")
        job = connection.execute(
            "SELECT metrics FROM ops.job_runs WHERE run_id = %s AND job_key = 'stream_ingest' "
            "AND status = 'SUCCESS' AND metrics->>'hourly_snapshot_id' IS NOT NULL "
            "AND (%s::text IS NULL OR metrics->>'hourly_snapshot_id' = %s) ORDER BY attempt DESC LIMIT 1",
            (source_run, str(pinned) if pinned is not None else None, str(pinned)),
        ).fetchone()
    if job is None:
        if phase == "actual":
            return {}
        raise StorageError("No successful ingest job matches the pinned replay hourly snapshot")
    metrics = job[0]
    if (metrics.get("run_id") != source_run or metrics.get("phase") != phase
            or metrics.get("history_run_id") != plan.history_run_id):
        raise StorageError(f"Forecast {phase} ingest metadata does not match its run")
    _snapshot_id(metrics["hourly_snapshot_id"])
    return metrics


def _validate_model_manifest(manifest: Any, settings: Settings, plan: StreamPlan, version: str) -> None:
    expected = {
        "model_version": version,
        "data_run_id": plan.history_run_id,
        "history_start": plan.window.start.isoformat(),
        "cutoff": plan.window.demo_start.isoformat(),
        "hourly_snapshot_id": plan.hourly_snapshot_id,
        "hourly_table": settings.table("hourly"),
        "cohort_sha256": settings["streaming"]["history_cohort_sha256"],
        "cohort_size": plan.history_cohort_size,
        "algorithm": settings["training"]["algorithm"],
    }
    if not isinstance(manifest, dict):
        raise StorageError("Forecast model manifest must be a JSON object")
    mismatched = [key for key, value in expected.items()
                  if type(manifest.get(key)) is not type(value) or manifest.get(key) != value]
    if mismatched:
        raise StorageError(f"Forecast model manifest does not match: {', '.join(mismatched)}")


def _hourly_scope(frame: Any, plan: StreamPlan, source_run: str,
                  start: datetime, end: datetime) -> Any:
    from pyspark.sql import functions as F

    return frame.where((F.col("run_id") == source_run) & F.col("customer_id").isin(*plan.customers)
                       & (F.col("hour_start") >= start) & (F.col("hour_start") < end))


def _power(value: Any, label: str, key: tuple) -> float:
    if value is None or not math.isfinite(value) or value < 0:
        raise StorageError(f"Invalid {label} power at {key}: {value!r}")
    return float(value)


def _prediction_values(rows: list[Any], diagnostics: dict | None = None) -> dict[tuple, float]:
    """Bound finite model outputs to consumption's domain and record the adjustment."""
    if diagnostics is None:
        diagnostics = {}
    diagnostics.update(prediction_postprocessing="clip_zero_v1", clipped_negative_predictions=0,
                       minimum_raw_prediction_kw=None, clipped_prediction_examples=[])
    predicted = {}
    for row in rows:
        key = (row.customer_id, row.forecast_origin)
        if key in predicted:
            raise StorageError(f"The model returned duplicate predictions at {key}")
        raw = row.prediction
        if raw is None or not math.isfinite(raw):
            raise StorageError(f"Invalid prediction power at {key}: {raw!r}")
        raw = float(raw)
        minimum = diagnostics["minimum_raw_prediction_kw"]
        diagnostics["minimum_raw_prediction_kw"] = raw if minimum is None else min(minimum, raw)
        predicted[key] = _power(max(0.0, raw), "prediction", key)
        if raw < 0:
            diagnostics["clipped_negative_predictions"] += 1
            if len(diagnostics["clipped_prediction_examples"]) < 20:
                diagnostics["clipped_prediction_examples"].append({
                    "customer_id": row.customer_id, "forecast_origin": row.forecast_origin.isoformat(),
                    "raw_prediction_kw": raw, "predicted_kw": predicted[key],
                })
    return predicted


def _collect_actuals(frame: Any, snapshot: int, targets: set[datetime]) -> dict[tuple, tuple]:
    from pyspark.sql import functions as F

    rows = frame.where(F.col("hour_start").isin(*sorted(targets))).select(
        "customer_id", "hour_start", "hour_end", "hourly_avg_kw", "sample_count", "status", "missing_intervals",
    ).collect()
    actuals = {}
    for row in rows:
        key = (row.customer_id, row.hour_start)
        end = row.hour_start + HOUR
        slots = {row.hour_start + HALF_HOUR, end}
        missing = set(row.missing_intervals or [])
        if key in actuals or row.hour_end != end or not missing.issubset(slots):
            raise StorageError(f"Invalid or duplicate actual hour at {key}")
        if row.status == "COMPLETE" and row.sample_count == 2 and not missing:
            actuals[key] = (_power(row.hourly_avg_kw, "actual", key), (), snapshot)
        elif (row.status == "WAITING_FOR_DATA" and row.sample_count in (0, 1)
              and row.hourly_avg_kw is None and len(missing) == 2 - row.sample_count):
            actuals[key] = (None, tuple(sorted(missing)), snapshot)
        else:
            raise StorageError(f"Actual hour violates the Silver completeness contract at {key}")
    return actuals


def _evaluate(spark: Any, settings: Settings, plan: StreamPlan, origins: list[datetime], model: Any,
              history: Any, replay: Any, extra: Any | None, snapshots: dict[str, int], *,
              prediction_diagnostics: dict | None = None) -> tuple:
    from pyspark.sql import functions as F

    keys = [(customer, origin) for customer in plan.customers for origin in origins]
    frame = spark.createDataFrame([(plan.run_id, *key) for key in keys],
                                  "run_id STRING, customer_id STRING, forecast_origin TIMESTAMP_NTZ")
    hourly_columns = "customer_id", "hour_start", "hourly_avg_kw", "sample_count", "status"
    inputs = (history.select(*hourly_columns).unionByName(replay.select(*hourly_columns))
              .withColumn("run_id", F.lit(plan.run_id)))
    created_at = datetime.now(timezone.utc).replace(tzinfo=None)
    ready, missing = build_feature_frames(inputs, frame, settings, created_at=created_at,
                                          source_snapshots={"hourly": snapshots["hourly_history_snapshot_id"], **snapshots})
    absent = {(row.customer_id, row.forecast_origin): (row.reason, row.missing_intervals)
              for row in missing.collect()}
    predicted = _prediction_values(
        model.transform(ready).select("customer_id", "forecast_origin", "prediction").collect(),
        prediction_diagnostics,
    )
    if predicted.keys() & absent.keys() or predicted.keys() | absent.keys() != set(keys):
        raise StorageError("Model predictions and missing features do not account for all forecast origins")

    targets = {target_window(origin)[0] for origin in origins}
    actuals = _collect_actuals(replay, snapshots["hourly_replay_snapshot_id"], targets)
    if extra is not None:
        actuals.update(_collect_actuals(extra, snapshots["hourly_actual_snapshot_id"], targets))
    prediction_sources = {key: str(snapshots[key]) for key in
                          ("hourly_history_snapshot_id", "hourly_replay_snapshot_id")}
    version = settings["model"]["version"]
    predictions, observations, statuses, errors = [], [], [], []
    for customer, origin in keys:
        key = customer, origin
        start, end = target_window(origin)
        actual, missing_slots, snapshot = actuals.get((customer, start), (None, (start + HALF_HOUR, end), None))
        if actual is not None:
            observations.append((customer, start, end, actual, 2, settings.table("hourly"), snapshot))
        if key in absent:
            reason, slots = absent[key]
            status = "MISSING_FEATURES"
        else:
            value = predicted[key]
            predictions.append((customer, origin, start, end, version, value, None, created_at, prediction_sources))
            if actual is None:
                status, reason, slots = "WAITING_FOR_DATA", "MISSING_ACTUAL_INTERVALS", list(missing_slots)
            else:
                status, reason, slots = "GENERATED", None, []
                errors.append(value - actual)
        statuses.append((customer, origin, start, end, status, reason, slots))
    return predictions, observations, statuses, errors


def _write_results(settings: Settings, run_id: str, predictions: list, actuals: list, statuses: list) -> dict:
    from psycopg.types.json import Jsonb

    with postgres_connection(settings) as connection, connection.cursor() as cursor:
        connection.execute("SELECT run_id FROM ops.runs WHERE run_id = %s FOR UPDATE", (run_id,))
        cursor.executemany(
            "INSERT INTO forecast.predictions (run_id, customer_id, forecast_origin, target_start, target_end, "
            "model_version, predicted_kw, baseline_kw, generated_at, source_snapshots) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            [(run_id, *row[:-1], Jsonb(row[-1])) for row in predictions],
        )
        new_predictions = cursor.rowcount
        stored_predictions = set(
            (tuple(row[:-1]), tuple(sorted(row[-1].items()))) for row in connection.execute(
                "SELECT customer_id, forecast_origin, target_start, target_end, model_version, predicted_kw, "
                "baseline_kw, source_snapshots FROM forecast.predictions WHERE run_id = %s", (run_id,),
            )
        )
        expected_predictions = {(row[:-2], tuple(sorted(row[-1].items()))) for row in predictions}
        if stored_predictions != expected_predictions:
            raise StorageError("Existing prediction rows differ from the pinned forecast results")

        cursor.executemany(
            "INSERT INTO forecast.actual_hourly (run_id, customer_id, hour_start, hour_end, actual_kw, "
            "sample_count, source_table, source_snapshot_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT DO NOTHING", [(run_id, *row) for row in actuals],
        )
        new_actuals = cursor.rowcount
        # A later actual snapshot may add hours. Existing complete observations retain their first snapshot.
        stored_actuals = set(connection.execute(
            "SELECT customer_id, hour_start, hour_end, actual_kw, sample_count, source_table "
            "FROM forecast.actual_hourly WHERE run_id = %s", (run_id,),
        ))
        if stored_actuals != {row[:-1] for row in actuals}:
            raise StorageError("Existing actual rows differ from the complete hourly observations")

        cursor.executemany(
            "INSERT INTO ops.forecast_status AS t (run_id, customer_id, forecast_origin, target_start, target_end, "
            "status, reason, missing_intervals) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (run_id, customer_id, forecast_origin) DO UPDATE SET status = EXCLUDED.status, "
            "reason = EXCLUDED.reason, missing_intervals = EXCLUDED.missing_intervals, updated_at = LOCALTIMESTAMP "
            "WHERE t.status <> 'GENERATED' AND (t.status, t.reason, t.missing_intervals) "
            "IS DISTINCT FROM (EXCLUDED.status, EXCLUDED.reason, EXCLUDED.missing_intervals)",
            [(run_id, *row) for row in statuses],
        )
        return {"new_predictions": new_predictions, "new_actuals": new_actuals, "changed_statuses": cursor.rowcount}


def generate_forecast(spark: Any, settings: Settings, run_id: str, *, forecast_origin: str | None = None,
                      actual_hourly_snapshot_id: str | None = None, check_only: bool = False) -> dict[str, Any]:
    from pyspark.ml import PipelineModel

    selected = None if forecast_origin is None else parse_timestamp(forecast_origin)
    if selected is not None:
        target_window(selected)
        # Bind the origin and the optional actual snapshot to the immutable run configuration.
        operation = {"forecast_origin": selected.isoformat(), "actual_hourly_snapshot_id": actual_hourly_snapshot_id}
        settings = replace(settings, data={**settings.data, "forecast_job": operation})
    elif actual_hourly_snapshot_id is not None:
        raise StorageError("An explicit actual snapshot requires a single forecast origin")
    plan = stream_plan(spark, settings, run_id)
    origins = forecast_origins(settings, plan, selected)
    config = settings["forecast"]
    replay_run, actual_run = config.get("replay_run_id"), config.get("actual_run_id")
    run_ids = (run_id, plan.history_run_id, replay_run, actual_run)
    if (any(not isinstance(value, str) or not value for value in run_ids) or len(set(run_ids)) != len(run_ids)):
        raise StorageError("Forecast, history, replay and extra actual require distinct run IDs")
    version = settings["model"]["version"]
    if not isinstance(version, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", version):
        raise StorageError("Forecast requires an explicit immutable model.version")
    snapshots = {"hourly_history_snapshot_id": plan.hourly_snapshot_id,
                 "hourly_replay_snapshot_id": _snapshot_id(config.get("replay_hourly_snapshot_id"))}
    replay_ingest = _ingest_source(settings, plan, replay_run, "replay", snapshots["hourly_replay_snapshot_id"])
    actual_ingest = {}
    actual_pin_value = actual_hourly_snapshot_id if actual_hourly_snapshot_id is not None else config.get("actual_hourly_snapshot_id")
    if selected is None or actual_pin_value is not None:
        actual_pin = None if actual_pin_value is None else _snapshot_id(actual_pin_value)
        actual_ingest = _ingest_source(settings, plan, actual_run, "actual", actual_pin)
        if actual_pin is not None and not actual_ingest:
            raise StorageError("No successful ingest matches the pinned actual hourly snapshot")
    if actual_ingest:
        snapshots["hourly_actual_snapshot_id"] = _snapshot_id(actual_ingest["hourly_snapshot_id"])

    model_uri = f"{model_directory(settings)}/{version}"
    if check_only:
        _validate_model_manifest(hdfs_json(spark, f"{model_uri}/manifest.json"), settings, plan, version)
        for snapshot in snapshots.values():
            read_iceberg(spark, settings.table("hourly"), snapshot)
        return {"run_id": run_id, "model_version": version, "origin_times": len(origins),
                "source_snapshots": {key: str(value) for key, value in snapshots.items()}}

    start_run(settings, run_id)
    with track_job(settings, run_id, "forecast_generate",
                   source_snapshots={key: str(value) for key, value in snapshots.items()}) as job:
        metrics = {"run_id": run_id, "history_run_id": plan.history_run_id, "replay_run_id": replay_run,
                   "actual_run_id": actual_run, "model_version": version,
                   "source_snapshots": {key: str(value) for key, value in snapshots.items()},
                   "replay_readings_snapshot_id": replay_ingest.get("readings_snapshot_id"),
                   "actual_readings_snapshot_id": actual_ingest.get("readings_snapshot_id"),
                   "kafka_offsets": actual_ingest.get("kafka_offsets", {}), "checkpoint": actual_ingest.get("checkpoint")}
        job["metrics"] = metrics
        if selected is not None:
            metrics["forecast_origin"] = selected.isoformat()
        _validate_model_manifest(hdfs_json(spark, f"{model_uri}/manifest.json"), settings, plan, version)
        model = PipelineModel.load(model_uri)
        job["input_rows"] = len(origins) * len(plan.customers)
        settings_features = settings["features"]
        lookback = max(timedelta(hours=settings_features["rolling_hours"]),
                       timedelta(days=settings_features["previous_day_lag_days"], hours=-1),
                       timedelta(days=settings_features["previous_week_lag_days"], hours=-1))
        table = settings.table("hourly")
        window = plan.window
        history = _hourly_scope(read_iceberg(spark, table, plan.hourly_snapshot_id), plan, plan.history_run_id,
                                max(window.start, origins[0] - lookback), window.demo_start)
        replay = _hourly_scope(read_iceberg(spark, table, snapshots["hourly_replay_snapshot_id"]), plan, replay_run,
                               window.demo_start, window.replay_end)
        extra = None
        if actual_ingest:
            extra = _hourly_scope(read_iceberg(spark, table, snapshots["hourly_actual_snapshot_id"]), plan, actual_run,
                                  window.replay_end, window.actual_end)
        predictions, observations, statuses, errors = _evaluate(
            spark, settings, plan, origins, model, history, replay, extra, snapshots,
            prediction_diagnostics=metrics,
        )
        counts = Counter(row[4] for row in statuses)
        matched = len(errors)
        metrics.update(origin_times=len(origins), origins_evaluated=len(statuses), customers=len(plan.customers),
                       predictions=len(predictions), complete_actuals=len(observations), status_counts=dict(counts),
                       matched=matched, mae_kw=math.fsum(abs(error) / matched for error in errors) if errors else None,
                       rmse_kw=math.hypot(*(error / math.sqrt(matched) for error in errors)) if errors else None)
        metrics.update(_write_results(settings, run_id, predictions, observations, statuses))
        job["output_rows"] = len(predictions)
    return metrics
