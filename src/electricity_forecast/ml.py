"""Time-based dataset preparation and CPU gradient-boosting estimators."""

from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import re
from typing import Any

from .contracts import parse_timestamp


def _split_boundaries(settings: Any, cutoff: datetime) -> dict[str, Any]:
    if not isinstance(cutoff, datetime) or cutoff.tzinfo is not None or any(
        (cutoff.minute, cutoff.second, cutoff.microsecond)
    ):
        raise ValueError("cutoff must be a timezone-naive whole-hour datetime")
    training = settings["training"]
    warmup_days, train_days, validation_days, test_days = (
        training[key] for key in ("warmup_days", "train_days", "validation_days", "test_days")
    )
    history_days = settings["demo"]["history_days"]
    if history_days != warmup_days + train_days + validation_days + test_days:
        raise ValueError("history_days must equal warmup + train + validation + test")

    history_start = cutoff - timedelta(days=history_days)
    train_start = history_start + timedelta(days=warmup_days)
    validation_start = train_start + timedelta(days=train_days)
    test_start = validation_start + timedelta(days=validation_days)
    if test_start + timedelta(days=test_days) != cutoff:
        raise ValueError("Training split windows do not end at cutoff")
    first_validation_origin = validation_start - timedelta(hours=1)
    first_test_origin = test_start - timedelta(hours=1)
    return {
        "history_start": history_start,
        "train_start": train_start,
        "validation_start": validation_start,
        "test_start": test_start,
        "cutoff": cutoff,
        "first_validation_origin": first_validation_origin,
        "first_test_origin": first_test_origin,
        "nominal_target_hours": {
            "train": int((first_validation_origin - train_start).total_seconds() // 3600),
            "validation": int((first_test_origin - validation_start).total_seconds() // 3600),
            "test": int((cutoff - test_start).total_seconds() // 3600),
        },
    }


def build_estimator(algorithm: str, params: dict[str, Any], *, validation_col: str) -> Any:
    """Create one of the two planned CPU estimators with validation stopping."""
    if not isinstance(validation_col, str) or not validation_col.strip():
        raise ValueError("validation_col must be a nonempty column name")
    if not isinstance(params, dict):
        raise ValueError("params must be a mapping")

    if algorithm == "spark_gbt":
        allowed = {"maxDepth", "maxIter", "minInstancesPerNode"}
        if set(params) - allowed:
            raise ValueError(f"Unsupported spark_gbt parameters: {sorted(set(params) - allowed)}")
        options = {"maxDepth": 5, "maxIter": 300, "minInstancesPerNode": 5}
        options.update(params)
        bounds = {"maxDepth": (3, 6), "maxIter": (50, 300), "minInstancesPerNode": (2, 20)}
        for key, (minimum, maximum) in bounds.items():
            value = options[key]
            if type(value) is not int or not minimum <= value <= maximum:
                raise ValueError(f"{key} must be an integer in [{minimum}, {maximum}]")
        from pyspark.ml.regression import GBTRegressor

        return GBTRegressor(
            featuresCol="features", labelCol="label", validationIndicatorCol=validation_col,
            validationTol=0.001, stepSize=0.03, lossType="absolute", seed=42, **options,
        )

    if algorithm == "spark_xgboost":
        allowed = {"max_depth", "min_child_weight", "reg_lambda"}
        if set(params) - allowed:
            raise ValueError(f"Unsupported spark_xgboost parameters: {sorted(set(params) - allowed)}")
        options = {"max_depth": 6, "min_child_weight": 5.0, "reg_lambda": 1.0}
        options.update(params)
        max_depth = options["max_depth"]
        if type(max_depth) is not int or not 3 <= max_depth <= 8:
            raise ValueError("max_depth must be an integer in [3, 8]")
        for key, (minimum, maximum) in {"min_child_weight": (1.0, 20.0), "reg_lambda": (0.001, 10.0)}.items():
            value = options[key]
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f"{key} must be a finite number in [{minimum}, {maximum}]")
            if not minimum <= value <= maximum:
                raise ValueError(f"{key} must be a finite number in [{minimum}, {maximum}]")
        from xgboost.spark import SparkXGBRegressor

        return SparkXGBRegressor(
            features_col="features", label_col="label", validation_indicator_col=validation_col,
            device="cpu", tree_method="hist", n_estimators=2000, learning_rate=0.03,
            eval_metric="mae", early_stopping_rounds=100, num_workers=1, random_state=42,
            **options,
        )

    raise ValueError(f"Unsupported gradient boosting estimator: {algorithm}")


def _history_cohort(settings: Any, data_run_id: str) -> list[str]:
    from .storage import StorageError, postgres_connection

    if not isinstance(data_run_id, str) or not data_run_id.strip():
        raise ValueError("data_run_id must be a nonempty string")
    with postgres_connection(settings) as connection:
        row = connection.execute(
            "SELECT r.config, j.metrics FROM ops.runs r "
            "JOIN ops.job_runs j ON j.run_id = r.run_id "
            "WHERE r.run_id = %s AND j.job_key = 'load_history' AND j.status = 'SUCCESS' "
            "ORDER BY j.attempt DESC LIMIT 1",
            (data_run_id,),
        ).fetchone()
    if row is None:
        raise StorageError("Training requires a successful load_history job for data_run_id")
    run_config, metrics = row
    cohort = metrics.get("customer_ids") if isinstance(metrics, dict) else None
    expected_count = run_config.get("source", {}).get("customer_count") if isinstance(run_config, dict) else None
    if (metrics.get("run_id") != data_run_id or not isinstance(cohort, list) or not cohort
            or len(cohort) != expected_count or len(set(cohort)) != len(cohort)
            or any(not isinstance(customer, str) or not customer for customer in cohort)):
        raise StorageError("load_history cohort metadata is missing or inconsistent")
    return sorted(cohort)


def prepare_training_data(
    spark: Any,
    settings: Any,
    data_run_id: str,
    *,
    cutoff: str | datetime,
    hourly_snapshot_id: int,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build leakage-safe train/validation/test frames from one hourly snapshot."""
    from pyspark.sql import functions as F

    from .features import build_feature_frames
    from .storage import read_iceberg

    if type(hourly_snapshot_id) is not int or hourly_snapshot_id <= 0:
        raise ValueError("hourly_snapshot_id must be a positive integer")
    cutoff = parse_timestamp(cutoff) if isinstance(cutoff, str) else cutoff
    boundaries = _split_boundaries(settings, cutoff)
    customers = _history_cohort(settings, data_run_id)
    hourly = read_iceberg(spark, settings.table("hourly"), hourly_snapshot_id).where(
        (F.col("run_id") == data_run_id)
        & (F.col("hour_start") >= F.lit(boundaries["history_start"]).cast("timestamp_ntz"))
        & (F.col("hour_start") < F.lit(cutoff).cast("timestamp_ntz"))
    )

    target_hours = int((cutoff - boundaries["train_start"]).total_seconds() // 3600)
    targets = spark.range(target_hours).select(
        (F.lit(boundaries["train_start"]).cast("timestamp_ntz")
         + F.expr("id * INTERVAL 1 HOUR")).alias("target_start")
    )
    cohort = spark.createDataFrame(
        [(data_run_id, customer) for customer in customers], "run_id STRING, customer_id STRING",
    )
    origins = cohort.crossJoin(targets).select(
        "run_id", "customer_id",
        (F.col("target_start") - F.expr("INTERVAL 1 HOUR")).alias("forecast_origin"),
    )
    ready, _ = build_feature_frames(
        hourly, origins, settings, source_snapshots={"hourly": hourly_snapshot_id},
        created_at=datetime.now(),
    )
    invalid_labels = hourly.where(
        (F.col("status") == "COMPLETE") & (
            F.col("hourly_avg_kw").isNull() | (F.col("sample_count") != 2)
            | F.isnan("hourly_avg_kw") | (F.col("hourly_avg_kw") < 0)
            | (F.abs("hourly_avg_kw") == float("inf"))
        )
    )
    if invalid_labels.limit(1).count():
        raise ValueError("COMPLETE target labels must be finite, non-negative two-sample hourly values")
    labels = hourly.where(F.col("status") == "COMPLETE").select(
        "run_id", "customer_id", F.col("hour_start").alias("target_start"),
        F.col("hourly_avg_kw").alias("label"),
    )
    rows = ready.join(labels, ["run_id", "customer_id", "target_start"], "inner").select(
        "run_id", "customer_id", "forecast_origin", "target_start", "target_end", "label",
        "last_completed_hour_kw", "same_target_hour_previous_day_kw",
        "same_target_hour_previous_week_kw", "mean_previous_24h_kw", "target_hour", "target_day_of_week",
    )
    splits = {
        "train": rows.where(
            (F.col("target_start") >= F.lit(boundaries["train_start"]).cast("timestamp_ntz"))
            & (F.col("target_start") < F.lit(boundaries["validation_start"]).cast("timestamp_ntz"))
            & (F.col("target_end") <= F.lit(boundaries["first_validation_origin"]).cast("timestamp_ntz"))
        ),
        "validation": rows.where(
            (F.col("target_start") >= F.lit(boundaries["validation_start"]).cast("timestamp_ntz"))
            & (F.col("target_start") < F.lit(boundaries["test_start"]).cast("timestamp_ntz"))
            & (F.col("target_end") <= F.lit(boundaries["first_test_origin"]).cast("timestamp_ntz"))
        ),
        "test": rows.where(
            (F.col("target_start") >= F.lit(boundaries["test_start"]).cast("timestamp_ntz"))
            & (F.col("target_start") < F.lit(cutoff).cast("timestamp_ntz"))
            & (F.col("target_end") <= F.lit(cutoff).cast("timestamp_ntz"))
        ),
    }
    counts = {name: frame.count() for name, frame in splits.items()}
    cohort_hash = hashlib.sha256(json.dumps(customers, separators=(",", ":")).encode()).hexdigest()
    manifest = {
        "data_run_id": data_run_id,
        "hourly_table": settings.table("hourly"),
        "hourly_snapshot_id": hourly_snapshot_id,
        "cutoff": cutoff.isoformat(),
        "history_start": boundaries["history_start"].isoformat(),
        "train_start": boundaries["train_start"].isoformat(),
        "validation_start": boundaries["validation_start"].isoformat(),
        "test_start": boundaries["test_start"].isoformat(),
        "first_validation_origin": boundaries["first_validation_origin"].isoformat(),
        "first_test_origin": boundaries["first_test_origin"].isoformat(),
        "cohort_size": len(customers),
        "cohort_sha256": cohort_hash,
        "nominal_target_hours_per_customer": boundaries["nominal_target_hours"],
        "split_rows": counts,
        "label_column": "label",
        "feature_columns": [
            "last_completed_hour_kw", "same_target_hour_previous_day_kw",
            "same_target_hour_previous_week_kw", "mean_previous_24h_kw", "target_hour",
            "target_day_of_week", "customer_id",
        ],
    }
    return splits, manifest


def check_training_inputs(spark: Any, settings: Any, data_run_id: str, *, cutoff: str,
                          hourly_snapshot_id: int) -> dict[str, Any]:
    from .storage import StorageError, postgres_connection

    with postgres_connection(settings) as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        row = connection.execute(
            "SELECT 1 FROM ops.job_runs p JOIN ops.job_runs l ON l.run_id = p.run_id "
            "AND l.metrics->>'bronze_snapshot_id' = p.metrics->>'bronze_snapshot_id' "
            "WHERE p.run_id = %s AND p.job_key = 'process_history' AND p.status = 'SUCCESS' "
            "AND p.metrics->>'hourly_snapshot_id' = %s AND l.job_key = 'load_history' AND l.status = 'SUCCESS' LIMIT 1",
            (data_run_id, str(hourly_snapshot_id)),
        ).fetchone()
    if row is None:
        raise StorageError("No successful history processing matches the pinned training snapshot")
    _, manifest = prepare_training_data(spark, settings, data_run_id, cutoff=cutoff,
                                        hourly_snapshot_id=hourly_snapshot_id)
    if not all(manifest["split_rows"].values()):
        raise StorageError("Training, validation and test splits must all be nonempty")
    return {"data_run_id": data_run_id, "cutoff": manifest["cutoff"],
            "hourly_snapshot_id": str(hourly_snapshot_id), "split_rows": manifest["split_rows"]}


def retrain_model(
    spark: Any,
    settings: Any,
    data_run_id: str,
    *,
    cutoff: str | datetime,
    hourly_snapshot_id: int,
) -> dict[str, Any]:
    """Train the single configured model and publish a versioned HDFS artifact."""
    from pyspark.ml import Pipeline
    from pyspark.ml.evaluation import RegressionEvaluator
    from pyspark.ml.feature import StringIndexer, VectorAssembler
    from pyspark.sql import functions as F

    from .contracts import parse_timestamp

    cutoff = parse_timestamp(cutoff) if isinstance(cutoff, str) else cutoff
    splits, data_manifest = prepare_training_data(
        spark, settings, data_run_id, cutoff=cutoff, hourly_snapshot_id=hourly_snapshot_id,
    )
    split_rows = data_manifest.get("split_rows", {})
    if any(type(split_rows.get(name)) is not int or split_rows[name] <= 0
           for name in ("train", "validation", "test")):
        raise ValueError("Training, validation and test splits must all be nonempty")

    training = settings["training"]
    algorithm = training["algorithm"]
    params = training["params"]
    estimator = build_estimator(algorithm, params, validation_col="is_validation")
    pipeline = Pipeline(stages=[
        StringIndexer(inputCol="customer_id", outputCol="customer_index", handleInvalid="keep"),
        VectorAssembler(
            inputCols=[
                "last_completed_hour_kw", "same_target_hour_previous_day_kw",
                "same_target_hour_previous_week_kw", "mean_previous_24h_kw",
                "target_hour", "target_day_of_week", "customer_index",
            ],
            outputCol="features",
            handleInvalid="error",
        ),
        estimator,
    ])
    fit_rows = (
        splits["train"].withColumn("is_validation", F.lit(False))
        .unionByName(splits["validation"].withColumn("is_validation", F.lit(True)))
    )
    fitted_model = pipeline.fit(fit_rows)
    predictions = fitted_model.transform(splits["test"])
    metrics = {
        metric: RegressionEvaluator(
            labelCol="label", predictionCol="prediction", metricName=metric,
        ).evaluate(predictions)
        for metric in ("mae", "rmse")
    }

    from uuid import uuid4

    version = f"{algorithm}-{cutoff:%Y%m%dT%H%M%S}-s{hourly_snapshot_id}-{uuid4().hex[:8]}"
    model_manifest = {
        **data_manifest,
        "model_version": version,
        "algorithm": algorithm,
        "params": params,
        "early_stopping_validation_split": True,
        "test_metrics": metrics,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    model_uri = _publish_model_artifact(spark, fitted_model, settings, model_manifest, version)
    return {
        "model_version": version,
        "model_uri": model_uri,
        "algorithm": algorithm,
        "test_mae": metrics["mae"],
        "test_rmse": metrics["rmse"],
        "promoted": False,
    }


def model_directory(settings: Any) -> str:
    namespace = settings["model"].get("artifact_namespace")
    if namespace is None:
        return f"{settings.hdfs_root}/models/low_carbon_london"
    if not isinstance(namespace, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}-step14", namespace):
        raise ValueError("Model artifact namespace must identify an isolated Step 14 demo")
    return f"{settings.hdfs_root}/step14/{namespace}/models/low_carbon_london"


def _publish_model_artifact(
    spark: Any, model: Any, settings: Any, manifest: dict[str, Any], version: str,
) -> str:
    """Save a model and manifest to a new HDFS directory, then publish by no-overwrite rename."""
    import json
    from uuid import uuid4

    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path
    destination = f"{model_directory(settings)}/{version}"
    staging = f"{destination}.partial-{uuid4().hex}"
    destination_path = path(destination)
    fs = destination_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(destination_path):
        raise FileExistsError(f"Model artifact already exists: {destination}")

    try:
        model.write().save(staging)
        stream = fs.create(path(f"{staging}/manifest.json"), False)
        try:
            stream.write(bytearray(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()))
        finally:
            stream.close()

        context = jvm.org.apache.hadoop.fs.FileContext.getFileContext(
            fs.getUri(), spark.sparkContext._jsc.hadoopConfiguration(),
        )
        rename = jvm.org.apache.hadoop.fs.Options.Rename
        options = spark.sparkContext._gateway.new_array(rename, 1)
        options[0] = rename.NONE
        context.rename(path(staging), destination_path, options)
    finally:
        staging_path = path(staging)
        if fs.exists(staging_path):
            fs.delete(staging_path, True)
    return destination
