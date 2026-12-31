"""Leakage-safe, shared feature construction for training and inference."""

from datetime import datetime
from typing import Any

from .contracts import FEATURE_KEY


def build_feature_frames(
    hourly: Any,
    origins: Any,
    settings: Any,
    *,
    source_snapshots: dict[str, int],
    created_at: datetime,
) -> tuple[Any, Any]:
    """Build complete Gold rows and explicit missing-history rows for origins.

    Every input hour is strictly before its forecast origin. Missing or
    incomplete history is returned separately and is never filled with zero.
    """
    from pyspark.sql import functions as F

    origin_columns = set(FEATURE_KEY)
    hourly_columns = {
        "run_id", "customer_id", "hour_start", "hourly_avg_kw", "sample_count", "status",
    }
    if not origin_columns.issubset(origins.columns):
        raise ValueError(f"origins must contain {sorted(origin_columns)}")
    if not hourly_columns.issubset(hourly.columns):
        raise ValueError(f"hourly must contain {sorted(hourly_columns)}")
    if not isinstance(source_snapshots, dict) or "hourly" not in source_snapshots:
        raise ValueError("source_snapshots must include the pinned hourly table snapshot")
    if any(not isinstance(key, str) or not key or type(value) is not int or value <= 0
           for key, value in source_snapshots.items()):
        raise ValueError("source_snapshots must map table names to positive integer snapshot IDs")
    if not isinstance(created_at, datetime) or created_at.tzinfo is not None:
        raise ValueError("created_at must be a timezone-naive datetime")

    rolling_hours = settings["features"]["rolling_hours"]
    previous_day_days = settings["features"]["previous_day_lag_days"]
    previous_week_days = settings["features"]["previous_week_lag_days"]
    if any(type(value) is not int or value < 1
           for value in (rolling_hours, previous_day_days, previous_week_days)):
        raise ValueError("Feature windows and lags must be positive integer hours/days")

    if origins.where(
        F.col("run_id").isNull() | F.col("customer_id").isNull() | F.col("forecast_origin").isNull()
        | (F.minute("forecast_origin") != 0) | (F.second("forecast_origin") != 0)
    ).limit(1).count():
        raise ValueError("Feature origins must have non-null keys at whole-hour boundaries")
    if origins.groupBy(*FEATURE_KEY).count().where(F.col("count") > 1).limit(1).count():
        raise ValueError("Feature origins contain duplicate business keys")

    keys = list(FEATURE_KEY)
    rolling = origins.select(
        *keys,
        F.explode(F.expr(
            f"sequence(forecast_origin - INTERVAL {rolling_hours} HOURS, "
            "forecast_origin - INTERVAL 1 HOURS, INTERVAL 1 HOUR)"
        )).alias("hour_start"),
        F.lit("rolling").alias("feature_kind"),
    )
    requirements = [
        rolling,
        origins.select(
            *keys,
            F.expr("forecast_origin - INTERVAL 1 HOUR").alias("hour_start"),
            F.lit("last").alias("feature_kind"),
        ),
        origins.select(
            *keys,
            F.expr(f"forecast_origin + INTERVAL 1 HOUR - INTERVAL {previous_day_days} DAYS")
            .alias("hour_start"),
            F.lit("previous_day").alias("feature_kind"),
        ),
        origins.select(
            *keys,
            F.expr(f"forecast_origin + INTERVAL 1 HOUR - INTERVAL {previous_week_days} DAYS")
            .alias("hour_start"),
            F.lit("previous_week").alias("feature_kind"),
        ),
    ]
    required = requirements[0]
    for frame in requirements[1:]:
        required = required.unionByName(frame)

    required_hour_keys = required.select("run_id", "customer_id", "hour_start").distinct()
    relevant_hourly = hourly.join(required_hour_keys, ["run_id", "customer_id", "hour_start"], "inner")
    if relevant_hourly.groupBy("run_id", "customer_id", "hour_start").count().where(
        F.col("count") > 1
    ).limit(1).count():
        raise ValueError("Hourly input contains duplicate customer/hour keys")
    invalid_complete = relevant_hourly.where(
        (F.col("status") == "COMPLETE")
        & (
            F.col("hourly_avg_kw").isNull()
            | (F.col("sample_count") != 2)
            | F.isnan("hourly_avg_kw")
            | (F.col("hourly_avg_kw") < 0)
            | (F.abs("hourly_avg_kw") == float("inf"))
        )
    )
    if invalid_complete.limit(1).count():
        raise ValueError("COMPLETE hourly rows must contain finite, non-negative power")

    joined = required.join(relevant_hourly, ["run_id", "customer_id", "hour_start"], "left")
    valid_hour = (
        (F.col("status") == "COMPLETE")
        & F.col("hourly_avg_kw").isNotNull()
        & ~F.isnan("hourly_avg_kw")
        & (F.abs("hourly_avg_kw") != float("inf"))
    )
    valued = joined.withColumn("_feature_value", F.when(valid_hour, F.col("hourly_avg_kw")))
    aggregated = valued.groupBy(*keys).agg(
        F.max(F.when(F.col("feature_kind") == "last", F.col("_feature_value")))
        .alias("last_completed_hour_kw"),
        F.max(F.when(F.col("feature_kind") == "previous_day", F.col("_feature_value")))
        .alias("same_target_hour_previous_day_kw"),
        F.max(F.when(F.col("feature_kind") == "previous_week", F.col("_feature_value")))
        .alias("same_target_hour_previous_week_kw"),
        F.avg(F.when(F.col("feature_kind") == "rolling", F.col("_feature_value")))
        .alias("mean_previous_24h_kw"),
        F.countDistinct(F.when(
            (F.col("feature_kind") == "rolling") & F.col("_feature_value").isNotNull(),
            F.col("hour_start"),
        )).alias("_rolling_count"),
        F.array_sort(F.array_distinct(F.collect_list(
            F.when(F.col("_feature_value").isNull(), F.col("hour_start"))
        ))).alias("missing_intervals"),
    )
    missing = aggregated.where(F.size("missing_intervals") > 0).select(
        *keys, F.lit("MISSING_REQUIRED_HOUR").alias("reason"), "missing_intervals",
    )

    snapshots = F.create_map(*[
        item
        for key, value in sorted(source_snapshots.items())
        for item in (F.lit(key), F.lit(value).cast("long"))
    ])
    completed = (origins.join(aggregated, keys, "inner")
                 .where((F.size("missing_intervals") == 0) & (F.col("_rolling_count") == rolling_hours))
                 .withColumn("target_start", F.expr("forecast_origin + INTERVAL 1 HOUR"))
                 .withColumn("target_end", F.expr("forecast_origin + INTERVAL 2 HOURS"))
                 .withColumn("target_hour", F.hour("target_start"))
                 .withColumn("target_day_of_week", ((F.dayofweek("target_start") + 5) % 7) + 1)
                 .withColumn("source_snapshots", snapshots)
                 .withColumn("created_at", F.lit(created_at).cast("timestamp_ntz")))
    ready = completed.select(
        *keys, "target_start", "target_end", "last_completed_hour_kw",
        "same_target_hour_previous_day_kw", "same_target_hour_previous_week_kw",
        "mean_previous_24h_kw", "target_hour", "target_day_of_week", "source_snapshots", "created_at",
    )
    return ready, missing
