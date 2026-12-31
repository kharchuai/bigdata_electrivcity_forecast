from datetime import datetime, timedelta
import os
import shutil
import unittest

from electricity_forecast.config import load_config
from electricity_forecast.features import build_feature_frames


RUN_SPARK_FEATURE_TESTS = os.environ.get("RUN_FEATURE_TESTS") == "1" and shutil.which("java") is not None


@unittest.skipUnless(RUN_SPARK_FEATURE_TESTS, "requires RUN_FEATURE_TESTS=1 and a Java runtime")
class FeatureFrameTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("feature-frame-tests")
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.settings = load_config(env_file="tests/connection.env")

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, "spark"):
            cls.spark.stop()

    def setUp(self):
        self.origin = datetime(2013, 6, 1, 9)
        rolling = [self.origin - timedelta(hours=24 - index) for index in range(24)]
        hours = [(hour, float(index + 1)) for index, hour in enumerate(rolling)]
        hours[rolling.index(self.origin - timedelta(hours=1))] = (self.origin - timedelta(hours=1), 24.0)
        hours[rolling.index(self.origin - timedelta(hours=23))] = (self.origin - timedelta(hours=23), 2.0)
        hours.append((self.origin + timedelta(hours=1) - timedelta(days=7), 0.0))
        self.hourly_schema = """run_id STRING, customer_id STRING, hour_start TIMESTAMP_NTZ,
            hour_end TIMESTAMP_NTZ, hourly_avg_kw DOUBLE, sample_count INT, status STRING,
            missing_intervals ARRAY<TIMESTAMP_NTZ>, source_snapshot_id LONG, updated_at TIMESTAMP_NTZ"""
        self.hourly_rows = [
            ("r1", "MAC000001", hour, hour + timedelta(hours=1), value, 2, "COMPLETE", [], 7, self.origin)
            for hour, value in hours
        ]
        self.origins = self.spark.createDataFrame(
            [("r1", "MAC000001", self.origin)],
            "run_id STRING, customer_id STRING, forecast_origin TIMESTAMP_NTZ",
        )

    def test_builds_zero_safe_lags_rolling_mean_and_iso_calendar(self):
        hourly = self.spark.createDataFrame(self.hourly_rows, self.hourly_schema)
        ready, missing = build_feature_frames(
            hourly, self.origins, self.settings,
            source_snapshots={"hourly": 7}, created_at=self.origin,
        )
        row = ready.first()
        self.assertEqual(row.last_completed_hour_kw, 24.0)
        self.assertEqual(row.same_target_hour_previous_day_kw, 2.0)
        self.assertEqual(row.same_target_hour_previous_week_kw, 0.0)
        self.assertEqual(row.mean_previous_24h_kw, 12.5)
        self.assertEqual(row.target_hour, 10)
        self.assertEqual(row.target_day_of_week, 6)
        self.assertEqual(row.source_snapshots, {"hourly": 7})
        self.assertEqual(missing.count(), 0)

    def test_missing_hour_is_reported_and_not_filled_with_zero(self):
        absent = self.origin - timedelta(hours=2)
        hourly = self.spark.createDataFrame(
            [row for row in self.hourly_rows if row[2] != absent], self.hourly_schema,
        )
        ready, missing = build_feature_frames(
            hourly, self.origins, self.settings,
            source_snapshots={"hourly": 7}, created_at=self.origin,
        )
        self.assertEqual(ready.count(), 0)
        row = missing.first()
        self.assertEqual(row.reason, "MISSING_REQUIRED_HOUR")
        self.assertEqual(row.missing_intervals, [absent])


if __name__ == "__main__":
    unittest.main()
