from contextlib import redirect_stdout
from datetime import datetime
import io
import os
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from electricity_forecast.cli import main
from electricity_forecast.config import load_config
from electricity_forecast.contracts import target_window
from electricity_forecast.forecast import (
    HALF_HOUR, HOUR, _evaluate, _power, _prediction_values, _snapshot_id, _validate_model_manifest,
    _write_results, forecast_origins, generate_forecast,
)
from electricity_forecast.metrics import start_run
from electricity_forecast.replay import HistoryWindow
from electricity_forecast.storage import StorageError, create_spark, postgres_connection
from electricity_forecast.stream import StreamPlan


class ForecastTests(unittest.TestCase):
    def setUp(self):
        self.settings = load_config("configs/local.yaml")
        self.settings.data["demo"].update(date="2013-12-31", end_date="2014-01-01", extra_actual_hours=1)
        self.settings.data["streaming"]["history_cohort_sha256"] = "a" * 64
        self.settings.data["model"]["version"] = "fixture-version"
        self.run_id = "london-forecast-step11-test-" + uuid4().hex[:12]
        self.plan = StreamPlan(self.run_id, "training-fixture", 6644567837513832446,
                               ("MAC000001", "MAC000002"), "", HistoryWindow.from_settings(self.settings), "replay", 2)
        self.origins = forecast_origins(self.settings, self.plan)

    def test_origins_and_hourly_targets_include_the_next_day(self):
        day = datetime(2013, 12, 31)
        self.assertEqual(self.origins, [day + index * HOUR for index in range(24)])
        self.assertEqual(target_window(self.origins[0]), (day + HOUR, day + 2 * HOUR))
        self.assertEqual(target_window(self.origins[12]), (day + 13 * HOUR, day + 14 * HOUR))
        self.assertEqual(target_window(self.origins[-1]), (datetime(2014, 1, 1), datetime(2014, 1, 1, 1)))
        self.assertEqual(forecast_origins(self.settings, self.plan, self.origins[-1]), [self.origins[-1]])
        with self.assertRaisesRegex(StorageError, "configured origin grid"):
            forecast_origins(self.settings, self.plan, self.origins[-1] + HOUR)

    def test_manifest_and_int64_ids(self):
        plan = self.plan
        manifest = {"model_version": "fixture-version", "data_run_id": plan.history_run_id,
                    "history_start": plan.window.start.isoformat(), "cutoff": plan.window.demo_start.isoformat(),
                    "hourly_table": self.settings.table("hourly"), "hourly_snapshot_id": plan.hourly_snapshot_id,
                    "cohort_sha256": "a" * 64, "cohort_size": 2, "algorithm": self.settings["training"]["algorithm"]}
        _validate_model_manifest(manifest, self.settings, plan, "fixture-version")
        for key, value in [("cutoff", "2014-01-01"), ("cohort_size", 3), ("cohort_sha256", "b" * 64),
                           ("hourly_snapshot_id", float(plan.hourly_snapshot_id))]:
            with self.subTest(key=key), self.assertRaisesRegex(StorageError, key):
                _validate_model_manifest({**manifest, key: value}, self.settings, plan, "fixture-version")
        self.assertEqual(_snapshot_id(str(plan.hourly_snapshot_id)), plan.hourly_snapshot_id)
        for invalid in (True, float(plan.hourly_snapshot_id), "9223372036854775808", "0"):
            with self.subTest(invalid=invalid), self.assertRaises(StorageError):
                _snapshot_id(invalid)

    def test_invalid_power_fails_and_zero_is_valid(self):
        self.assertEqual(_power(0, "prediction", ()), 0)
        for value in (None, -0.1, float("nan"), float("inf")):
            with self.subTest(value=value), self.assertRaisesRegex(StorageError, "Invalid prediction"):
                _power(value, "prediction", ("MAC000001", self.origins[0]))

    def test_negative_model_output_is_bounded_and_audited(self):
        raw = -0.13446734845638275
        rows = [SimpleNamespace(customer_id="MAC000145", forecast_origin=origin, prediction=value)
                for origin, value in zip(self.origins, (raw, 0.0, 0.75))]
        diagnostics = {}
        predictions = _prediction_values(rows, diagnostics)
        self.assertEqual(list(predictions.values()), [0.0, 0.0, 0.75])
        self.assertEqual(diagnostics["prediction_postprocessing"], "clip_zero_v1")
        self.assertEqual(diagnostics["clipped_negative_predictions"], 1)
        self.assertEqual(diagnostics["minimum_raw_prediction_kw"], raw)
        self.assertEqual(diagnostics["clipped_prediction_examples"], [{
            "customer_id": "MAC000145", "forecast_origin": self.origins[0].isoformat(),
            "raw_prediction_kw": raw, "predicted_kw": 0.0,
        }])
        # Observations remain strict: negative actuals must never be repaired as model output.
        with self.assertRaisesRegex(StorageError, "Invalid actual"):
            _power(raw, "actual", ())

    def test_prediction_postprocessing_rejects_nonfinite_and_duplicate_outputs(self):
        row = SimpleNamespace(customer_id="MAC000145", forecast_origin=self.origins[0], prediction=0.5)
        for invalid in (None, float("nan"), float("inf"), -float("inf")):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(StorageError, "Invalid prediction"):
                _prediction_values([SimpleNamespace(**{**vars(row), "prediction": invalid})])
        with self.assertRaisesRegex(StorageError, "duplicate predictions"):
            _prediction_values([row, row])

    def test_prediction_audit_caps_examples_without_losing_total(self):
        rows = [SimpleNamespace(customer_id=f"MAC{index:06d}", forecast_origin=self.origins[0],
                                prediction=-float(index)) for index in range(1, 26)]
        diagnostics = {}
        predictions = _prediction_values(rows, diagnostics)
        self.assertEqual(set(predictions.values()), {0.0})
        self.assertEqual(diagnostics["clipped_negative_predictions"], 25)
        self.assertEqual(diagnostics["minimum_raw_prediction_kw"], -25.0)
        self.assertEqual(len(diagnostics["clipped_prediction_examples"]), 20)

    def test_full_forecast_pins_actual_snapshot_from_reused_dataset_config(self):
        replay_snapshot, actual_snapshot = 7384831663247957126, 2010699141846619351
        self.settings.data["forecast"].update(replay_run_id="pinned-replay", actual_run_id="pinned-actual",
                                               replay_hourly_snapshot_id=str(replay_snapshot),
                                               actual_hourly_snapshot_id=str(actual_snapshot))
        with (patch("electricity_forecast.forecast.stream_plan", return_value=self.plan),
              patch("electricity_forecast.forecast._ingest_source", side_effect=[
                  {"hourly_snapshot_id": str(replay_snapshot)}, {"hourly_snapshot_id": str(actual_snapshot)}]) as ingest,
              patch("electricity_forecast.forecast.hdfs_json", return_value={}),
              patch("electricity_forecast.forecast._validate_model_manifest"),
              patch("electricity_forecast.forecast.read_iceberg") as read):
            result = generate_forecast(Mock(), self.settings, self.run_id, check_only=True)
        self.assertEqual(ingest.call_args_list[1].args[-1], actual_snapshot)
        self.assertEqual(result["source_snapshots"]["hourly_actual_snapshot_id"], str(actual_snapshot))
        self.assertEqual(read.call_count, 3)

    def test_cli_dispatches_and_stops_read_only_spark(self):
        spark = Mock()
        settings = self.settings
        with (patch("electricity_forecast.cli.load_config", return_value=settings) as load,
              patch.object(type(settings), "validate_connections") as validate,
              patch("electricity_forecast.storage.create_spark", return_value=spark) as create,
              patch("electricity_forecast.forecast.generate_forecast", return_value={"predictions": 2}) as run,
              redirect_stdout(io.StringIO()) as output):
            self.assertEqual(main(["forecast-generate", "--config", "custom.yaml", "--run-id", self.run_id]), 0)
        self.assertEqual(load.call_args.args, ("custom.yaml",))
        validate.assert_called_once_with()
        create.assert_called_once_with(settings, "electricity-forecast-generate", read_only=True)
        run.assert_called_once_with(spark, settings, self.run_id)
        spark.stop.assert_called_once_with()
        self.assertIn('"predictions": 2', output.getvalue())

    def test_cli_dispatches_a_single_origin_with_a_pinned_actual_snapshot(self):
        spark = Mock()
        with (patch("electricity_forecast.cli.load_config", return_value=self.settings),
              patch.object(type(self.settings), "validate_connections"),
              patch("electricity_forecast.storage.create_spark", return_value=spark),
              patch("electricity_forecast.forecast.generate_forecast", return_value={}) as run,
              redirect_stdout(io.StringIO())):
            origin = self.origins[-1].isoformat()
            self.assertEqual(main(["forecast-generate", "--run-id", self.run_id, "--forecast-origin", origin,
                                   "--actual-hourly-snapshot-id", "2331023216305604460", "--check-only"]), 0)
        run.assert_called_once_with(spark, self.settings, self.run_id, forecast_origin=origin,
                                    actual_hourly_snapshot_id="2331023216305604460", check_only=True)

    @unittest.skipUnless(os.environ.get("RUN_FORECAST_TESTS") == "1", "isolated Spark/PostgreSQL fixture")
    def test_two_households_features_waiting_actual_and_retry(self):
        from pyspark.sql import functions as F

        settings, plan, origins = self.settings, self.plan, self.origins
        first, second = plan.customers
        midnight = plan.window.replay_end
        origin = origins[0]
        snapshots = {"hourly_history_snapshot_id": plan.hourly_snapshot_id,
                     "hourly_replay_snapshot_id": 7384831663247957126, "hourly_actual_snapshot_id": 403}
        spark = create_spark(settings, "electricity-step11-fixture", read_only=True)
        self.addCleanup(spark.stop)
        schema = ("customer_id STRING, hour_start TIMESTAMP_NTZ, hour_end TIMESTAMP_NTZ, hourly_avg_kw DOUBLE, "
                  "sample_count INT, status STRING, missing_intervals ARRAY<TIMESTAMP_NTZ>")

        def complete(customer, start, value):
            return (customer, start, start + HOUR, float(value), 2, "COMPLETE", [])

        history = spark.createDataFrame([complete(customer, origin + index * HOUR, 200 + index)
                                         for customer in plan.customers for index in range(-168, 0)], schema)
        replay = spark.createDataFrame([complete(customer, dt, 200 + index)
                                        for customer in plan.customers for index, dt in enumerate(origins)
                                        if not (customer == second and index == 2)], schema)
        one_sample = (first, midnight, midnight + HOUR, None, 1, "WAITING_FOR_DATA", [midnight + HALF_HOUR])
        extra_wait = spark.createDataFrame([one_sample, complete(second, midnight, 0)], schema)
        extra_complete = spark.createDataFrame([complete(first, midnight, 7), complete(second, midnight, 0)], schema)
        # Pack each feature into a weighted score. This checks the model receives the same inputs at all three boundaries.
        model = SimpleNamespace(transform=lambda frame: frame.withColumn(
            "prediction", F.col("last_completed_hour_kw") + F.col("mean_previous_24h_kw") * 10
            + F.col("same_target_hour_previous_day_kw") * 100 + F.col("same_target_hour_previous_week_kw") * 1000
            + F.col("target_hour") * 10000 + F.col("target_day_of_week") * 1000000,
        ))

        predictions, actuals, statuses, errors = _evaluate(
            spark, settings, plan, origins, model, history, replay, extra_wait, snapshots,
        )
        peak = {row[1]: row for row in predictions if row[0] == first}
        for index in (0, 12, 23):
            day_of_week = 3 if index == 23 else 2
            expected = (199 + index) + 10 * (187.5 + index) + 100 * (177 + index) + 1000 * (33 + index)
            expected += 10000 * ((index + 1) % 24) + 1000000 * day_of_week
            self.assertEqual(peak[origins[index]][5], expected)
        self.assertEqual(peak[origins[-1]][2:5], (midnight, midnight + HOUR, "fixture-version"))
        self.assertIsNone(peak[origin][6])
        self.assertEqual(peak[origin][-1], {key: str(value) for key, value in snapshots.items() if "actual" not in key})
        self.assertEqual((len(predictions), len(actuals), len(statuses), len(errors)), (27, 46, 48, 25))
        by_key = {row[:2]: row[4:] for row in statuses}
        self.assertEqual(by_key[first, origins[-1]], ("WAITING_FOR_DATA", "MISSING_ACTUAL_INTERVALS", [midnight + HALF_HOUR]))
        self.assertEqual(by_key[second, origins[1]], ("WAITING_FOR_DATA", "MISSING_ACTUAL_INTERVALS",
                                                     [origins[2] + HALF_HOUR, origins[3]]))
        self.assertEqual(by_key[second, origins[3]], ("MISSING_FEATURES", "MISSING_REQUIRED_HOUR", [origins[2]]))
        self.assertIn((second, midnight, midnight + HOUR, 0, 2, settings.table("hourly"), 403), actuals)
        start_run(settings, self.run_id, run_type="TEST")
        self.assertEqual(_write_results(settings, self.run_id, predictions, actuals, statuses),
                         {"new_predictions": 27, "new_actuals": 46, "changed_statuses": 48})

        # Mutating the target hour cannot change the origins' features or predictions.
        retry = _evaluate(spark, settings, plan, origins, model, history, replay, extra_complete,
                          {**snapshots, "hourly_actual_snapshot_id": 404})
        self.assertEqual([row[:-2] for row in retry[0]], [row[:-2] for row in predictions])
        self.assertEqual(_write_results(settings, self.run_id, *retry[:3]),
                         {"new_predictions": 0, "new_actuals": 1, "changed_statuses": 1})
        self.assertEqual(_write_results(settings, self.run_id, *retry[:3]),
                         {"new_predictions": 0, "new_actuals": 0, "changed_statuses": 0})
        with postgres_connection(settings) as connection:
            self.assertEqual(connection.execute(
                "SELECT status, reason, missing_intervals FROM ops.forecast_status WHERE run_id = %s "
                "AND customer_id = %s AND forecast_origin = %s", (self.run_id, first, origins[-1]),
            ).fetchone(), ("GENERATED", None, []))
            self.assertEqual(connection.execute(
                "SELECT customer_id, actual_kw, sample_count, source_snapshot_id FROM forecast.actual_hourly "
                "WHERE run_id = %s AND hour_start = %s ORDER BY customer_id", (self.run_id, midnight),
            ).fetchall(), [(first, 7.0, 2, 404), (second, 0.0, 2, 403)])
        print(f"Step 11 fixture run {self.run_id}")
