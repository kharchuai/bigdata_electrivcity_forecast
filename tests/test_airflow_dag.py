import ast
from datetime import datetime, timezone
from pathlib import Path
from subprocess import CompletedProcess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from electricity_forecast.airflow_jobs import build_job, execute_job, scheduled_forecast_conf


DAG_PATH = Path(__file__).resolve().parents[1] / "dags" / "pipeline.py"


class QuarterlyRetrainingDagTests(unittest.TestCase):
    def test_dag_has_historical_quarterly_schedule_and_pinned_inputs(self):
        source = DAG_PATH.read_text(encoding="utf-8")
        ast.parse(source, filename=str(DAG_PATH))
        for expected in (
            'dag_id="electricity_training"',
            'schedule="0 0 2 2,5,8,11 *"',
            "catchup=True",
            'Variable.get("LOW_CARBON_LONDON_RUN_ID")',
            'Variable.get("LOW_CARBON_LONDON_HOURLY_SNAPSHOT_ID")',
            'context["data_interval_end"]',
            '"retrain-model"',
            "start_date=datetime(2012, 11, 3",
        ):
            with self.subTest(expected=expected):
                self.assertIn(expected, source)

    def test_dag_defines_the_dependencies_and_limits_publication_retry(self):
        source = DAG_PATH.read_text(encoding="utf-8")
        self.assertIn('inputs >> readiness >> work', source)
        self.assertIn('_add_tasks("retrain-model", "retrain_model", timedelta(minutes=90), retries=0)', source)
        self.assertIn('_add_tasks("forecast-generate", "generate_forecast", timedelta(minutes=15), retries=1)', source)
        self.assertIn('dag_id="electricity_hourly_forecast"', source)
        self.assertIn('schedule="0 * * * *"', source)
        self.assertIn('catchup=False', source)
        self.assertIn('max_active_runs=1', source)
        self.assertIn("end_date=datetime(2014, 2, 28", source)
        self.assertNotIn("Optuna", source)


class AirflowInputTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.config = Path(directory.name) / "local.yaml"
        self.config.write_text("model: {version: pinned}\nstreaming: {history_hourly_snapshot_id: '6644567837513832446'}\n"
                               "forecast: {replay_hourly_snapshot_id: '7384831663247957126'}\n", encoding="utf-8")
        self.forecast = {"run_id": "forecast-test", "forecast_origin": "2013-12-31T23:00:00",
                         "history_hourly_snapshot_id": "6644567837513832446", "replay_hourly_snapshot_id": "7384831663247957126",
                         "actual_hourly_snapshot_id": "2331023216305604460", "model_version": "pinned"}

    def test_explicit_origin_and_snapshot_are_forwarded_to_the_same_cli(self):
        job = build_job("forecast-generate", self.forecast, self.config.parent)
        self.assertEqual(job["arguments"], ["forecast-generate", "--config", str(self.config.resolve()), "--run-id",
                                           "forecast-test", "--forecast-origin", "2013-12-31T23:00:00",
                                           "--actual-hourly-snapshot-id", "2331023216305604460"])
        with patch("electricity_forecast.airflow_jobs.subprocess.run", return_value=CompletedProcess([], 0, "{}")) as cli:
            self.assertEqual(execute_job(job, check_only=True), {})
            self.assertEqual(cli.call_args.args[0][-1], "--check-only")
            self.assertTrue(cli.call_args.kwargs["check"])

    def test_rejects_missing_or_mismatched_inputs_and_config_changes(self):
        for invalid in ({}, {**self.forecast, "model_version": "latest"}, {**self.forecast, "config": "../local.yaml"},
                        {**self.forecast, "forecast_origin": "2013-12-31T23:00:00Z"},
                        {**self.forecast, "replay_hourly_snapshot_id": 7384831663247957126.0}):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                build_job("forecast-generate", invalid, self.config.parent)
        job = build_job("forecast-generate", self.forecast, self.config.parent)
        self.config.write_text("changed", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "changed after validation"):
            execute_job(job)

    def test_training_uses_source_cutoff_and_schedule_defaults_never_invent_inputs(self):
        job = build_job("retrain-model", {"run_id": "history", "cutoff": "2013-12-31T00:00:00",
                                         "hourly_snapshot_id": "6644567837513832446"}, self.config.parent)
        self.assertEqual(job["arguments"][-4:], ["--cutoff", "2013-12-31T00:00:00", "--hourly-snapshot-id", "6644567837513832446"])
        interval = datetime(2014, 1, 1, tzinfo=timezone.utc)
        with self.assertRaisesRegex(ValueError, "No forecast config"):
            scheduled_forecast_conf({}, interval)
        self.assertIs(scheduled_forecast_conf({interval.isoformat(): self.forecast}, interval), self.forecast)


if __name__ == "__main__":
    unittest.main()
