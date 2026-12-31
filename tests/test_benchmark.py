"""Deterministic Step 15 checks; no Docker, DB, HDFS or Kafka needed."""

import csv
import json
import sys
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from electricity_forecast.config import load_config
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from benchmark_protection import Hdfs, assert_protected
from benchmark_worker import finish_with_clock_retry
from run_benchmark import (CSV_COLUMNS, PINNED, build_plan, check_fresh, distribution, reserve,
                           summarize, write_results)


class BenchmarkTests(unittest.TestCase):
    def setUp(self):
        self.settings = load_config()
        self.benchmark_id = "step15-unit-matrix"
        self.plan = build_plan(self.settings, self.benchmark_id)

    def test_matrix_warmup_order_and_repetitions(self):
        self.assertEqual(len(self.plan), 36)
        self.assertEqual(len({trial.cell for trial in self.plan}), 9)
        self.assertEqual(sum(trial.phase == "warmup" for trial in self.plan), 9)
        self.assertEqual(sum(trial.phase == "measured" for trial in self.plan), 27)
        self.assertEqual({(trial.customers, trial.history_days) for trial in self.plan if not trial.topic},
                         {(count, days) for count in (50, 100, 370) for days in (30, 60)})
        self.assertEqual({trial.offered_messages_per_second for trial in self.plan if trial.topic}, {100, 500, 1000})
        for index in range(0, len(self.plan), 4):
            self.assertEqual([(trial.phase, trial.repetition) for trial in self.plan[index:index + 4]],
                             [("warmup", 1), ("measured", 1), ("measured", 2), ("measured", 3)])

    def test_run_ids_and_namespaces_are_unique_and_scoped(self):
        other = build_plan(self.settings, self.benchmark_id + "-other")
        self.assertEqual(len({trial.run_id for trial in self.plan + other}), 72)
        self.assertEqual(len({trial.topic for trial in self.plan if trial.topic}), 12)
        for trial in self.plan:
            self.assertTrue(trial.run_id.startswith(self.benchmark_id + "--"))
            self.assertEqual(trial.hdfs_namespace,
                             f"{self.settings.hdfs_root}/benchmark/{self.benchmark_id}/{trial.run_id}")
            if trial.topic:
                self.assertEqual(trial.topic, trial.run_id)

    def test_invalid_ids_and_config_fail_before_work(self):
        for name in ("../step15-x", "step15-x--y", "step15-X", "london-demo-test", "step15-" + "a" * 64):
            with self.subTest(name=name), self.assertRaises(ValueError):
                build_plan(self.settings, name)
        for key, bad in (("customer_counts", [50, 50]), ("history_days", [1]), ("warmup_runs", 0),
                         ("cache_policy", "Spark-cache"), ("workload", "train"),
                         ("producer_rates_messages_per_second", [False])):
            settings = load_config()
            settings["benchmark"][key] = bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                build_plan(settings, self.benchmark_id)

    def test_statistics_include_slow_runs_and_exclude_warmups_and_failures(self):
        plan = self.plan[:4]
        records = [{**asdict(trial), "status": "SUCCESS", "elapsed_wall_seconds": elapsed,
                    "feature_rows_per_second": 100 / elapsed} for trial, elapsed in zip(plan, (90, 1, 2, 9))]
        cell = summarize(plan, records)[plan[0].cell]
        self.assertEqual(cell["elapsed_wall_seconds"]["median"], 2)
        self.assertEqual(cell["elapsed_wall_seconds"]["range"], 8)
        self.assertEqual(cell["elapsed_wall_seconds"]["max"], 9)
        self.assertEqual(cell["measured_successful"], 3)
        self.assertEqual(cell["verdict"], "PASS")
        records[-1].update(status="FAILED", error="timeout")
        cell = summarize(plan, records)[plan[0].cell]
        self.assertEqual(cell["elapsed_wall_seconds"]["median"], 1.5)
        self.assertEqual(cell["failures"], [{"run_id": plan[-1].run_id, "phase": "measured", "error": "timeout"}])
        self.assertEqual(cell["verdict"], "NEEDS_FIX")
        self.assertIsNone(distribution([]))
        self.assertEqual(summarize(plan, records[1:])[plan[0].cell]["failures"][0]["phase"], "warmup")
        with self.assertRaises(ValueError):
            summarize(plan, records + records[:1])

    def test_report_csv_json_and_existing_output_refusal(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = reserve(Path(temporary), self.benchmark_id)
            records = [{**asdict(self.plan[0]), "status": "FAILED", "error": "test",
                        "snapshot_id": str(PINNED["history"][1])}]
            write_results(output, records)
            with self.assertRaisesRegex(ValueError, "already exists"):
                reserve(Path(temporary), self.benchmark_id)
            self.assertEqual(json.loads((output / "results.json").read_text()), records)
            with (output / "results.csv").open(newline="") as handle:
                reader = csv.DictReader(handle)
                self.assertEqual(tuple(reader.fieldnames), CSV_COLUMNS)
                self.assertEqual((row := next(reader))["error"], "test")
                self.assertEqual(row["run_id"], records[0]["run_id"])
            self.assertEqual({path.name for path in output.iterdir()}, {"results.csv", "results.json"})

    def test_protection_refuses_resource_reuse_and_baseline_drift(self):
        for occupied in ((True, False, False), (False, ["topic"], False), (False, False, True)):
            with self.subTest(occupied=occupied), self.assertRaisesRegex(ValueError, "already exists"):
                check_fresh(*occupied)
        self.assertIsNone(check_fresh(False, False, False))
        baseline = {"hdfs": "a", "kafka": {"topic": "1050"}}
        self.assertIsNone(assert_protected(baseline, baseline.copy()))
        with self.assertRaisesRegex(ValueError, "kafka"):
            assert_protected(baseline, {**baseline, "kafka": {"topic": "1051"}})
        writer = Hdfs.__new__(Hdfs)
        writer.namespace = self.settings.hdfs_root + "/benchmark/step15-unit"
        for uri in (self.settings.hdfs_root + "/checkpoints/old", writer.namespace + "/../old/file.json",
                    writer.namespace + "-other/output.json"):
            with self.subTest(uri=uri), self.assertRaisesRegex(ValueError, "isolated"):
                writer.write(uri, {})

    def test_only_the_database_clock_constraint_is_retried(self):
        clock_error = RuntimeError("database clock before start")
        clock_error.sqlstate = "23514"
        clock_error.diag = SimpleNamespace(constraint_name="job_runs_check")
        other_error = RuntimeError("unexpected check constraint")
        other_error.sqlstate = "23514"
        other_error.diag = SimpleNamespace(constraint_name="another_check")
        operation = Mock(side_effect=[clock_error, clock_error, None])
        with patch("benchmark_worker.time.sleep") as sleep:
            self.assertEqual(finish_with_clock_retry(operation), 2)
            self.assertEqual(operation.call_count, 3)
            self.assertEqual(sleep.call_count, 2)
            with self.assertRaisesRegex(RuntimeError, "unexpected check"):
                finish_with_clock_retry(Mock(side_effect=other_error))
            self.assertEqual(sleep.call_count, 2)
        with patch("benchmark_worker.time.monotonic", side_effect=[0, 30]), patch("benchmark_worker.time.sleep") as sleep:
            with self.assertRaisesRegex(RuntimeError, "database clock"):
                finish_with_clock_retry(Mock(side_effect=clock_error))
            sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
