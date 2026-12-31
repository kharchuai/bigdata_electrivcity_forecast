"""Data reuse must skip ingestion while fitting a new model for each new run."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from demo_data import DATA_STEPS, dataset_reference, snapshot_id
from run_demo import Demo


class DataReuseTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.config = yaml.safe_load((ROOT / "configs/demo-portable.yaml").read_text())
        self.config_path = self.root / "config.yaml"
        self.config_path.write_text(yaml.safe_dump(self.config))
        patcher = patch("run_demo.ROOT", self.root)
        patcher.start()
        self.addCleanup(patcher.stop)
        quiet = patch("run_demo.emit")
        quiet.start()
        self.addCleanup(quiet.stop)
        prepared = deepcopy(self.config)
        prepared["source"]["path"] = "/step14-source"
        ids = sorted(self.config["source"]["customer_ids"])
        prepared["streaming"].update(history_run_id="old-history", history_hourly_snapshot_id="5802760997682597082",
                                     history_cohort_sha256=hashlib.sha256(json.dumps(ids, separators=(",", ":")).encode()).hexdigest())
        prepared["model"]["version"] = "old-model-never-reused"
        self.cached = {
            "prepared": prepared,
            "history-load": {"run_id": "old-history", "customer_ids": ids, "bronze_snapshot_id": 111,
                             "manifest_uri": "hdfs://namenode/archive/manifest.json", "cohort_uri": "hdfs://namenode/cohort.json"},
            "history-process": {"run_id": "old-history", "bronze_snapshot_id": 111,
                                "hourly_snapshot_id": 5802760997682597082, "complete_hours": 480, "waiting_hours": 0},
            "replay-ingest": {"run_id": "old-replay", "history_run_id": "old-history", "phase": "replay",
                              "hourly_snapshot_id": "2857197156715948835", "complete_hours": 48, "waiting_hours": 0},
            "actual-ingest": {"run_id": "old-actual", "history_run_id": "old-history", "phase": "actual",
                              "hourly_snapshot_id": "2010699141846619351", "complete_hours": 2, "waiting_hours": 0},
        }

    def demo(self, **overrides):
        self.config_path.write_text(yaml.safe_dump(self.config))
        args = dict(config=str(self.config_path), date=None, end_date=None, run_prefix="new-model",
                    speed=0, keep_services=True, data_mode="auto", reuse_data_from=None)
        args.update(overrides)
        return Demo(SimpleNamespace(**args))

    def cache(self, state=None, name="original-data"):
        folder = self.root / self.config["demo"]["artifacts_dir"] / name
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / "state.json"
        path.write_text(json.dumps(state or self.cached))
        return path

    def test_default_full_reuses_data_but_retrains_and_predicts_without_csv(self):
        self.cache()
        demo = self.demo()
        demo.select_data("full")
        self.assertFalse(demo.source.exists())
        demo.preflight = Mock()
        demo.register = Mock()
        demo.wait_published_coverage = Mock()
        demo.remembered = Mock(side_effect=[
            {"model_version": "new-model-version", "promoted": False},
            {"predictions": 48, "matched": 48, "mae_kw": 0.1, "status_counts": {"GENERATED": 48}},
        ])
        with patch("run_demo.read_query", return_value='{"matched":48,"mae_kw":0.1}'):
            demo.run_phase("full")
        calls = demo.remembered.call_args_list
        self.assertEqual([call.args[1] for call in calls], ["retrain-model", "forecast-generate"])
        self.assertEqual(calls[0].args[2], "old-history")
        self.assertIn(demo.run + "-training", calls[0].args)
        self.assertEqual(calls[1].args[2], demo.run + "-forecast")
        prepared = demo.state["prepared"]
        self.assertEqual(prepared["model"]["version"], "new-model-version")
        self.assertEqual(prepared["model"]["artifact_namespace"], demo.run)
        self.assertEqual(prepared["streaming"]["history_run_id"], "old-history")
        forecast = yaml.safe_load((demo.work / "forecast.yaml").read_text())
        self.assertEqual(forecast["forecast"]["replay_run_id"], "old-replay")
        self.assertEqual(forecast["forecast"]["actual_run_id"], "old-actual")
        self.assertEqual(forecast["forecast"]["actual_hourly_snapshot_id"], "2010699141846619351")
        self.assertEqual(demo.services, ("postgres", "namenode", "datanode"))
        command = demo.command("training", "retrain-model", "old-history", "history.yaml")
        self.assertFalse(any(":/step14-source:" in arg for arg in command))
        self.assertFalse(any("old-model-never-reused" in arg for arg in command))

    def test_changed_training_params_do_not_require_new_ingestion(self):
        self.cache()
        self.config["training"]["params"]["max_depth"] = 7
        demo = self.demo()
        demo.select_data("full")
        self.assertIsNotNone(demo.reused_data)
        self.assertEqual(demo.data["training"]["params"]["max_depth"], 7)

    def test_first_run_or_explicit_reload_uses_ingestion(self):
        demo = self.demo()
        demo.select_data("full")
        self.assertIsNone(demo.reused_data)
        self.cache()
        other = self.demo(run_prefix="reload-source", data_mode="reload")
        other.select_data("full")
        self.assertIsNone(other.reused_data)
        self.assertTrue(any(":/step14-source:" in arg for arg in other.command("history", "load-history", "new-history", "base.yaml")))

    def test_reload_still_runs_ingestion_before_model_and_forecast(self):
        self.cache()
        demo = self.demo(data_mode="reload")
        demo.source.mkdir(parents=True)
        demo.select_data("full")
        demo.preflight, demo.register, demo.wait_published_coverage = Mock(), Mock(), Mock()
        results = {key: deepcopy(self.cached[key]) for key in DATA_STEPS}
        results.update(training={"model_version": "fresh-model", "promoted": False},
                       **{"replay-produce": {}, "actual-produce": {},
                          "forecast": {"predictions": 48, "matched": 48, "mae_kw": 0.1,
                                       "status_counts": {"GENERATED": 48}}})
        def remember(label, *args):
            demo.save(label, results[label])
            return results[label]
        demo.remembered = Mock(side_effect=remember)
        with patch("run_demo.read_query", return_value='{"matched":48,"mae_kw":0.1}'):
            demo.run_phase("full")
        self.assertEqual([call.args[1] for call in demo.remembered.call_args_list], [
            "load-history", "process-history", "retrain-model", "stream-replay", "stream-ingest",
            "stream-replay", "stream-ingest", "forecast-generate",
        ])

    def test_reuse_preflight_does_not_start_kafka_or_create_a_topic(self):
        self.cache()
        demo = self.demo()
        demo.select_data("full")
        demo.validate_reused_data = Mock()
        def compose(*args):
            if args[:2] == ("ps", "-q"):
                return SimpleNamespace(stdout="")
            if args[:2] == ("ps", "-a"):
                return SimpleNamespace(stdout="\n".join(json.dumps({"Service": key, "Health": "healthy"})
                                                        for key in demo.services))
            return SimpleNamespace(stdout="\n".join(demo.data["iceberg"]["tables"].values()))
        with patch("run_demo.compose", side_effect=compose) as commands, patch("run_demo.read_query", return_value="5"):
            demo.preflight()
        demo.validate_reused_data.assert_called_once_with()
        self.assertFalse(any("kafka" in call.args for call in commands.call_args_list))
        self.assertFalse(any(call.args[0] == "up" for call in commands.call_args_list))

    def test_reuse_mode_never_silently_ingests_if_no_compatible_data(self):
        demo = self.demo(data_mode="reuse")
        with self.assertRaisesRegex(RuntimeError, "No compatible lakehouse dataset"):
            demo.select_data("full")
        self.cache()
        self.config["demo"]["end_date"] = "2014-01-02"
        demo = self.demo(data_mode="reuse", run_prefix="different-window")
        with self.assertRaisesRegex(RuntimeError, "No compatible lakehouse dataset"):
            demo.select_data("full")

    def test_explicit_incompatible_cohort_is_rejected(self):
        path = self.cache()
        self.config["source"]["customer_ids"][0] = "MAC123456"
        demo = self.demo(reuse_data_from=str(path))
        with self.assertRaisesRegex(ValueError, "incompatible source"):
            demo.select_data("full")

    def test_resume_keeps_pinned_inputs_even_if_source_state_disappears(self):
        path = self.cache()
        demo = self.demo(reuse_data_from=str(path))
        demo.select_data("full")
        path.unlink()
        newer = deepcopy(self.cached)
        newer["replay-ingest"]["hourly_snapshot_id"] = "999"
        self.cache(newer, "newer-data")
        resumed = self.demo()
        resumed.state = json.loads(resumed.state_file.read_text())
        resumed.select_data("forecast")
        self.assertEqual(resumed.reused_data["replay-ingest"]["hourly_snapshot_id"], "2857197156715948835")
        with self.assertRaisesRegex(RuntimeError, "original data mode"):
            changed = self.demo(data_mode="reload")
            changed.state = resumed.state
            changed.select_data("forecast")

    def test_dataset_reference_validates_snapshot_cohort_and_history(self):
        config = deepcopy(self.cached["prepared"])
        for mutate in (
            lambda s: s["replay-ingest"].update(hourly_snapshot_id=1.5),
            lambda s: s["actual-ingest"].update(waiting_hours=1),
            lambda s: s["history-process"].update(bronze_snapshot_id=112),
            lambda s: s["prepared"]["streaming"].update(history_cohort_sha256="0"*64),
            lambda s: s["actual-ingest"].update(history_run_id="different-history"),
        ):
            state = deepcopy(self.cached)
            mutate(state)
            with self.assertRaises((ValueError, RuntimeError)):
                dataset_reference(state, config)
        for invalid in (True, 0, -1, 1.5, "9223372036854775808"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                snapshot_id(invalid)

    def test_provenance_does_not_copy_old_model_or_nested_state(self):
        cached = deepcopy(self.cached)
        cached["training"] = {"model_version": "old-model"}
        cached["data_selection"] = {"data": {"nested": "never copy"}}
        reference = dataset_reference(cached, cached["prepared"])
        self.assertNotIn("training", reference)
        self.assertNotIn("model", reference["prepared"])
        self.assertNotIn("data_selection", reference)

    def test_pinned_jobs_must_exist_without_falling_back_to_csv(self):
        self.cache()
        demo = self.demo()
        demo.select_data("full")
        with patch("run_demo.read_query", return_value="null"):
            with self.assertRaisesRegex(RuntimeError, "missing from PostgreSQL"):
                demo.validate_reused_data()
        results = [json.dumps(self.cached[label]) for label in DATA_STEPS]
        with patch("run_demo.read_query", side_effect=results) as query:
            demo.validate_reused_data()
        self.assertEqual(query.call_count, 4)
        self.assertIn("5802760997682597082", query.call_args_list[1].args[0])

    def test_existing_legacy_run_and_recovery_keep_ingestion_semantics(self):
        self.cache()
        demo = self.demo()
        demo.state["registered"] = {"run_id": demo.run}
        demo.select_data("forecast")
        self.assertIsNone(demo.reused_data)
        new = self.demo(run_prefix="new-recovery")
        with self.assertRaisesRegex(RuntimeError, "Recovery mutates"):
            new.select_data("recovery")

    def test_replay_wait_uses_the_pinned_snapshot_not_latest_success(self):
        self.cache()
        demo = self.demo()
        demo.select_data("full")
        for phase in ("replay", "actual"):
            demo.save(f"{phase}-ingest", demo.reused_data[f"{phase}-ingest"])
        with patch("run_demo.read_query", side_effect=[json.dumps(self.cached[key]) for key in ("replay-ingest", "actual-ingest")]) as query:
            demo.wait_published_coverage()
        for call, phase in zip(query.call_args_list, ("replay", "actual")):
            self.assertEqual(call.args[1], "old-" + phase)
            self.assertIn(self.cached[f"{phase}-ingest"]["hourly_snapshot_id"], call.args[0])

    def test_benchmark_keeps_shared_data_and_new_model_provenance_separate(self):
        from run_benchmark import demo_baseline

        self.cache()
        demo = self.demo()
        demo.select_data("full")
        demo.state.update(prepared=deepcopy(self.cached["prepared"]), registered={"run_id": demo.run},
                          training={"promoted": False, "model_version": "fresh-model", "model_uri": "hdfs://new-model"},
                          forecast={"run_id": demo.run+"-forecast", "customers": 2, "matched": 48,
                                    "status_counts": {"GENERATED": 48}, "model_version": "fresh-model",
                                    "source_snapshots": {}, "kafka_offsets": {"original_source_topic": {}}})
        for phase in ("history", "replay", "actual"):
            step = "history-process" if phase == "history" else phase+"-ingest"
            demo.state["forecast"][phase+"_run_id"] = self.cached[step]["run_id"]
            demo.state["forecast"]["source_snapshots"][f"hourly_{phase}_snapshot_id"] = str(self.cached[step]["hourly_snapshot_id"])
        demo.state_file.write_text(json.dumps(demo.state))
        baseline = demo_baseline(demo.state_file)
        self.assertEqual(baseline["pins"]["history"], ("old-history", 5802760997682597082))
        self.assertEqual(baseline["topic"], "original_source_topic")
        self.assertEqual(baseline["model_version"], "fresh-model")
        demo.state["forecast"]["source_snapshots"]["hourly_actual_snapshot_id"] = "123"
        demo.state_file.write_text(json.dumps(demo.state))
        with self.assertRaisesRegex(ValueError, "does not match the selected dataset"):
            demo_baseline(demo.state_file)
