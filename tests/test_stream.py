from dataclasses import replace
from datetime import datetime, timedelta
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from electricity_forecast.cli import main
from electricity_forecast.config import Settings, load_config
from electricity_forecast.replay import HistoryWindow
from electricity_forecast.stream import STREAM_SOURCE, StreamPlan, _parse_stream
from electricity_forecast.stream_replay import _pack_rows, _replay_summary, replay


class StreamingContractTests(unittest.TestCase):
    def setUp(self):
        start = datetime(2013, 12, 31)
        end = start + timedelta(days=1)
        window = HistoryWindow(start - timedelta(days=367), start, end, end + timedelta(hours=1))
        self.plan = StreamPlan("replay-example", "trained-history", 6644567837513832446, ("MAC000001",),
                               "hdfs://namenode/archive/manifest.json", window, "both")

    def parse(self, **overrides):
        payload = dict(schema_version=1, run_id=self.plan.run_id, customer_id="MAC000001",
                       reading_end="2013-12-31T00:30:00", energy_kwh="0.60", phase="replay",
                       source_file=self.plan.source_dir + "/LCL-June2015v2_1.csv", source_row=2)
        payload.update(overrides)
        row = SimpleNamespace(run_id=self.plan.run_id, event_id="test-event", source=STREAM_SOURCE,
                              source_file=payload["source_file"], source_row_number=payload["source_row"],
                              raw_payload=json.dumps(payload))
        return _parse_stream(row, self.plan)

    def test_payload_values_zero_and_boundaries(self):
        self.assertEqual(self.parse()[9], 1.2)
        self.assertEqual(self.parse(energy_kwh="0")[9], 0.0)
        self.assertEqual(self.parse(reading_end="2013-12-31T00:00:00")[-1], ["OUTSIDE_STREAM_WINDOW"])
        self.assertEqual(self.parse(reading_end="2014-01-01T00:00:00")[-1], [])
        self.assertEqual(self.parse(reading_end="2014-01-01T01:00:00")[-1], ["OUTSIDE_STREAM_WINDOW"])
        self.assertEqual(self.parse(reading_end="2014-01-01T01:00:00", phase="actual")[-1], [])

    def test_payload_reasons_and_exact_energy_key(self):
        self.assertEqual(self.parse(energy_kwh="NaN")[-1], ["NONFINITE_ENERGY"])
        self.assertEqual(self.parse(energy_kwh=-1)[-1], ["NEGATIVE_ENERGY"])
        self.assertEqual(self.parse(energy_kwh=None)[-1], ["MISSING_ENERGY"])
        self.assertEqual(self.parse(energy_kwh=None, issues=["NEGATIVE_ENERGY"])[-1], ["NEGATIVE_ENERGY"])
        self.assertEqual(self.parse(reading_end="2013-12-31T00:30:00.0000001")[-1], ["OFF_GRID_TIMESTAMP"])
        self.assertEqual(self.parse(reading_end="2013-12-31T00:30:00Z")[-1], ["INVALID_TIMESTAMP"])
        self.assertEqual(self.parse(run_id="other")[-1], ["RUN_ID_MISMATCH"])
        self.assertNotEqual(self.parse(energy_kwh="0.60000000000000001")[10], self.parse()[10])
        row = SimpleNamespace(run_id=self.plan.run_id, event_id="bad", source=STREAM_SOURCE,
                              source_file=None, source_row_number=None, raw_payload="{malformed")
        self.assertEqual(_parse_stream(row, self.plan)[-1], ["INVALID_STREAM_PAYLOAD"])

    def test_pack_and_count_distinguishes_replay_actual_and_source_duplicates(self):
        customers = tuple(f"MAC{number:06d}" for number in range(1, 51))
        plan = replace(self.plan, customers=customers)
        source_rows = []
        for i in range(1, 51):
            clock = self.plan.window.demo_start + timedelta(minutes=30 * i)
            for customer in customers:
                fields = [customer, "Std", clock.isoformat(sep=" "), " 0.60 "]
                source_rows.append(("LCL-June2015v2_1.csv", "sha", i + 1, ",".join(fields), customer, fields,
                                    clock, "6e-1", [], "replay" if i <= 48 else "actual", None, None))
        source_rows.append(source_rows[0])
        both = list(_pack_rows(iter(source_rows), plan=plan, phase="both"))
        self.assertEqual(_replay_summary(both), {
            "messages": 2501, "messages_by_phase": {"replay": 2401, "actual": 100},
            "unique_keys_by_phase": {"replay": 2400, "actual": 100},
        })
        self.assertEqual(both[0]["energy_kwh"], "0.60")
        only_replay = list(_pack_rows(iter(source_rows), plan=plan, phase="replay"))
        self.assertEqual(len(only_replay), 2401)

    def test_cli_and_dry_run_dispatch(self):
        settings = load_config()
        spark = Mock()
        with patch("electricity_forecast.cli.load_config", return_value=settings), \
             patch.object(Settings, "validate_connections"), \
             patch("electricity_forecast.storage.create_spark", return_value=spark) as create, \
             patch("electricity_forecast.stream_replay.replay", return_value={}) as producer, \
             patch("electricity_forecast.stream.ingest", return_value={}) as consumer, patch("builtins.print"):
            self.assertEqual(main(["stream-replay", "--run-id", "replay-test", "--dry-run"]), 0)
            self.assertEqual(main(["stream-ingest", "--run-id", "replay-test"]), 0)
        self.assertEqual(create.call_args_list[0].kwargs, {"read_only": True})
        self.assertTrue(producer.call_args.kwargs["dry_run"])
        self.assertEqual(consumer.call_args.kwargs["trigger"], "available-now")
        self.assertEqual(spark.stop.call_count, 2)

    def test_dry_run_does_not_write_kafka_or_postgres(self):
        from electricity_forecast.replay import _json_bytes
        import hashlib

        manifest = {"dataset": "low_carbon_london", "version": 1, "files": []}
        digest = hashlib.sha256(_json_bytes(manifest)).hexdigest()
        spark = Mock()
        spark.sparkContext.parallelize.return_value.flatMap.return_value.mapPartitions.return_value.collect.return_value = []
        plan = StreamPlan(self.plan.run_id, self.plan.history_run_id, self.plan.hourly_snapshot_id, self.plan.customers,
                          f"hdfs://namenode/archive/{digest}/manifest.json", self.plan.window, "both")
        with patch("electricity_forecast.stream_replay.stream_plan", return_value=plan), \
             patch("electricity_forecast.stream_replay.source_manifest", return_value=[]), \
             patch("electricity_forecast.stream_replay.hdfs_json", return_value=manifest), \
             patch("electricity_forecast.stream_replay.start_run") as start, \
             patch("electricity_forecast.stream_replay._send_records") as send:
            result = replay(spark, load_config(), plan.run_id, dry_run=True)
        self.assertEqual(result["messages"], 0)
        start.assert_not_called()
        send.assert_not_called()
