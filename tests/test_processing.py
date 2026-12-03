"""Contracts and opt-in Docker verification for historical Bronze to Silver processing."""

from contextlib import redirect_stdout
from copy import deepcopy
from dataclasses import asdict, replace
from datetime import datetime, timedelta
import hashlib
from io import StringIO
import json
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import uuid4

from electricity_forecast.cli import main
from electricity_forecast.config import Settings, load_config
from electricity_forecast.metrics import start_run, track_job
from electricity_forecast.processing import HISTORY_SOURCE, UNCLASSIFIED_SOURCE, _parse_reading, process_history
from electricity_forecast.replay import HistoryWindow
from electricity_forecast.storage import (
    ICEBERG_SCHEMAS, PARTITIONS, StorageError, append_bronze, create_spark, postgres_connection, sql_identifier,
)

CUSTOMER = "MAC000002"


def bronze_row(run_id, source_dir, number, stamp, energy, *, customer=CUSTOMER, issues=(), scope="history"):
    fields = [customer, "Std", stamp, energy]
    return SimpleNamespace(
        event_id=hashlib.sha256(f"{run_id}:{number}".encode()).hexdigest(),
        run_id=run_id, source=HISTORY_SOURCE if scope == "history" else UNCLASSIFIED_SOURCE,
        raw_payload=json.dumps({"version": 1, "scope": scope, "csv_fields": fields, "raw_line": ",".join(fields),
                                "issues": list(issues), "energy_unit": "kWh", "sample_minutes": 30}),
        received_at=datetime(2026, 11, 29), producer_sent_at=None, kafka_topic=None, kafka_partition=None,
        kafka_offset=None, source_file=f"{source_dir}/LCL-June2015v2_0.csv", source_row_number=number,
    )


def window_json(window):
    return {key: value.isoformat() for key, value in asdict(window).items()}


class HistoryProcessingContractTests(unittest.TestCase):
    def setUp(self):
        self.settings = load_config()
        self.window = HistoryWindow.from_settings(self.settings)
        self.source_dir = f"{self.settings.hdfs_root}/source/low_carbon_london/archives/" + "a" * 64 + "/csv"

    def read(self, stamp=None, energy=" 0.6 ", **options):
        stamp = stamp or f"{self.window.demo_start:%Y-%m-%d %H:%M:%S}.0000000"
        return self.parse(bronze_row("demo", self.source_dir, 2, stamp, energy, **options))

    def parse(self, row):
        return _parse_reading(row, window=self.window, customers=frozenset({CUSTOMER}), source_dir=self.source_dir)

    def test_conversion_and_hour_boundary(self):
        reading, energy, issues = self.read()
        self.assertEqual(issues, [])
        self.assertEqual(energy, "6e-1")
        self.assertEqual(reading.power_kw, 1.2)
        self.assertEqual(reading.reading_end, self.window.demo_start)
        self.assertEqual(reading.hour_start, self.window.demo_start - timedelta(hours=1))
        self.assertEqual(self.read(energy=" 0 ")[0].power_kw, 0)

    def test_invalid_values_are_revalidated_without_ingestion_issues(self):
        for value, issue in (("Null", "MISSING_ENERGY"), ("NaN", "NONFINITE_ENERGY"), ("-1", "NEGATIVE_ENERGY"),
                             ("Infinity", "NONFINITE_ENERGY"), ("oops", "INVALID_ENERGY")):
            self.assertEqual(self.read(energy=value), (None, None, [issue]))
        off_grid = self.window.demo_start - timedelta(minutes=30)
        outside = self.window.demo_start + timedelta(minutes=30)
        self.assertEqual(self.read(stamp=f"{off_grid}.0000001")[2], ["OFF_GRID_TIMESTAMP"])
        self.assertEqual(self.read(stamp=f"{outside}.0000000")[2], ["OUTSIDE_HISTORY_WINDOW"])
        self.assertEqual(self.read(customer="MAC000003")[2], ["OUTSIDE_HISTORY_COHORT"])

    def test_quarantine_preserves_source_errors_and_checks_structure(self):
        self.assertEqual(self.read(stamp="invalid", scope="unclassified", issues=("INVALID_TIMESTAMP",))[2],
                         ["INVALID_TIMESTAMP"])
        row = bronze_row("demo", self.source_dir, 2, f"{self.window.start + timedelta(hours=1)}.0000000", "1")
        row.raw_payload = "{"
        self.assertEqual(self.parse(row)[2], ["INVALID_BRONZE_PAYLOAD"])
        row.source_file = "hdfs://namenode:8020/not-this-archive/LCL-June2015v2_0.csv"
        self.assertEqual(self.parse(row)[2], ["INVALID_SOURCE_PROVENANCE"])

    def test_cli_dispatches_with_snapshot_and_closes_spark(self):
        with patch("electricity_forecast.cli.load_config", return_value=self.settings), \
             patch.object(Settings, "validate_connections"), \
             patch("electricity_forecast.storage.create_spark") as create, \
             patch("electricity_forecast.processing.process_history", return_value={"complete_hours": 1}) as process, \
             redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["process-history", "--run-id", "demo", "--bronze-snapshot-id", "21"]), 0)
        process.assert_called_once_with(create.return_value, self.settings, "demo", bronze_snapshot_id=21)
        create.return_value.stop.assert_called_once()
        self.assertEqual(json.loads(output.getvalue()), {"complete_hours": 1})


@unittest.skipUnless(os.environ.get("RUN_PROCESSING_TESTS") == "1", "requires the Docker historical processing fixture stack")
class HistoryProcessingStackTests(unittest.TestCase):
    def setUp(self):
        self.base = load_config()
        self.run_id = "processing_test_" + uuid4().hex
        self.spark = create_spark(self.base, "electricity-processing-fixture")
        self.addCleanup(self.spark.stop)
        data = deepcopy(self.base.data)
        data["source"]["customer_count"] = 1
        data["demo"].update(history_days=10, end_date="2013-06-02")
        data["training"].update(train_days=1, validation_days=1, test_days=1)
        for key in ("bronze", "readings", "hourly", "quarantine"):
            data["iceberg"]["tables"][key] += "_" + self.run_id
        self.settings = replace(self.base, data=data)
        self.window = HistoryWindow.from_settings(self.settings)
        self.archive = f"{self.settings.hdfs_root}/source/low_carbon_london/archives/" + "a" * 64
        for key in ("bronze", "readings", "hourly", "quarantine"):
            table = self.settings.table(key)
            location = self.base.warehouse + "/" + table.split(".", 1)[1].replace(".", "/")
            self.spark.sql(f"CREATE TABLE {sql_identifier(table)} ({ICEBERG_SCHEMAS[key]}) USING iceberg "
                           f"PARTITIONED BY ({PARTITIONS[key]}) LOCATION '{location}'")
            self.addCleanup(self.remove_table, table, location)
        start_run(self.settings, self.run_id, run_type="TEST")
        self.addCleanup(self.remove_run)

    def remove_run(self):
        with postgres_connection(self.base) as connection:
            connection.execute("DELETE FROM ops.job_runs WHERE run_id = %s", (self.run_id,))
            connection.execute("DELETE FROM ops.runs WHERE run_id = %s AND run_type = 'TEST'", (self.run_id,))

    def remove_table(self, table, location):
        row = self.spark.sql(f"DESCRIBE TABLE EXTENDED {sql_identifier(table)}").where("col_name = 'Location'").first()
        self.assertTrue(table.endswith(self.run_id))
        self.assertIsNotNone(row)
        self.assertEqual(row.data_type.rstrip("/"), location)
        self.spark.sql(f"DROP TABLE {sql_identifier(table)}")
        path = self.spark._jvm.org.apache.hadoop.fs.Path(location)
        fs = path.getFileSystem(self.spark.sparkContext._jsc.hadoopConfiguration())
        if fs.exists(path):
            self.assertTrue(fs.delete(path, True))

    def event(self, number, minutes, energy, **options):
        stamp = str(self.window.start + timedelta(minutes=minutes)) + ".0000000"
        return bronze_row(self.run_id, self.archive + "/csv", number, stamp, energy, **options)

    def mark_loaded(self, events, total):
        payload = [vars(event) for event in events]
        snapshot = append_bronze(self.spark, self.settings, self.spark.createDataFrame(payload, ICEBERG_SCHEMAS["bronze"]))
        with track_job(self.settings, self.run_id, "load_history") as job:
            job.update(metrics={"run_id": self.run_id, "bronze_snapshot_id": snapshot, "bronze_rows": total,
                                "bronze_table": self.settings.table("bronze"), "customer_ids": [CUSTOMER],
                                "manifest_uri": self.archive + "/manifest.json", "window": window_json(self.window)})
        return snapshot

    def rows(self, key):
        return self.spark.table(self.settings.table(key)).where(f"run_id = '{self.run_id}'").collect()

    def test_quarantine_and_hourly_progression_survive_a_partial_commit(self):
        low = self.event(2, 30, "0.6")
        high = self.event(4, 60, "0.8")
        zero = self.event(5, 90, "0")
        negative = self.event(6, 120, "-1")
        mixed_a = self.event(7, 150, "0.1")
        mixed_b = self.event(8, 150, "0.10000000000000000001")
        malformed = self.event(9, 180, "1")
        malformed.raw_payload = "{"
        unclassified = self.event(10, 210, "Null", scope="unclassified", issues=("INVALID_TIMESTAMP", "MISSING_ENERGY"))
        first_batch = [low, self.event(3, 30, "0.6000"), high, zero, negative, mixed_a, mixed_b, malformed, unclassified]
        snapshot = self.mark_loaded(first_batch, len(first_batch))

        result = process_history(self.spark, self.settings, self.run_id, bronze_snapshot_id=snapshot)
        self.assertEqual((result["new_reading_rows"], result["quarantine_rows"]), (3, 6))
        self.assertEqual((result["complete_hours"], result["waiting_hours"]), (1, 239))
        readings = {row.source_event_id: row.power_kw for row in self.rows("readings")}
        self.assertEqual(readings, {low.event_id: 1.2, high.event_id: 1.6, zero.event_id: 0})
        first_hours = sorted(self.rows("hourly"), key=lambda row: row.hour_start)[:3]
        self.assertAlmostEqual(first_hours[0].hourly_avg_kw, 1.4)
        self.assertEqual(first_hours[0].missing_intervals, [])
        self.assertEqual((first_hours[1].sample_count, first_hours[1].hourly_avg_kw), (1, None))
        self.assertEqual(first_hours[1].missing_intervals, [self.window.start + timedelta(hours=2)])
        self.assertEqual(first_hours[2].sample_count, 0)
        self.assertEqual(len(first_hours[2].missing_intervals), 2)
        self.assertEqual(first_hours[2].status, "WAITING_FOR_DATA")
        reasons = {(row.event_id, row.reason_code): row for row in self.rows("quarantine")}
        self.assertEqual(reasons[(negative.event_id, "NEGATIVE_ENERGY")].raw_payload, negative.raw_payload)
        for event in (mixed_a, mixed_b):
            self.assertIn((event.event_id, "CONFLICTING_READING"), reasons)
        self.assertIn((malformed.event_id, "INVALID_BRONZE_PAYLOAD"), reasons)
        self.assertIn((unclassified.event_id, "INVALID_TIMESTAMP"), reasons)

        correction = self.event(11, 120, "0.4")
        late_conflict = self.event(12, 30, "0.60000000000000000001")
        newer = self.mark_loaded([correction, late_conflict], len(first_batch) + 2)
        with self.assertRaisesRegex(StorageError, "latest successful"):
            process_history(self.spark, self.settings, self.run_id, bronze_snapshot_id=snapshot)

        with patch("electricity_forecast.processing.merge_hourly", side_effect=StorageError("fixture interrupted")):
            with self.assertRaisesRegex(StorageError, "fixture interrupted"):
                process_history(self.spark, self.settings, self.run_id)
        self.assertEqual(len(self.rows("readings")), 4)
        self.assertEqual(len(self.rows("quarantine")), 7)

        replay = process_history(self.spark, self.settings, self.run_id, bronze_snapshot_id=newer)
        self.assertEqual(replay["new_reading_rows"], 0)
        self.assertEqual((replay["complete_hours"], replay["waiting_hours"]), (2, 238))
        self.assertEqual(replay["hourly_source_table"], self.settings.table("readings"))
        last_hours = sorted(self.rows("hourly"), key=lambda row: row.hour_start)[:3]
        self.assertEqual(last_hours[0], first_hours[0])
        self.assertAlmostEqual(last_hours[1].hourly_avg_kw, 0.4)
        self.assertEqual(last_hours[1].source_snapshot_id, replay["readings_snapshot_id"])
        self.assertEqual(last_hours[2], first_hours[2])
        self.assertIn((late_conflict.event_id, "CONFLICTING_READING"),
                      {(row.event_id, row.reason_code) for row in self.rows("quarantine")})
        with postgres_connection(self.base) as connection:
            jobs = connection.execute(
                "SELECT status, source_snapshots FROM ops.job_runs WHERE run_id=%s AND job_key='process_history' ORDER BY attempt",
                (self.run_id,),
            ).fetchall()
        self.assertEqual(jobs, [
            ("SUCCESS", {self.settings.table("bronze"): snapshot}),
            ("FAILED", {self.settings.table("bronze"): newer}),
            ("SUCCESS", {self.settings.table("bronze"): newer}),
        ])


if __name__ == "__main__":
    unittest.main()
