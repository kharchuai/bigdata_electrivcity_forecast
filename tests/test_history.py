"""Local and opt-in Docker tests for the London historical load."""

from contextlib import redirect_stdout
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
from io import StringIO
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

from electricity_forecast.cli import main
from electricity_forecast.config import Settings, load_config
from electricity_forecast.replay import (
    HistoryWindow, _energy_key, _scan_file, _select_customers, load_history, source_manifest,
)
from electricity_forecast.storage import (
    ICEBERG_SCHEMAS, PARTITIONS, StorageError, create_spark, postgres_connection, sql_identifier,
)

HEADER = "LCLid,stdorToU,DateTime,KWH/hh (per half hour) \r\n"
PATTERN = "LCL-June2015v2_*.csv"


def fixture_csv(directory, index, lines):
    path = Path(directory) / f"LCL-June2015v2_{index}.csv"
    path.write_bytes((HEADER + "\r\n".join(lines) + "\r\n").encode())
    return path


class HistoryContractTests(unittest.TestCase):
    def test_default_windows_use_reading_ends_and_cover_last_target(self):
        window = HistoryWindow.from_settings(load_config())
        self.assertEqual(window.start, datetime(2012, 12, 30))
        self.assertEqual(window.demo_start, datetime(2014, 1, 1))
        self.assertEqual(window.replay_end, datetime(2014, 2, 28))
        self.assertEqual(window.actual_end, datetime(2014, 2, 28, 1))
        self.assertEqual(window.expected_counts(), {"history": 17616, "replay": 2784, "actual": 2})
        self.assertIsNone(window.scope(window.start, after_second=False))
        self.assertEqual(window.scope(window.demo_start, after_second=False), "history")
        self.assertEqual(window.scope(window.demo_start, after_second=True), "replay")
        self.assertEqual(window.scope(window.replay_end, after_second=False), "replay")
        self.assertEqual(window.scope(window.replay_end, after_second=True), "actual")
        self.assertIsNone(window.scope(window.actual_end, after_second=True))

    def test_reads_exact_bytes_and_preserves_invalid_rows(self):
        with tempfile.TemporaryDirectory() as folder:
            window = HistoryWindow.from_settings(load_config())
            path = fixture_csv(folder, 1, [
                f"MAC000002,Std,{window.start}.0000000, 0",
                f"MAC000002,Std,{window.start + timedelta(minutes=30)}.0000000, 0 ",
                f"MAC000002,Std,{window.start + timedelta(hours=1)}.0000001, Null",
                "MAC000002,Std,bad,NaN",
                'MAC000002,Std,"',
                f"MAC000002,Std,{window.demo_start}.0000001, 3",
            ])
            source, = source_manifest(Path(folder), PATTERN)
            self.assertEqual(source.sha256, hashlib.sha256(path.read_bytes()).hexdigest())
            self.assertEqual(source.size, path.stat().st_size)
            zero, invalid, bad_time, malformed, after_midnight, summary = list(
                _scan_file(source, directory=folder, window=window),
            )
            self.assertEqual(zero[2], 3)
            self.assertEqual(zero[5][3], " 0 ")
            self.assertEqual(zero[6:10], (window.start + timedelta(minutes=30), "0", [], "history"))
            self.assertEqual(invalid[8], ["OFF_GRID_TIMESTAMP", "MISSING_ENERGY"])
            self.assertEqual(bad_time[8:10], (["INVALID_TIMESTAMP", "NONFINITE_ENERGY"], "unclassified"))
            self.assertIn("INVALID_CSV_RECORD", malformed[8])
            self.assertEqual(after_midnight[9], "replay")
            self.assertEqual(summary[10:], (6, ["MAC000002"]))

            path.write_bytes(path.read_bytes() + b"\n")
            with self.assertRaisesRegex(StorageError, "source changed"):
                list(_scan_file(source, directory=folder, window=window))

    def test_invalid_headers_are_rejected_before_archival(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "LCL-June2015v2_0.csv"
            path.write_text("LCLid,DateTime\n", encoding="utf-8")
            with self.assertRaisesRegex(StorageError, "Unexpected London CSV header"):
                source_manifest(Path(folder), PATTERN)

    def test_coverage_uses_finite_decimal_values_and_preserves_zero(self):
        self.assertEqual(_energy_key("0.0500"), _energy_key("5e-2"))
        self.assertNotEqual(_energy_key("0.05"), _energy_key("0.050000000000000000001"))
        self.assertEqual(_energy_key(" -0 "), ("0", None))
        for value, issue in (("", "MISSING_ENERGY"), ("NaN", "NONFINITE_ENERGY"), ("-1", "NEGATIVE_ENERGY"),
                             ("1,5", "INVALID_ENERGY"), ("1e999", "ENERGY_OUT_OF_RANGE")):
            self.assertEqual(_energy_key(value), (None, issue))

    def test_demo_cohort_uses_history_coverage_and_stable_order(self):
        coverage = [
            {"customer_id": customer, "missing_slots": {"history": history, "replay": replay, "actual": 2}}
            for customer, history, replay in (
                ("MAC000010", 0, 10), ("MAC000001", 1, 0), ("MAC000002", 0, 0),
            )
        ]
        self.assertEqual(_select_customers(coverage, [], 1), ["MAC000002"])
        self.assertEqual(_select_customers(coverage, ["MAC000010"], 1), ["MAC000010"])
        with self.assertRaisesRegex(StorageError, "MAC000001"):
            _select_customers(coverage, ["MAC000001"], 1)
        with self.assertRaisesRegex(StorageError, "Only 2 households"):
            _select_customers(coverage, [], 3)

    def test_cli_dispatches_load_history_and_closes_spark(self):
        settings = load_config()
        with patch("electricity_forecast.cli.load_config", return_value=settings), \
             patch.object(Settings, "validate_connections") as check, \
             patch("electricity_forecast.storage.create_spark") as create, \
             patch("electricity_forecast.replay.load_history", return_value={"bronze_rows": 1}) as load, \
             redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["load-history", "--run-id", "demo"]), 0)
        check.assert_called_once()
        load.assert_called_once_with(create.return_value, settings, "demo")
        create.return_value.stop.assert_called_once()
        self.assertEqual(json.loads(output.getvalue()), {"bronze_rows": 1})


@unittest.skipUnless(os.environ.get("RUN_HISTORY_TESTS") == "1", "requires the Docker history fixture stack")
class HistoryStackTests(unittest.TestCase):
    def test_archived_history_tracks_provenance_and_is_retry_safe(self):
        from pyspark.sql import functions as F

        base = load_config()
        suffix = uuid4().hex
        run_id = f"history_test_{suffix}"
        table = f"{base.table('bronze')}_{run_id}"
        location = f"{base.warehouse}/{table.split('.', 1)[1].replace('.', '/')}"
        test_root = f"{base.hdfs_root}/source/{run_id}"
        spark = create_spark(base, "electricity-history-fixture")
        self.addCleanup(spark.stop)

        def clean():
            with postgres_connection(base) as connection:
                connection.execute("DELETE FROM ops.job_runs WHERE run_id = %s", (run_id,))
                connection.execute("DELETE FROM ops.runs WHERE run_id = %s AND run_type = 'TEST'", (run_id,))
            path = spark._jvm.org.apache.hadoop.fs.Path
            fs = path(test_root).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
            row = spark.sql(f"DESCRIBE TABLE EXTENDED {sql_identifier(table)}").where("col_name = 'Location'").first()
            if not table.endswith(run_id) or row is None or row.data_type.rstrip("/") != location:
                raise AssertionError(f"Unexpected history test table location: {row}")
            spark.sql(f"DROP TABLE {sql_identifier(table)}")
            for target in (location, test_root):
                if fs.exists(path(target)) and not fs.delete(path(target), True):
                    raise AssertionError(f"Could not remove history test path: {target}")

        spark.sql(f"CREATE TABLE {sql_identifier(table)} ({ICEBERG_SCHEMAS['bronze']}) USING iceberg "
                  f"PARTITIONED BY ({PARTITIONS['bronze']}) LOCATION '{location}'")
        self.addCleanup(clean)
        with tempfile.TemporaryDirectory(prefix="London fixture ") as folder:
            data = deepcopy(base.data)
            data["source"].update(path=folder, customer_count=1)
            data["demo"].update(date="2013-12-31", history_days=10, end_date="2014-01-01")
            data["source"]["customer_ids"] = ["MAC000002"]
            data["training"].update(train_days=1, validation_days=1, test_days=1)
            data["hdfs"]["root_uri"] = test_root
            data["iceberg"]["tables"]["bronze"] = table.split(".", 1)[1]
            settings = replace(base, data=data)
            window = HistoryWindow.from_settings(settings)
            slots = (window.actual_end - window.start) // timedelta(minutes=30)
            lines = []
            for customer in ("MAC000001", "MAC000002", "MAC000010"):
                for i in range(1, slots + 1):
                    if customer != "MAC000001" or i != slots:
                        stamp = window.start + timedelta(minutes=30 * i)
                        lines.append(f"{customer},Std,{stamp}.0000000, 0.50 ")
            first = window.start + timedelta(minutes=30)
            path = fixture_csv(folder, 1, lines + [
                f"MAC000002,Std,{first}.0000000, 0.500 ",
                f"MAC000002,Std,{first}.0000000, Null",
                f"MAC000002,Std,{window.start}.0000000, 99",
                f"MAC000002,Std,{window.demo_start}.0000001, 99",
                "MAC000002,Std,unknown, 0",
                "invalid,Std,unknown, NaN",
            ])
            other = fixture_csv(folder, 2, [
                f"MAC000001,Std,{window.replay_end + timedelta(minutes=30)}.0000000, 0.51 ",
            ])
            total_input = len(lines) + 7
            result = load_history(spark, settings, run_id, run_type="TEST")
            self.assertEqual(result["customer_ids"], ["MAC000002"])
            self.assertEqual(result["scanned_rows"], total_input)
            self.assertEqual(result["bronze_history_rows"], 482)
            self.assertEqual(result["bronze_unclassified_rows"], 2)
            self.assertIsNotNone(result["bronze_snapshot_id"])

            rows = spark.table(table).where(F.col("run_id") == run_id).collect()
            self.assertEqual(len(rows), 484)
            source_lines = path.read_text().splitlines()
            for row in rows:
                payload = json.loads(row.raw_payload)
                self.assertEqual(payload["raw_line"], source_lines[row.source_row_number - 1])
                self.assertNotIn(", 99", payload["raw_line"])
                self.assertTrue(row.source_file.endswith("/csv/" + path.name))
                self.assertEqual(payload["energy_unit"], "kWh")
            archived = spark.read.text(result["manifest_uri"]).first().value
            self.assertEqual(
                {item["name"]: item["sha256"] for item in json.loads(archived)["files"]},
                {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (path, other)},
            )
            report = json.loads(spark.read.text(result["coverage_uri"]).first().value)
            self.assertEqual(report["households"][0]["missing_slots"]["actual"], 2)
            self.assertEqual(report["households"][0]["conflicting_slots"], 1)

            retry = load_history(spark, settings, run_id, run_type="TEST")
            self.assertEqual(retry["cohort_uri"], result["cohort_uri"])
            self.assertEqual(spark.table(table).where(F.col("run_id") == run_id).count(), len(rows))
            latest = spark.table(table).where(F.col("run_id") == run_id).collect()
            self.assertEqual({r.event_id: r.received_at for r in latest}, {r.event_id: r.received_at for r in rows})
            with postgres_connection(base) as connection:
                jobs = connection.execute(
                    "SELECT status, input_rows, output_rows, metrics FROM ops.job_runs WHERE run_id = %s ORDER BY attempt",
                    (run_id,),
                ).fetchall()
            self.assertEqual([row[:3] for row in jobs], [("SUCCESS", total_input, 484)] * 2)
            self.assertEqual(jobs[0][3]["manifest_uri"], result["manifest_uri"])


if __name__ == "__main__":
    unittest.main()
