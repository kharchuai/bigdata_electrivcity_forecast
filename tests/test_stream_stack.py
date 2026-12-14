"""Opt-in Kafka/HDFS fixture using a dedicated topic and a new TEST run."""

from datetime import timedelta
import json
import os
from unittest import TestCase, skipUnless
from unittest.mock import patch
from uuid import uuid4

from electricity_forecast.config import load_config
from electricity_forecast.storage import create_spark, postgres_connection
from electricity_forecast.stream import RUN_HEADER, ingest, stream_plan
from electricity_forecast.stream_replay import _send_records


@skipUnless(os.environ.get("RUN_STREAM_STACK_TESTS") == "1", "requires the isolated Step 10 Kafka fixture")
class StreamingStackTests(TestCase):
    def test_offset_retry_and_two_household_replay(self):
        from pyspark.errors import StreamingQueryException
        from pyspark.sql import functions as F

        settings = load_config(os.environ["STEP10_FIXTURE_CONFIG"])
        settings.validate_connections()
        self.assertEqual(settings["kafka"]["topic"], "electricity_readings_step10_test")
        self.assertEqual(settings["streaming"]["run_type"], "TEST")
        self.assertEqual(settings["source"]["customer_count"], 2)
        run_id = f"london-stream-step10-test-{uuid4().hex[:12]}"
        print("STEP10_FIXTURE_RUN=" + run_id, flush=True)
        spark = create_spark(settings, "electricity-step10-fixture")
        self.addCleanup(spark.stop)
        plan = stream_plan(spark, settings, run_id)
        start = plan.window.demo_start
        first_customer, second_customer = plan.customers

        def event(customer, slot, energy, **overrides):
            return {
                "schema_version": 1, "run_id": run_id, "customer_id": customer, "phase": "replay",
                "reading_end": (start + timedelta(minutes=slot * 30)).isoformat(), "energy_kwh": energy,
                "source_file": plan.source_dir + "/LCL-June2015v2_1.csv", "source_row": slot + 2,
                **overrides,
            }

        def rows(key):
            return spark.table(settings.table(key)).where(F.col("run_id") == run_id)

        def send_raw(payload, header=None):
            jvm = spark._jvm
            props = jvm.java.util.Properties()
            for key, value in {
                "bootstrap.servers": settings.required_env(settings["kafka"]["bootstrap_servers_env"]),
                "key.serializer": "org.apache.kafka.common.serialization.StringSerializer",
                "value.serializer": "org.apache.kafka.common.serialization.StringSerializer", "acks": "all",
            }.items():
                props.setProperty(key, value)
            client = jvm.org.apache.kafka.clients.producer.KafkaProducer(props)
            try:
                message = jvm.org.apache.kafka.clients.producer.ProducerRecord(
                    settings["kafka"]["topic"], first_customer, payload,
                )
                if header is not None:
                    message.headers().add(RUN_HEADER, bytearray(header.encode()))
                client.send(message).get()
            finally:
                client.close()

        initial = [event(first_customer, 1, "0.6"), event(second_customer, 1, "0"),
                   event(second_customer, 2, "0.8")]
        _send_records(spark, settings, plan, initial, 0)
        send_raw("{unowned malformed")
        send_raw(json.dumps(initial[0]), "another-run")
        with patch("electricity_forecast.stream._replay_silver", side_effect=RuntimeError("fixture-after-bronze")):
            with self.assertRaisesRegex(StreamingQueryException, "fixture-after-bronze"):
                ingest(spark, settings, run_id)
        self.assertEqual(rows("bronze").count(), 3)
        self.assertEqual(rows("readings").count(), 0)

        partial = ingest(spark, settings, run_id)
        self.assertEqual((partial["new_reading_rows"], partial["complete_hours"], partial["waiting_hours"]),
                         (3, 1, 47))
        waiting = rows("hourly").where((F.col("hour_start") == start) & (F.col("customer_id") == first_customer)).first()
        self.assertEqual(waiting.status, "WAITING_FOR_DATA")
        self.assertIsNone(waiting.hourly_avg_kw)
        self.assertEqual(waiting.missing_intervals, [start + timedelta(hours=1)])
        completed_early = rows("hourly").where(
            (F.col("hour_start") == start) & (F.col("customer_id") == second_customer)
        ).first()
        self.assertAlmostEqual(completed_early.hourly_avg_kw, 0.8)
        print("STEP10_FIXTURE_PARTIAL_CHECKED", flush=True)

        rest = [event(first_customer, 2, "0.8")]
        rest += [event(customer, slot, "1") for slot in range(3, 49) for customer in plan.customers]
        rest += [
            event(first_customer, 1, "0.6000"), event(second_customer, 2, "99"),
            event(first_customer, 0, "7"), event(first_customer, 50, "8", phase="actual"),
            event(first_customer, 3, "-1"), event(first_customer, 3, "NaN"),
            event(first_customer, 1, "0.6", reading_end="2013-12-31T00:31:00"),
        ]
        _send_records(spark, settings, plan, rest, 0)
        send_raw("{broken", run_id)
        final = ingest(spark, settings, run_id)
        self.assertEqual((final["new_reading_rows"], final["complete_hours"], final["waiting_hours"]), (93, 48, 0))
        self.assertEqual(rows("bronze").count(), 104)
        self.assertEqual(rows("readings").select("customer_id", "reading_end").distinct().count(), 96)
        self.assertEqual(rows("readings").count(), 96)
        zero = rows("readings").where(
            (F.col("customer_id") == second_customer) & (F.col("reading_end") == start + timedelta(minutes=30))
        ).first()
        self.assertEqual(zero.power_kw, 0)
        first_hour = rows("hourly").where(
            (F.col("hour_start") == start) & (F.col("customer_id") == first_customer)
        ).first()
        self.assertAlmostEqual(first_hour.hourly_avg_kw, 1.4)
        self.assertEqual(rows("hourly").where(
            (F.col("hour_start") == start) & (F.col("customer_id") == second_customer)
        ).first(), completed_early)
        faults = {row.reason_code: row["count"] for row in rows("quarantine").groupBy("reason_code").count().collect()}
        self.assertEqual(faults, {"CONFLICTING_READING": 1, "OUTSIDE_STREAM_WINDOW": 2, "NEGATIVE_ENERGY": 1,
                                  "NONFINITE_ENERGY": 1, "OFF_GRID_TIMESTAMP": 1, "INVALID_STREAM_PAYLOAD": 1})
        drained = ingest(spark, settings, run_id)
        self.assertEqual((drained["batches"], drained["new_reading_rows"]), (0, 0))
        with postgres_connection(settings) as connection:
            connection.execute("SET TRANSACTION READ ONLY")
            jobs = connection.execute(
                "SELECT status, input_rows, metrics FROM ops.job_runs WHERE run_id=%s ORDER BY attempt", (run_id,),
            ).fetchall()
        self.assertEqual([row[0] for row in jobs], ["FAILED", "SUCCESS", "SUCCESS", "SUCCESS"])
        self.assertEqual([row[1] for row in jobs[1:]], [3, 101, 0])
        self.assertTrue(jobs[2][2]["kafka_offsets"])
        self.assertIsInstance(jobs[2][2]["hourly_snapshot_id"], str)
        print("STEP10_FIXTURE_VERIFIED=" + json.dumps({
            "run_id": run_id, "tasks": final, "faults": faults, "bronze_rows": 104, "silver_rows": 96,
            "retry_attempts": [row[0] for row in jobs],
        }), flush=True)
