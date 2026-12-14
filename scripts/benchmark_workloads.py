"""Spark feature and Kafka producer workloads with explicit timing boundaries."""

import json
import math
import time
from datetime import datetime, timedelta

from electricity_forecast.features import build_feature_frames
from electricity_forecast.storage import read_iceberg

from run_benchmark import PINNED


ORIGIN_DAY = datetime(2013, 12, 31)
MESSAGES_PER_TRIAL = 1000
FEATURE_VALUES = ("last_completed_hour_kw", "same_target_hour_previous_day_kw",
                  "same_target_hour_previous_week_kw", "mean_previous_24h_kw")


def pinned_template(spark, settings, pins=PINNED):
    periods = {"history": (ORIGIN_DAY - timedelta(days=10), 240), "replay": (ORIGIN_DAY, 24),
               "actual": (ORIGIN_DAY + timedelta(days=1), 1)}
    customers = None
    template = {}
    evidence = {}
    for label, (run_id, snapshot) in pins.items():
        first, hours = periods[label]
        frame = read_iceberg(spark, settings.table("hourly"), snapshot)
        if frame.schema["hour_start"].dataType.simpleString() != "timestamp_ntz":
            raise ValueError("Pinned Step 14 timestamps must be timezone-naive")
        rows = (frame.where(frame.run_id == run_id)
                .select("customer_id", "hour_start", "hourly_avg_kw", "sample_count", "status")
                .limit(2 * hours + 1).collect())
        ids = sorted({row.customer_id for row in rows})
        if customers is None:
            customers = ids
        expected_keys = {(customer, first + timedelta(hours=n)) for customer in customers for n in range(hours)}
        if (len(ids) != 2 or ids != customers or len(rows) != 2 * hours
                or {(row.customer_id, row.hour_start) for row in rows} != expected_keys
                or any(row.status != "COMPLETE" or row.sample_count != 2 or row.hourly_avg_kw is None
                       or not math.isfinite(row.hourly_avg_kw) or row.hourly_avg_kw < 0 for row in rows)):
            raise ValueError(f"Unexpected pinned Step 14 {label} input; check snapshot and hourly coverage")
        evidence[label] = {"run_id": run_id, "snapshot_id": str(snapshot), "complete_hourly_rows": len(rows),
                           "customers": len(ids), "start_inclusive": first.isoformat(),
                           "end_exclusive": (first + timedelta(hours=hours)).isoformat()}
        if label != "actual":
            template[label] = [(ids.index(row.customer_id), int((row.hour_start - first).total_seconds()) // 3600,
                                float(row.hourly_avg_kw)) for row in rows]
    return template, evidence


def feature_trial(spark, settings, trial, template, pins=PINNED):
    from pyspark.sql import functions as F

    history_hours = trial.history_days * 24
    measured_rows = trial.customers * history_hours
    origin_count = trial.customers * 24
    hours = history_hours + 24
    first = ORIGIN_DAY - timedelta(hours=history_hours)
    started = time.perf_counter()
    history = spark.createDataFrame(template["history"], "profile long, template_hour long, hourly_avg_kw double")
    replay = spark.createDataFrame([(house, hour + 240, kw) for house, hour, kw in template["replay"]], history.schema)
    grid = spark.range(trial.customers * hours).selectExpr(
        f"id DIV {hours} AS customer_number", f"pmod(id, {hours}) AS hour_number",
    ).selectExpr("*", "pmod(customer_number, 2) AS profile",
                 f"CASE WHEN hour_number < {history_hours} THEN pmod(hour_number, 240) "
                 f"ELSE 240 + hour_number - {history_hours} END AS template_hour")
    hourly = grid.join(F.broadcast(history.unionByName(replay)), ["profile", "template_hour"]).select(
        F.lit(trial.run_id).alias("run_id"), F.format_string("B%06d", "customer_number").alias("customer_id"),
        F.expr(f"timestamp_ntz'{first.isoformat(sep=' ')}' + make_interval(0,0,0,0,hour_number)").alias("hour_start"),
        "hourly_avg_kw", F.lit(2).alias("sample_count"), F.lit("COMPLETE").alias("status"),
    )
    origins = spark.range(origin_count).select(
        F.lit(trial.run_id).alias("run_id"), F.expr("format_string('B%06d', id DIV 24)").alias("customer_id"),
        F.expr("timestamp_ntz'2013-12-31 00:00:00' + make_interval(0,0,0,0,pmod(id,24))").alias("forecast_origin"),
    )
    input_count = hourly.count()
    ready, missing = build_feature_frames(hourly, origins, settings, created_at=ORIGIN_DAY,
                                          source_snapshots={label: pins[label][1] for label in ("history", "replay")}
                                          | {"hourly": pins["history"][1]})
    ready_stats = ready.agg(F.count("*").alias("rows"),
                            *[F.sum(column).alias(column) for column in FEATURE_VALUES]).first().asDict()
    missing_count = missing.count()
    elapsed = time.perf_counter() - started
    result = {"elapsed_wall_seconds": elapsed, "input_rows": input_count, "output_rows": ready_stats.pop("rows"),
              "history_rows": measured_rows, "origin_day_input_rows": origin_count, "origin_count": origin_count,
              "missing_feature_rows": missing_count, "feature_column_sums_kw": ready_stats}
    result["feature_rows_per_second"] = result["output_rows"] / elapsed
    return result


def check_feature(result):
    if (result["input_rows"] != result["history_rows"] + result["origin_day_input_rows"]
            or result["output_rows"] != result["origin_count"] or result["missing_feature_rows"] != 0
            or any(value is None or not math.isfinite(value) for value in result["feature_column_sums_kw"].values())):
        raise ValueError("Feature benchmark row counts, coverage or computed feature values differ from expectations")


class Kafka:
    def __init__(self, spark, settings):
        self.jvm = spark._jvm
        self.settings = settings
        self.brokers = settings.required_env(settings["kafka"]["bootstrap_servers_env"])
        self.timeout = self.jvm.java.time.Duration.ofSeconds(30)
        self.seconds = self.jvm.java.util.concurrent.TimeUnit.SECONDS
        props = self.properties({"request.timeout.ms": "15000", "default.api.timeout.ms": "30000"})
        self.admin = self.jvm.org.apache.kafka.clients.admin.AdminClient.create(props)
        try:
            self.consumer = self.jvm.org.apache.kafka.clients.consumer.KafkaConsumer(self.properties({
                "key.deserializer": "org.apache.kafka.common.serialization.StringDeserializer",
                "value.deserializer": "org.apache.kafka.common.serialization.StringDeserializer",
                "enable.auto.commit": "false", "allow.auto.create.topics": "false",
            }))
        except BaseException:
            self.admin.close(self.timeout)
            raise

    def properties(self, values):
        props = self.jvm.java.util.Properties()
        for key, value in {"bootstrap.servers": self.brokers, **values}.items():
            props.setProperty(key, value)
        return props

    def close(self):
        try:
            self.consumer.close(self.timeout)
        finally:
            self.admin.close(self.timeout)

    def topics(self):
        return self.consumer.listTopics(self.timeout)

    def offsets(self, topics, exclude=()):
        partitions = self.jvm.java.util.ArrayList()
        for topic in sorted(set(topics) - set(exclude)):
            for info in topics[topic]:
                partitions.add(self.jvm.org.apache.kafka.common.TopicPartition(topic, info.partition()))
        first = self.consumer.beginningOffsets(partitions, self.timeout)
        last = self.consumer.endOffsets(partitions, self.timeout)
        output = {topic: {} for topic in sorted(set(topics) - set(exclude))}
        for partition in partitions:
            output[partition.topic()][str(partition.partition())] = {
                "first": str(first[partition]), "end_exclusive": str(last[partition]),
            }
        return output

    def group_offsets(self):
        groups = self.admin.listConsumerGroups().all().get(30, self.seconds).toArray()
        return {group: sorted((part.topic(), part.partition(), str(offset.offset()))
                              for part, offset in self.admin.listConsumerGroupOffsets(group)
                              .partitionsToOffsetAndMetadata().get(30, self.seconds).items())
                for group in sorted(entry.groupId() for entry in groups)}

    def setup_producer(self, topic):
        # Explicit replica assignments avoid relying on Py4J overload selection for Java shorts.
        replicas = self.settings["kafka"]["replication_factor"]
        # Kafka can return a plain Java Collection, which Py4J does not expose as a Python iterable.
        nodes = sorted(node.id() for node in self.admin.describeCluster().nodes().get(30, self.seconds).toArray())
        if len(nodes) < replicas:
            raise ValueError("Kafka has fewer brokers than the configured replication factor")
        assignments = self.jvm.java.util.HashMap()
        for part in range(self.settings["kafka"]["partitions"]):
            brokers = self.jvm.java.util.ArrayList()
            for replica in range(replicas):
                brokers.add(nodes[(part + replica) % len(nodes)])
            assignments.put(part, brokers)
        new_topic = self.jvm.org.apache.kafka.clients.admin.NewTopic(topic, assignments)
        self.admin.createTopics(self.jvm.java.util.Collections.singleton(new_topic)).all().get(30, self.seconds)
        producer = self.jvm.org.apache.kafka.clients.producer.KafkaProducer(self.properties({
            "key.serializer": "org.apache.kafka.common.serialization.StringSerializer",
            "value.serializer": "org.apache.kafka.common.serialization.StringSerializer",
            "acks": "all", "enable.idempotence": "true", "delivery.timeout.ms": "30000", "max.block.ms": "30000",
        }))
        try:
            producer.partitionsFor(topic)
        except BaseException:
            producer.close(self.timeout)
            raise
        return producer

    def run_producer(self, trial, result):
        producer = self.setup_producer(trial.topic)
        try:
            offsets_before = self.offsets({trial.topic: self.consumer.partitionsFor(trial.topic, self.timeout)})[trial.topic]
            if len(offsets_before) != self.settings["kafka"]["partitions"] or any(
                offsets != {"first": "0", "end_exclusive": "0"} for offsets in offsets_before.values()
            ):
                raise ValueError("Expected a new empty Kafka topic with the configured partition count")
            clock = time.perf_counter
            started = clock()
            outstanding = []
            try:
                for index in range(MESSAGES_PER_TRIAL):
                    delay = started + index / trial.offered_messages_per_second - clock()
                    if delay > 0:
                        time.sleep(delay)
                    key = f"B{index % 50:06d}"
                    payload = json.dumps({"sequence": index, "customer_id": key,
                                          "run_id": trial.run_id, "synthetic": True}, separators=(",", ":"))
                    record = self.jvm.org.apache.kafka.clients.producer.ProducerRecord(trial.topic, key, payload)
                    result["messages_attempted"] += 1
                    outstanding.append(producer.send(record))
                for future in outstanding:
                    future.get(30, self.seconds)
                    result["messages_acknowledged"] += 1
            finally:
                result["elapsed_wall_seconds"] = clock() - started
            offsets_after = self.offsets({trial.topic: self.consumer.partitionsFor(trial.topic, self.timeout)})[trial.topic]
            delta = sum(int(offset["end_exclusive"]) - int(offsets_before[partition]["end_exclusive"])
                        for partition, offset in offsets_after.items())
            acknowledged = result["messages_acknowledged"]
            result.update(input_rows=result["messages_attempted"], output_rows=acknowledged, broker_offset_delta=delta,
                          partition_offsets_before=offsets_before, partition_offsets_after=offsets_after,
                          acknowledged_messages_per_second=acknowledged / result["elapsed_wall_seconds"])
            if acknowledged != MESSAGES_PER_TRIAL or delta != MESSAGES_PER_TRIAL:
                raise ValueError("Kafka broker offsets and acknowledged messages differ from the trial budget")
        finally:
            producer.close(self.timeout)
