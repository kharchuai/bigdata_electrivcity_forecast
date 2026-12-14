"""Meaningful local checks for time boundaries, bad config and init contracts."""

from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
import csv
from dataclasses import replace
from datetime import datetime, timezone
from io import StringIO
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import yaml

from electricity_forecast.cli import main
from electricity_forecast.config import ConfigError, PROJECT_ROOT, load_config, validate_config
from electricity_forecast.contracts import ContractError, ReadingEvent, target_window, parse_timestamp
from electricity_forecast.infrastructure import initialize
from electricity_forecast.metrics import safe_error
from electricity_forecast.storage import (ACTUAL_SAMPLE_COUNT_CHECK, LONDON_READINGS_CONTRACT,
    LONDON_READINGS_PROPERTY, StorageError, init_postgres, inspect_london_postgres,
    migrate_london_postgres, provision_london_readings, sql_identifier)


class ConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.settings = load_config(env_file="tests/connection.env")
        self.data = deepcopy(self.settings.data)

    def test_default_config(self):
        self.assertEqual(self.settings.warehouse, "hdfs://namenode:8020/electricity/warehouse")

    def test_london_source_config_without_dataset(self):
        config = PROJECT_ROOT / "configs" / "local.yaml"
        with tempfile.TemporaryDirectory() as directory:
            settings = load_config(config, project_root=directory)
            self.assertEqual(settings["source"], {
                "dataset": "low_carbon_london",
                "path": "data/london/Small LCL Data",
                "file_glob": "LCL-June2015v2_*.csv",
                "delimiter": ",",
                "decimal_separator": ".",
                "input_unit": "kWh",
                "sample_minutes": 30,
                "customer_count": 50,
                "customer_ids": [],
            })
            self.assertEqual(settings["demo"]["date"], "2012-11-02")
            self.assertEqual(settings["demo"]["end_date"], "2014-02-28")
            self.assertEqual(
                tuple(settings["training"][key] for key in ("warmup_days", "train_days", "validation_days", "test_days")),
                (7, 240, 60, 60),
            )
            self.assertEqual(settings["demo"]["history_days"], 367)
            self.assertIs(type(settings["source"]["sample_minutes"]), int)
            source_path = settings.path(settings["source"]["path"])
            self.assertEqual(source_path, settings.project_root / "data" / "london" / "Small LCL Data")
            self.assertFalse(source_path.exists())

    def test_missing_key_has_context(self):
        del self.data["source"]["path"]
        with self.assertRaisesRegex(ConfigError, "source.path"):
            validate_config(self.data)

    def test_boolean_is_not_a_count(self):
        self.data["source"]["customer_count"] = True
        with self.assertRaisesRegex(ConfigError, "customer_count"):
            validate_config(self.data)

    def test_wrong_training_split(self):
        self.data["training"]["train_days"] += 1
        with self.assertRaisesRegex(ConfigError, "history_days"):
            validate_config(self.data)

    def test_training_configuration_selects_one_supported_cpu_estimator(self):
        self.assertEqual(self.settings["training"]["algorithm"], "spark_xgboost")
        self.assertEqual(self.settings["training"]["params"]["max_depth"], 6)
        self.data["training"]["algorithm"] = "random_forest"
        with self.assertRaisesRegex(ConfigError, "training.algorithm"):
            validate_config(self.data)

    def test_duplicate_customers(self):
        self.data["source"].update(customer_count=2, customer_ids=["MT_001", "MT_001"])
        with self.assertRaisesRegex(ConfigError, "unique"):
            validate_config(self.data)

    def test_inconsistent_customer_count(self):
        self.data["source"]["customer_ids"] = ["MT_001"]
        with self.assertRaisesRegex(ConfigError, "customer_count"):
            validate_config(self.data)

    def test_unquoted_yaml_date_rejected(self):
        from datetime import date
        self.data["demo"]["date"] = date(2013, 12, 31)
        with self.assertRaisesRegex(ConfigError, "demo.date"):
            validate_config(self.data)

    def test_invalid_calendar_date_rejected(self):
        self.data["demo"]["date"] = "2013-02-30"
        with self.assertRaisesRegex(ConfigError, "demo.date"):
            validate_config(self.data)

    def test_demo_end_date_must_follow_start_date(self):
        self.data["demo"]["end_date"] = self.data["demo"]["date"]
        with self.assertRaisesRegex(ConfigError, "demo.end_date"):
            validate_config(self.data)

    def test_late_origin_requires_extra_actual_hour(self):
        self.data["demo"]["extra_actual_hours"] = 0
        with self.assertRaisesRegex(ConfigError, "extra_actual_hours"):
            validate_config(self.data)

    def test_invalid_iceberg_identifier(self):
        self.data["iceberg"]["tables"]["bronze"] = "bronze.raw;drop"
        with self.assertRaisesRegex(ConfigError, "namespace.table"):
            validate_config(self.data)

    def test_invalid_source_unit(self):
        self.data["source"]["input_unit"] = "kW"
        with self.assertRaisesRegex(ConfigError, "input_unit"):
            validate_config(self.data)

    def test_unsupported_london_source_options(self):
        for key, value in (
            ("dataset", "uci"),
            ("file_glob", ""),
            ("file_glob", "*.txt"),
            ("file_glob", "../LCL-June2015v2_*.csv"),
            ("delimiter", ";"),
            ("decimal_separator", ","),
        ):
            with self.subTest(key=key, value=value), self.assertRaisesRegex(ConfigError, rf"source\.{key}"):
                data = deepcopy(self.data)
                data["source"][key] = value
                validate_config(data)

    def test_invalid_sampling_intervals(self):
        for value in (True, 30.0, "30", 15, 60):
            with self.subTest(value=value), self.assertRaisesRegex(ConfigError, r"source\.sample_minutes"):
                self.data["source"]["sample_minutes"] = value
                validate_config(self.data)

    def test_insufficient_feature_warmup(self):
        self.data["features"]["previous_week_lag_days"] = 8
        with self.assertRaisesRegex(ConfigError, "warmup"):
            validate_config(self.data)

    def test_nonfinite_sleep_rejected(self):
        self.data["demo"]["replay_sleep_seconds"] = float("nan")
        with self.assertRaisesRegex(ConfigError, "finite"):
            validate_config(self.data)

    def test_paths_do_not_depend_on_working_directory(self):
        old = Path.cwd()
        with tempfile.TemporaryDirectory() as directory:
            try:
                os.chdir(directory)
                settings = load_config()
                self.assertEqual(settings.path("data/input.csv"), PROJECT_ROOT / "data" / "input.csv")
                self.assertEqual(
                    settings.path(settings["source"]["path"]),
                    PROJECT_ROOT / "data" / "london" / "Small LCL Data",
                )
            finally:
                os.chdir(old)

    def test_process_environment_overrides_dotenv(self):
        with patch.dict(os.environ, {"PGPASSWORD": "overridden-test-password"}):
            settings = load_config(env_file="tests/connection.env")
        self.assertEqual(settings.postgres_kwargs()["password"], "overridden-test-password")
        self.assertNotIn("overridden-test-password", repr(settings))

    def test_missing_credentials_only_block_connection_commands(self):
        settings = replace(self.settings, env={})
        with self.assertRaisesRegex(ConfigError, "PGPORT"):
            settings.validate_connections()

    def test_bad_port_is_clear(self):
        environment = dict(self.settings.env, PGPORT="bad")
        with self.assertRaisesRegex(ConfigError, "port"):
            replace(self.settings, env=environment).postgres_kwargs()

    def test_same_postgres_role_cannot_have_two_passwords(self):
        environment = dict(self.settings.env, ICEBERG_PASSWORD="different-test-password")
        with self.assertRaisesRegex(ConfigError, "same password"):
            replace(self.settings, env=environment).validate_connections()

    def test_catalog_database_is_separate(self):
        environment = dict(self.settings.env, ICEBERG_DATABASE=self.settings.required_env("PGDATABASE"))
        with self.assertRaisesRegex(ConfigError, "distinct databases"):
            replace(self.settings, env=environment).validate_connections()

    def test_standalone_master_is_rejected_in_lab_setup(self):
        environment = dict(self.settings.env, SPARK_MASTER_URL="spark://spark-master:7077")
        with self.assertRaisesRegex(ConfigError, "local"):
            replace(self.settings, env=environment).validate_connections()

    def test_bootstrap_topic_mismatch_is_clear(self):
        environment = dict(self.settings.env, KAFKA_TOPIC="another_topic")
        with self.assertRaisesRegex(ConfigError, "KAFKA_TOPIC differs"):
            replace(self.settings, env=environment).validate_connections()

    def test_bootstrap_hdfs_root_mismatch_is_clear(self):
        environment = dict(self.settings.env, HDFS_ROOT_URI="hdfs://namenode:8020/other")
        with self.assertRaisesRegex(ConfigError, "HDFS_ROOT_URI differs"):
            replace(self.settings, env=environment).validate_connections()

    def test_bootstrap_partition_mismatch_is_clear(self):
        environment = dict(self.settings.env, KAFKA_PARTITIONS="1")
        with self.assertRaisesRegex(ConfigError, "KAFKA_PARTITIONS differs"):
            replace(self.settings, env=environment).validate_connections()


class ContractTests(unittest.TestCase):
    def event(self, **changes):
        row = dict(run_id="test", customer_id="MAC000002", interval_start="2013-12-31T08:30:00",
                   reading_end="2013-12-31T09:00:00", power_kw=0, source="fixture")
        row.update(changes)
        return ReadingEvent.from_mapping(row)

    def test_zero_is_valid(self):
        self.assertEqual(self.event().power_kw, 0)

    def test_end_boundary_belongs_to_previous_hour(self):
        self.assertEqual(self.event().hour_start, parse_timestamp("2013-12-31T08:00:00"))

    def test_midnight_reading_belongs_to_previous_day(self):
        event = self.event(
            interval_start="2013-12-31T23:30:00", reading_end="2014-01-01T00:00:00",
        )
        self.assertEqual(event.hour_start, datetime(2013, 12, 31, 23))
        self.assertEqual(event.key, ("test", "MAC000002", datetime(2014, 1, 1)))

    def test_first_half_hour_accepts_general_customer_id_and_preserves_kw(self):
        event = self.event(
            customer_id="MT_001", interval_start="2013-12-31T08:00:00",
            reading_end="2013-12-31T08:30:00", power_kw=1.2,
        )
        self.assertEqual(event.customer_id, "MT_001")
        self.assertEqual(event.power_kw, 1.2)

    def test_time_zone_inputs_rejected(self):
        for value in ("2013-12-31T09:00:00Z", "2013-12-31T16:00:00+07:00",
                      datetime(2013, 12, 31, 9, tzinfo=timezone.utc)):
            with self.subTest(value=value), self.assertRaisesRegex(ContractError, "without a time zone"):
                self.event(reading_end=value)

    def test_invalid_power_values(self):
        for value in (-1, "abc", None, float("nan"), float("inf"), True):
            with self.subTest(value=value), self.assertRaises(ContractError):
                self.event(power_kw=value)

    def test_source_clock_is_preserved(self):
        event = self.event()
        self.assertEqual(event.reading_end, datetime(2013, 12, 31, 9))
        self.assertIsNone(event.reading_end.tzinfo)
        self.assertEqual(event.as_dict()["reading_end"], "2013-12-31T09:00:00")

    def test_invalid_timestamp_rejected(self):
        for value in ("not-a-date", None, 123, True):
            with self.subTest(value=value), self.assertRaises(ContractError):
                parse_timestamp(value)

    def test_off_grid_rejected(self):
        with self.assertRaisesRegex(ContractError, "grid"):
            self.event(interval_start="2013-12-31T08:31:00", reading_end="2013-12-31T09:01:00")

    def test_fifteen_minute_reading_rejected(self):
        with self.assertRaisesRegex(ContractError, "exactly 30 minutes"):
            self.event(reading_end="2013-12-31T08:45:00")

    def test_nonzero_seconds_and_fraction_rejected(self):
        for seconds in ("01", "00.000001"):
            with self.subTest(seconds=seconds), self.assertRaisesRegex(ContractError, "grid"):
                self.event(
                    interval_start=f"2013-12-31T08:30:{seconds}",
                    reading_end=f"2013-12-31T09:00:{seconds}",
                )

    def test_extra_fractional_digits_are_removed_only_if_zero(self):
        event = self.event(
            interval_start="2013-12-31T08:30:00.0000000", reading_end="2013-12-31T09:00:00.0000000",
        )
        self.assertEqual(event, self.event())
        for field, timestamp in (
            ("interval_start", "2013-12-31T08:30:00.0000001"),
            ("reading_end", "2013-12-31T09:00:00.0000001"),
            ("reading_end", "2013-12-31T09:00:00.00000001"),
        ):
            with self.subTest(field=field, timestamp=timestamp), self.assertRaisesRegex(ContractError, "grid"):
                self.event(**{field: timestamp})

    def test_forecast_crosses_midnight_correctly(self):
        start, end = target_window("2013-12-31T23:00:00")
        self.assertEqual(start, parse_timestamp("2014-01-01T00:00:00"))
        self.assertEqual(end, parse_timestamp("2014-01-01T01:00:00"))

    def test_non_hour_origin_rejected(self):
        with self.assertRaisesRegex(ContractError, "whole hour"):
            target_window("2013-12-31T09:15:00")

    def test_contract_roundtrip(self):
        original = self.event(producer_sent_at="2013-12-31T09:00:01")
        self.assertEqual(ReadingEvent.from_mapping(original.as_dict()), original)

    def test_fixture_row_validity(self):
        with (PROJECT_ROOT / "tests" / "readings_sample.csv").open(encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                with self.subTest(case=row["case"]):
                    if row["expected_valid"] == "true":
                        ReadingEvent.from_mapping(row)
                    else:
                        with self.assertRaises(ContractError):
                            ReadingEvent.from_mapping(row)

    def test_fixture_expected_hourly_results(self):
        groups = {}
        with (PROJECT_ROOT / "tests" / "readings_sample.csv").open(encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                if row["case"] in ("complete", "duplicate", "missing", "conflict"):
                    groups.setdefault(row["case"], []).append(ReadingEvent.from_mapping(row))
        for case in ("complete", "duplicate"):
            unique = {event.key: event.power_kw for event in groups[case]}
            self.assertEqual(len(unique), 2)
            self.assertEqual(sum(unique.values()) / 2, 25)
        self.assertEqual(len(groups["duplicate"]), 3)
        self.assertEqual(len({event.key for event in groups["missing"]}), 1)
        self.assertEqual(len({event.key for event in groups["conflict"]}), 1)
        self.assertEqual(len({event.power_kw for event in groups["conflict"]}), 2)


class InfrastructureContractTests(unittest.TestCase):
    def test_old_postgres_time_columns_block_init_before_ddl(self):
        settings = load_config(env_file="tests/connection.env")
        with patch("electricity_forecast.storage.postgres_connection") as connect:
            connection = connect.return_value.__enter__.return_value
            connection.execute.return_value.fetchall.return_value = [("ops", "runs", "started_at")]
            with self.assertRaisesRegex(StorageError, "Back up and migrate"):
                init_postgres(settings)
            # The compatibility query runs, but the CREATE TABLE script must not.
            self.assertEqual(connection.execute.call_count, 1)

    def test_failed_table_init_closes_spark_and_propagates_error(self):
        settings = load_config(env_file="tests/connection.env")
        with patch("electricity_forecast.infrastructure.init_postgres"), \
             patch("electricity_forecast.infrastructure.create_spark") as factory, \
             patch("electricity_forecast.infrastructure.init_iceberg_tables", side_effect=RuntimeError("table failure")):
            with self.assertRaisesRegex(RuntimeError, "table failure"):
                initialize(settings)
            factory.return_value.stop.assert_called_once()

    def test_invalid_settings_do_not_start_initialization(self):
        settings = replace(load_config(env_file="tests/connection.env"), env={})
        with patch("electricity_forecast.infrastructure.init_postgres") as init_pg:
            with self.assertRaises(ConfigError):
                initialize(settings)
            init_pg.assert_not_called()

    def test_sql_identifier_rejects_injection(self):
        self.assertEqual(sql_identifier("lakehouse.silver.readings_15min"), "`lakehouse`.`silver`.`readings_15min`")
        with self.assertRaises(ValueError):
            sql_identifier("table; DROP TABLE x")

    def test_credentials_redacted_from_errors(self):
        settings = replace(load_config(), env={"PGPASSWORD": "secret-for-test"})
        self.assertNotIn("secret-for-test", safe_error(ValueError("password=secret-for-test"), settings))

    def test_cli_validation_does_not_require_services(self):
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["validate-config"]), 0)
        self.assertIn("Configuration valid", output.getvalue())

    def test_cli_bad_file_returns_nonzero(self):
        with self.assertLogs(level="ERROR"):
            self.assertEqual(main(["validate-config", "--config", "does-not-exist.yaml"]), 1)


class LondonMigrationTests(unittest.TestCase):
    def setUp(self):
        self.settings = load_config(env_file="tests/connection.env")
        connection_patch = patch("electricity_forecast.storage.postgres_connection")
        self.connect = connection_patch.start()
        self.addCleanup(connection_patch.stop)
        self.connection = self.connect.return_value.__enter__.return_value
        self.query = self.connection.execute.return_value

    def check_row(self, count, *, valid=True, name=ACTUAL_SAMPLE_COUNT_CHECK):
        return name, f"CHECK ((sample_count = {count}))", valid

    def statements(self):
        return [call.args[0] for call in self.connection.execute.call_args_list]

    def test_postgres_preflight_uses_read_only_transaction_and_reports_incompatible_rows(self):
        self.query.fetchone.side_effect = [(44, 6), (3,)]
        self.query.fetchall.return_value = [self.check_row(4)]
        self.assertEqual(inspect_london_postgres(self.settings),
                         {"state": "legacy", "sample_count": 4, "incompatible_rows": 3})
        self.connect.assert_called_once_with(self.settings)
        self.assertIn("REPEATABLE READ, READ ONLY", self.statements()[0])
        self.assertFalse(any("ALTER TABLE" in sql or "LOCK TABLE" in sql for sql in self.statements()))

    def test_postgres_migration_locks_before_catalog_and_data_recheck_then_verifies(self):
        self.query.fetchone.side_effect = [("forecast.actual_hourly",), (44, 6), (0,), (44, 6)]
        self.query.fetchall.side_effect = [[self.check_row(4)], [self.check_row(2)]]
        self.assertEqual(migrate_london_postgres(self.settings), "migrated")
        statements = self.statements()
        self.assertIn("lock_timeout", statements[1])
        self.assertIn("ACCESS EXCLUSIVE", statements[3])
        self.assertIn("pg_constraint", statements[5])
        self.assertIn("sample_count IS DISTINCT FROM 2", statements[6])
        self.assertIn(f"DROP CONSTRAINT {ACTUAL_SAMPLE_COUNT_CHECK}", statements[7])
        self.assertIn("CHECK (sample_count = 2) NOT VALID", statements[7])
        self.assertIn(f"VALIDATE CONSTRAINT {ACTUAL_SAMPLE_COUNT_CHECK}", statements[8])
        self.assertIn("pg_constraint", statements[-1])

    def test_already_migrated_never_alters_constraints(self):
        self.query.fetchone.side_effect = [("forecast.actual_hourly",), (44, 6)]
        self.query.fetchall.return_value = [self.check_row(2)]
        self.assertEqual(migrate_london_postgres(self.settings), "already_migrated")
        self.assertFalse(any("ALTER TABLE" in sql for sql in self.statements()))

    def test_migration_stops_on_incompatible_rows(self):
        self.query.fetchone.side_effect = [("forecast.actual_hourly",), (44, 6), (1,)]
        self.query.fetchall.return_value = [self.check_row(4)]
        with self.assertRaisesRegex(StorageError, "1 incompatible row"):
            migrate_london_postgres(self.settings)
        self.assertFalse(any("ALTER TABLE" in sql for sql in self.statements()))
        self.assertIs(self.connect.return_value.__exit__.call_args.args[0], StorageError)

    def test_migration_stops_on_unknown_or_ambiguous_checks(self):
        for checks in (
            [],
            [self.check_row(3)],
            [self.check_row(4, valid=False)],
            [self.check_row(4), self.check_row(2, name="other_check")],
        ):
            with self.subTest(checks=checks):
                self.connection.execute.reset_mock()
                self.query.fetchone.side_effect = [("forecast.actual_hourly",), (44, 6)]
                self.query.fetchall.return_value = checks
                with self.assertRaisesRegex(StorageError, "Unknown or ambiguous"):
                    migrate_london_postgres(self.settings)
                self.assertFalse(any("ALTER TABLE" in sql for sql in self.statements()))

    def test_failed_final_verification_exits_transaction_with_error(self):
        self.query.fetchone.side_effect = [("forecast.actual_hourly",), (44, 6), (0,), (44, 6)]
        self.query.fetchall.side_effect = [[self.check_row(4)], [self.check_row(4)]]
        with self.assertRaisesRegex(StorageError, "verification failed"):
            migrate_london_postgres(self.settings)
        self.assertIs(self.connect.return_value.__exit__.call_args.args[0], StorageError)

    def test_ordinary_init_blocks_legacy_before_ddl(self):
        self.query.fetchone.return_value = (44, 6)
        self.query.fetchall.side_effect = [[], [self.check_row(4)]]
        with self.assertRaisesRegex(StorageError, "explicit migrate-london-postgres"):
            init_postgres(self.settings)
        self.assertFalse(any("CREATE TABLE" in sql or "ALTER TABLE" in sql for sql in self.statements()))

    def test_cli_preflight_never_invokes_migration(self):
        with patch("electricity_forecast.storage.inspect_london_postgres") as inspect, \
             patch("electricity_forecast.storage.migrate_london_postgres") as migrate, \
             redirect_stdout(StringIO()) as output:
            inspect.return_value = {"state": "legacy", "sample_count": 4, "incompatible_rows": 1}
            self.assertEqual(main(["migrate-london-postgres", "--preflight"]), 1)
        self.assertIn('"incompatible_rows": 1', output.getvalue())
        migrate.assert_not_called()

    def test_iceberg_cli_blocks_provisioning_before_starting_spark_if_postgres_is_legacy(self):
        with patch("electricity_forecast.storage.inspect_london_postgres") as inspect, \
             patch("electricity_forecast.storage.create_spark") as create, \
             self.assertLogs(level="ERROR") as logs:
            inspect.return_value = {"state": "legacy", "sample_count": 4, "incompatible_rows": 0}
            self.assertEqual(main(["provision-london-iceberg"]), 1)
        self.assertIn("London-compatible application database", logs.output[0])
        create.assert_not_called()


class LondonIcebergContractTests(unittest.TestCase):
    def setUp(self):
        self.settings = load_config(env_file="tests/connection.env")
        self.spark = MagicMock()
        self.location = self.settings.warehouse + "/silver/readings_30min"
        self.iceberg = self.spark._jvm.org.apache.iceberg
        self.catalog = self.iceberg.spark.Spark3Util.loadIcebergCatalog.return_value
        self.table_identifier = self.iceberg.catalog.TableIdentifier.parse
        self.spark.catalog.tableExists.side_effect = AssertionError("Spark can look up views on JDBC V0")
        self.metadata = self.iceberg.spark.Spark3Util.loadIcebergTable.return_value
        self.metadata.location.return_value = self.location
        self.metadata.properties.return_value = {
            LONDON_READINGS_PROPERTY: LONDON_READINGS_CONTRACT, "write.format.default": "parquet",
        }
        self.metadata.currentSnapshot.return_value = None
        self.iceberg.TableUtil.metadataFileLocation.return_value = self.location + "/metadata/00000-test.metadata.json"
        self.iceberg.TableUtil.formatVersion.return_value = 2
        self.metadata.schema.return_value.findColumnName.side_effect = {1: "run_id", 2: "reading_end"}.__getitem__
        fields = []
        for source_id, transform in ((1, "identity"), (2, "day")):
            field = MagicMock()
            field.sourceId.return_value = source_id
            field.transform.return_value.toString.return_value = transform
            fields.append(field)
        self.metadata.spec.return_value.fields.return_value = fields
        self.spark.table.return_value.schema.fields = []
        self.spark.createDataFrame.return_value.schema.fields = []

    def test_provision_creates_only_london_with_contract_and_location(self):
        self.catalog.tableExists.return_value = False
        path = self.spark._jvm.org.apache.hadoop.fs.Path.return_value
        path.getFileSystem.return_value.exists.return_value = False
        result = provision_london_readings(self.spark, self.settings)
        self.assertEqual(result["location"], self.location)
        self.assertEqual(result["contract"], LONDON_READINGS_CONTRACT)
        self.iceberg.spark.Spark3Util.loadIcebergCatalog.assert_called_once_with(self.spark._jsparkSession, "lakehouse")
        self.table_identifier.assert_called_once_with("silver.readings_30min")
        self.catalog.tableExists.assert_called_once_with(self.table_identifier.return_value)
        statements = [call.args[0] for call in self.spark.sql.call_args_list]
        self.assertEqual(len(statements), 2)
        self.assertIn("CREATE TABLE IF NOT EXISTS `lakehouse`.`silver`.`readings_30min`", statements[1])
        self.assertIn(f"LOCATION '{self.location}'", statements[1])
        self.assertIn(f"'{LONDON_READINGS_PROPERTY}'='{LONDON_READINGS_CONTRACT}'", statements[1])
        self.assertFalse(any("readings_15min" in sql for sql in statements))

    def test_verify_only_requires_existing_readings(self):
        self.catalog.tableExists.return_value = False
        with self.assertRaisesRegex(StorageError, "table is missing"):
            provision_london_readings(self.spark, self.settings, verify_only=True)
        self.spark.sql.assert_not_called()

    def test_legacy_mapping_is_rejected_before_catalog_access(self):
        data = deepcopy(self.settings.data)
        data["iceberg"]["tables"]["readings"] = "silver.readings_15min"
        with self.assertRaisesRegex(StorageError, "must map to silver.readings_30min"):
            provision_london_readings(self.spark, replace(self.settings, data=data))
        self.iceberg.spark.Spark3Util.loadIcebergCatalog.assert_not_called()
        self.spark.sql.assert_not_called()

    def test_preexisting_hdfs_path_without_catalog_entry_is_rejected(self):
        self.catalog.tableExists.return_value = False
        path = self.spark._jvm.org.apache.hadoop.fs.Path.return_value
        path.getFileSystem.return_value.exists.return_value = True
        with self.assertRaisesRegex(StorageError, "Unregistered London readings location"):
            provision_london_readings(self.spark, self.settings)
        self.spark.sql.assert_not_called()

    def test_existing_compatible_table_is_reused_without_ddl(self):
        self.catalog.tableExists.return_value = True
        result = provision_london_readings(self.spark, self.settings)
        self.assertEqual(result["table"], "lakehouse.silver.readings_30min")
        self.metadata.refresh.assert_called_once()
        self.spark.sql.assert_not_called()

    def test_existing_incompatible_table_is_rejected_without_ddl(self):
        self.catalog.tableExists.return_value = True
        for method, incompatible, message in (
            (self.metadata.location, self.settings.warehouse + "/silver/readings_15min", "location"),
            (self.metadata.properties, {}, "contract metadata"),
            (self.iceberg.TableUtil.formatVersion, 3, "format version"),
            (self.metadata.spec.return_value.fields, [], "partitioning"),
        ):
            with self.subTest(message=message):
                original = method.return_value
                method.return_value = incompatible
                try:
                    with self.assertRaisesRegex(StorageError, message):
                        provision_london_readings(self.spark, self.settings)
                finally:
                    method.return_value = original
        self.spark.table.return_value.schema.fields = [MagicMock()]
        with self.assertRaisesRegex(StorageError, "incompatible schema"):
            provision_london_readings(self.spark, self.settings)
        self.spark.sql.assert_not_called()


if __name__ == "__main__":
    unittest.main()
