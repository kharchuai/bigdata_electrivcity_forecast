"""CLI entry point shared by developers, Compose, and later Airflow tasks."""

from __future__ import annotations

import argparse
import json
import logging
from typing import Sequence

from . import __version__
from .config import ConfigError, load_config


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Electricity pipeline")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, description in (
        ("validate-config", "Validate YAML without connecting to infrastructure"),
        ("init", "Create PostgreSQL/Iceberg tables after the Compose bootstrap helpers"),
        ("check-infra", "Check PostgreSQL, JDBC and Iceberg read/write on HDFS"),
        ("migrate-london-postgres", "Explicitly migrate the application database to two samples per hour"),
        ("provision-london-iceberg", "Provision the London readings table after PostgreSQL migration"),
        ("load-history", "Archive London source CSVs and load historical readings into Bronze"),
        ("process-history", "Validate a London Bronze batch and merge Silver readings and hourly power"),
        ("retrain-model", "Retrain the configured model and publish a versioned HDFS artifact"),
    ):
        command = commands.add_parser(name, help=description)
        command.add_argument("--config", default="configs/local.yaml", help="YAML path relative to the project root")
        command.add_argument("--env-file", default=None, help="Optional .env path; process environment takes precedence")
        if name == "validate-config":
            command.add_argument("--require-connections", action="store_true", help="Also validate required environment variables")
        elif name == "migrate-london-postgres":
            command.add_argument("--preflight", action="store_true", help="Inspect the constraint and incompatible rows without writes")
        elif name == "provision-london-iceberg":
            command.add_argument("--verify-only", action="store_true", help="Verify active London tables without provisioning")
        elif name == "load-history":
            command.add_argument("--run-id", required=True, help="Active demo run to create or retry")
        elif name == "process-history":
            command.add_argument("--run-id", required=True, help="Active run with successful load-history")
            command.add_argument("--bronze-snapshot-id", type=int, help="Require this snapshot as the latest successful load")
        elif name == "retrain-model":
            command.add_argument("--run-id", required=True, help="Successful London history run")
            command.add_argument("--hourly-snapshot-id", type=int, required=True, help="Pinned hourly Iceberg snapshot")
            command.add_argument("--cutoff", required=True, help="Exclusive training cutoff as YYYY-MM-DDTHH:MM:SS")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = None
    try:
        settings = load_config(args.config, env_file=args.env_file)
        logging.basicConfig(level=settings["app"]["log_level"],
                            format="%(asctime)s %(levelname)s %(name)s: %(message)s")
        if args.command == "validate-config":
            if args.require_connections:
                settings.validate_connections()
            print("Configuration valid")
        elif args.command == "init":
            from .infrastructure import initialize
            initialize(settings)
            print("Initialization completed")
        elif args.command == "check-infra":
            from .infrastructure import check_infrastructure
            print(json.dumps(check_infrastructure(settings), indent=2))
        elif args.command == "migrate-london-postgres":
            from .storage import inspect_london_postgres, migrate_london_postgres
            if args.preflight:
                result = inspect_london_postgres(settings)
                print(json.dumps(result, indent=2))
                return 0 if result["incompatible_rows"] == 0 else 1
            print(json.dumps({"status": migrate_london_postgres(settings)}, indent=2))
        elif args.command == "provision-london-iceberg":
            from .storage import (StorageError, create_spark, inspect_london_postgres,
                                  provision_london_readings, verify_london_iceberg)
            postgres = inspect_london_postgres(settings)
            if postgres["state"] != "london" or postgres["incompatible_rows"] != 0:
                raise StorageError("London Iceberg provisioning requires a London-compatible application database")
            settings.validate_connections()
            spark = create_spark(settings, "electricity-london-iceberg", read_only=args.verify_only)
            try:
                if args.verify_only:
                    result = verify_london_iceberg(spark, settings)
                else:
                    result = provision_london_readings(spark, settings)
                print(json.dumps(result, indent=2))
            finally:
                spark.stop()
        elif args.command == "load-history":
            from .replay import load_history
            from .storage import create_spark

            settings.validate_connections()
            spark = create_spark(settings, "electricity-load-history")
            try:
                print(json.dumps(load_history(spark, settings, args.run_id), indent=2))
            finally:
                spark.stop()
        elif args.command == "process-history":
            from .processing import process_history
            from .storage import create_spark

            settings.validate_connections()
            spark = create_spark(settings, "electricity-process-history")
            try:
                result = process_history(spark, settings, args.run_id, bronze_snapshot_id=args.bronze_snapshot_id)
                print(json.dumps(result, indent=2))
            finally:
                spark.stop()
        elif args.command == "retrain-model":
            from .ml import retrain_model
            from .storage import create_spark

            settings.validate_connections()
            spark = create_spark(settings, "electricity-retrain-model")
            try:
                result = retrain_model(
                    spark, settings, args.run_id, cutoff=args.cutoff,
                    hourly_snapshot_id=args.hourly_snapshot_id,
                )
                print(json.dumps(result, indent=2))
            finally:
                spark.stop()
        return 0
    except KeyboardInterrupt:
        logging.error("Interrupted")
        return 130
    except Exception as exc:
        if settings is not None:
            from .metrics import safe_error
            message = safe_error(exc, settings)
        else:
            message = str(exc) if isinstance(exc, ConfigError) else type(exc).__name__
        logging.error("%s", message)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
