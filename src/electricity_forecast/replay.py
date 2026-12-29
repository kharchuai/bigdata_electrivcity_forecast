"""CSV contracts shared by history and streaming; history entry points delegate to the script."""

from __future__ import annotations

import csv
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import sys
from typing import Any, Iterator

from .config import Settings
from .storage import StorageError, postgres_connection

DATASET = "low_carbon_london"
HEADER = ("LCLid", "stdorToU", "DateTime", "KWH/hh (per half hour)")
HOUSEHOLD = re.compile(r"MAC[0-9]{6}")
SOURCE_CLOCK = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]{1,7}))?")
ENERGY = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
SCANNED_SCHEMA = """
    file_name STRING, file_sha256 STRING, row_number LONG, raw_line STRING,
    customer_id STRING, fields ARRAY<STRING>, reading_end TIMESTAMP_NTZ,
    energy_key STRING, issues ARRAY<STRING>, scope STRING, scanned_rows LONG,
    households ARRAY<STRING>
"""


@dataclass(frozen=True)
class SourceFile:
    name: str
    size: int
    sha256: str


@dataclass(frozen=True)
class HistoryWindow:
    start: datetime
    demo_start: datetime
    replay_end: datetime
    actual_end: datetime

    @classmethod
    def from_settings(cls, settings: Settings) -> HistoryWindow:
        if "batch" in settings.data:
            start = datetime.fromisoformat(settings["batch"]["start"])
            end = datetime.fromisoformat(settings["batch"]["end"])
            return cls(start, end, end, end)
        demo = settings["demo"]
        demo_start = datetime.combine(date.fromisoformat(demo["date"]), time())
        replay_end = datetime.combine(date.fromisoformat(demo["end_date"]), time())
        replay_days = (replay_end - demo_start).days
        forecast = settings["forecast"]
        last_origin = demo_start + timedelta(
            days=replay_days - 1,
            minutes=(forecast["origin_count"] - 1) * forecast["origin_step_minutes"],
        )
        actual_end = replay_end + timedelta(hours=demo["extra_actual_hours"])
        if actual_end < last_origin + timedelta(minutes=forecast["target_delay_minutes"]
                                               + forecast["target_duration_minutes"]):
            raise StorageError("The actual window does not cover the last demo target")
        return cls(demo_start - timedelta(days=demo["history_days"]), demo_start, replay_end, actual_end)

    def scope(self, clock: datetime, *, after_second: bool) -> str | None:
        # The source timestamp labels the end of its preceding half hour.
        position = (clock, after_second)
        if position <= (self.start, False) or position > (self.actual_end, False):
            return None
        if position <= (self.demo_start, False):
            return "history"
        if position <= (self.replay_end, False):
            return "replay"
        return "actual"

    def expected_counts(self) -> dict[str, int]:
        return {
            "history": (self.demo_start - self.start) // timedelta(minutes=30),
            "replay": (self.replay_end - self.demo_start) // timedelta(minutes=30),
            "actual": (self.actual_end - self.replay_end) // timedelta(minutes=30),
        }


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def _check_header(header: bytes, name: str) -> None:
    try:
        columns = next(csv.reader([header.decode("utf-8-sig")], strict=True))
    except (UnicodeError, csv.Error) as exc:
        raise StorageError(f"Invalid London CSV header in {name}") from exc
    if tuple(column.strip() for column in columns) != HEADER:
        raise StorageError(f"Unexpected London CSV header in {name}")


def source_manifest(directory: Path, pattern: str) -> list[SourceFile]:
    paths = sorted(directory.glob(pattern))
    if not paths:
        raise StorageError(f"No London CSV files matching {pattern} in {directory}")
    files = []
    for path in paths:
        if not path.is_file() or not re.fullmatch(r"LCL-June2015v2_[0-9]+\.csv", path.name):
            raise StorageError(f"Invalid London source file: {path}")
        digest = hashlib.sha256()
        size = 0
        with path.open("rb") as handle:
            header = handle.readline()
            _check_header(header, path.name)
            digest.update(header)
            size += len(header)
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
                size += len(chunk)
        files.append(SourceFile(path.name, size, digest.hexdigest()))
    return files


def _energy_key(raw: str) -> tuple[str | None, str | None]:
    value = raw.strip()
    if value.lower() in ("", "null"):
        return None, "MISSING_ENERGY"
    if value.lower().lstrip("+-") in ("nan", "inf", "infinity"):
        return None, "NONFINITE_ENERGY"
    if not ENERGY.fullmatch(value):
        return None, "INVALID_ENERGY"
    try:
        number = Decimal(value)
    except ArithmeticError:
        return None, "INVALID_ENERGY"
    if number < 0:
        return None, "NEGATIVE_ENERGY"
    if number.is_zero():
        return "0", None
    if float(number) == 0 or number > sys.float_info.max / 2:
        return None, "ENERGY_OUT_OF_RANGE"
    _, digits, exponent = number.as_tuple()
    coefficient = "".join(map(str, digits))
    trimmed = coefficient.rstrip("0")
    return f"{trimmed}e{exponent + len(coefficient) - len(trimmed)}", None


def parse_london_clock(raw: str) -> tuple[datetime | None, bool]:
    match = SOURCE_CLOCK.fullmatch(raw.strip())
    if match:
        try:
            return datetime.fromisoformat(match[1]), bool((match[2] or "").strip("0"))
        except ValueError:
            pass
    return None, False


def _scan_file(
    source: SourceFile, *, directory: str, window: HistoryWindow, customers: frozenset[str] | None = None,
) -> Iterator[tuple]:
    digest = hashlib.sha256()
    households = set()
    row_number = 1
    with (Path(directory) / source.name).open("rb") as handle:
        header = handle.readline()
        _check_header(header, source.name)
        digest.update(header)
        for row_number, raw in enumerate(handle, start=2):
            digest.update(raw)
            issues = []
            try:
                line = raw.decode("utf-8").rstrip("\r\n")
            except UnicodeDecodeError:
                line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
                issues.append("BAD_ENCODING")
            try:
                fields = next(csv.reader([line], strict=True))
            except csv.Error:
                fields = []
            if len(fields) != len(HEADER):
                issues.append("INVALID_CSV_RECORD")

            customer = fields[0].strip() if fields else ""
            if customers is not None and customer not in customers:
                continue
            if HOUSEHOLD.fullmatch(customer):
                households.add(customer)
            else:
                customer = None
                issues.append("INVALID_HOUSEHOLD")

            clock, fraction = parse_london_clock(fields[2] if len(fields) > 2 else "")
            if clock is None:
                scope = "unclassified"
                issues.append("INVALID_TIMESTAMP")
            else:
                scope = window.scope(clock, after_second=fraction)
                if scope is None:
                    continue
                if fraction or clock.second or clock.minute % 30:
                    issues.append("OFF_GRID_TIMESTAMP")
                    clock = None
                if customer is None and scope == "history":
                    scope = "unclassified"

            energy_key, energy_issue = _energy_key(fields[3] if len(fields) > 3 else "")
            if energy_issue:
                issues.append(energy_issue)
            yield (source.name, source.sha256, row_number, line, customer, fields, clock, energy_key, issues, scope,
                   None, None)

    if digest.hexdigest() != source.sha256:
        raise StorageError(f"London source changed while reading {source.name}")
    yield (source.name, source.sha256, None, None, None, None, None, None, None, "file",
           row_number - 1, sorted(households))


@contextmanager
def history_writer(settings: Settings) -> Iterator[Any]:
    """Serialize batch history writers from input resolution through the last commit."""
    with postgres_connection(settings) as lock:
        acquired = lock.execute(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))", ("electricity_forecast:load_history",),
        ).fetchone()[0]
        if not acquired:
            raise StorageError("Another history job is active")
        yield lock


def _history_implementation():
    """Load the history script lazily, preserving legacy CLI/module entry points."""
    import importlib.util

    name = "prepare_history"
    if name not in sys.modules:
        path = Path(__file__).resolve().parents[2] / "scripts" / "prepare_history.py"
        spec = importlib.util.spec_from_file_location(name, path)
        if spec is None or spec.loader is None:
            raise StorageError(f"Cannot load history implementation: {path}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        try:
            spec.loader.exec_module(module)
        except BaseException:
            del sys.modules[name]
            raise
    return sys.modules[name]


def load_history(spark: Any, settings: Settings, run_id: str, *, run_type: str = "DEMO",
                 allow_incomplete_cohort: bool = False) -> dict[str, Any]:
    """Compatibility wrapper; the implementation lives in scripts/prepare_history.py."""
    return _history_implementation().load_history(
        spark, settings, run_id, run_type=run_type, allow_incomplete_cohort=allow_incomplete_cohort,
    )


def _select_customers(coverage: list[dict[str, Any]], requested: list[str], count: int) -> list[str]:
    return _history_implementation()._select_customers(coverage, requested, count)
