"""Prepare an ignored .env and a generated two-customer fixture for a fresh clone."""

import csv
from datetime import datetime, timedelta
from pathlib import Path
from secrets import token_urlsafe
from urllib.parse import quote


ROOT = Path(__file__).resolve().parents[1]
CUSTOMERS = ("MAC900001", "MAC900002")
START = datetime(2013, 12, 21)
END = datetime(2014, 1, 1, 1)


def write_env(root):
    path = root / ".env"
    if path.exists():
        return False
    application_password = token_urlsafe(24)
    airflow_password = token_urlsafe(24)
    overrides = {
        "PGPASSWORD": application_password,
        "ICEBERG_PASSWORD": application_password,
        "AIRFLOW_METADATA_PASSWORD": airflow_password,
        "AIRFLOW_METADATA_CONN": "postgresql+psycopg2://airflow_metadata:"
        + quote(airflow_password, safe="") + "@airflow-postgres:5432/airflow_metadata",
        "AIRFLOW_JWT_SECRET": token_urlsafe(48),
        "AIRFLOW_API_SECRET_KEY": token_urlsafe(48),
        "AIRFLOW_LOCAL_ADMIN_PASSWORD": token_urlsafe(24),
    }
    lines = (root / ".env.example").read_text(encoding="utf-8").splitlines()
    with path.open("x", encoding="utf-8", newline="\n") as handle:
        for line in lines:
            key = line.partition("=")[0]
            handle.write(f"{key}={overrides[key]}\n" if key in overrides else line + "\n")
    return True


def write_fixture(root):
    directory = root / "data/demo"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "LCL-June2015v2_0.csv"
    if path.exists():
        return False
    slots = (END - START) // timedelta(minutes=30)
    with path.open("x", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(("LCLid", "stdorToU", "DateTime", "KWH/hh (per half hour)"))
        for index, customer in enumerate(CUSTOMERS):
            for slot in range(1, slots + 1):
                stamp = START + timedelta(minutes=30 * slot)
                hour = (stamp - timedelta(minutes=30)).hour
                peak = 120 if 17 <= hour < 22 else 65 if 6 <= hour < 10 else 0
                variation = (slot * (17 + index * 4) + slot // 48 * 13) % 60
                milli_kwh = 80 + index * 45 + peak + variation
                writer.writerow((customer, "Std", stamp.isoformat(sep=" "),
                                 f"{milli_kwh // 1000}.{milli_kwh % 1000:03d}"))
    return True


if __name__ == "__main__":
    print(".env created with local credentials" if write_env(ROOT) else "Existing .env kept")
    print("Synthetic demo CSV created" if write_fixture(ROOT) else "Existing demo CSV kept")
