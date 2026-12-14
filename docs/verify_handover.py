"""Check the README and Step 16 handover against local evidence without writing files."""

import argparse
import csv
import json
import re
import sys
from collections import Counter
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from functools import cached_property
from pathlib import Path
from statistics import median


ROOT = Path(__file__).resolve().parents[1]
DOCUMENTS = ("README.md", "docs/STEP_16_HANDOVER.md")
STEP = {
    n: f"artifacts/step{n}-{date}/verification.json"
    for n, date in ((10, "20261213"), (11, "20261213"), (12, "20261213"),
                    (13, "20261214"), (14, "20261214"))
}
DEMO = "artifacts/step14-20261214"
BENCH = "reports/benchmark/step15-20261214-matrix-v6"
EARLY = "artifacts/claude-handoff-20261213/Claude-Code-Handoff/evidence"
TAG = re.compile(r"`(?P<value>[^`\n]+)`\s*<!-- check:(?P<key>[\w.-]+) -->")


class Evidence:
    def __init__(self, root):
        self.root = root
        self.cache = {}

    def text(self, source):
        return (self.root / source).read_text(encoding="utf-8-sig")

    def json(self, source):
        if source not in self.cache:
            self.cache[source] = json.loads(self.text(source), parse_float=Decimal)
        return self.cache[source]

    def field(self, source, selector):
        value = self.json(source)
        for part in selector.split("/"):
            value = value[int(part)] if isinstance(value, list) else value[part]
        return value

    @cached_property
    def demo_rows(self):
        with (self.root / DEMO / "source/LCL-June2015v2_0.csv").open(encoding="utf-8-sig", newline="") as handle:
            return list(csv.DictReader(handle))

    @cached_property
    def trials(self):
        return self.json(f"{BENCH}/results.json")


def sources():
    """Bind each Markdown claim to a local file and a verifiable field or calculation."""
    book = {}

    def add(key, source, selector, transform=None, places=None):
        book[key] = (source, selector, lambda files: (
            transform(files.field(source, selector)) if transform else files.field(source, selector)), places)

    def computed(key, source, selector, read, places=None):
        book[key] = (source, selector, read, places)

    report = f"{BENCH}/verification.json"
    for key, field, transform in (
        ("python", "python", lambda value: ".".join(value.split(".")[:2])),
        ("spark", "spark", None), ("scala", "scala", lambda value: ".".join(value.split(".")[:2])),
        ("java", "java", lambda value: value.split(".")[0]),
        ("iceberg", "iceberg", lambda value: value.split()[2]),
        ("timestamp-type", "spark_timestamp_type", None),
    ):
        add(f"runtime.{key}", report, f"worker/environment/{field}", transform)
    for key, service in (("kafka", "kafka"), ("hadoop", "namenode"), ("postgres", "postgres")):
        add(f"runtime.{key}", report, f"services/{service}/image", lambda value: value.rsplit(":", 1)[1])
    for key in ("dbt_core", "dbt_postgres"):
        add(f"runtime.{key}", STEP[12], key)
    airflow_log = "artifacts/step13-20261214/airflow-build-final.log"
    computed("runtime.airflow", airflow_log, "electricity-airflow image tag in build log", lambda files:
             re.search(r"electricity-airflow:(\d+\.\d+\.\d+)", files.text(airflow_log)).group(1))

    manifest = f"{EARLY}/model-manifest.json"
    reload_report = f"{EARLY}/model-reload-verification.json"
    for key, field in (("run", "data_run_id"), ("cutoff", "cutoff"), ("cohort", "cohort_size"),
                       ("hourly", "hourly_snapshot_id"), ("model", "model_version")):
        add(f"early.{key}", manifest, field, str if key == "hourly" else None)
    add("early.rows", reload_report, "hourly_rows_verified")
    add("early.promoted", reload_report, "promoted")

    for key, field in (("run", "run_id"), ("messages", "producer/messages"), ("bronze", "bronze_rows"),
                       ("readings", "readings_rows"), ("hours", "complete_hours"), ("quarantine", "quarantine_rows"),
                       ("checkpoint", "ingest/checkpoint"), ("hourly", "ingest/hourly_snapshot_id"),
                       ("fixture", "regression_tests/isolated_streaming_fixture_passed")):
        add(f"s10.{key}", STEP[10], field)
    for step in (11, 12, 13, 14):
        add(f"s{step}.verdict", STEP[step], "verdict")
    for step, mapping in (
        (11, {"run": "forecast/run_id", "pred": "verified_postgres/predictions", "actual": "verified_postgres/actuals",
              "status": "status_counts/GENERATED", "mae": "recalculated_error_metrics/mae_kw",
              "rmse": "recalculated_error_metrics/rmse_kw"}),
        (13, {"run": "forecast/attempts/0/metrics/run_id", "pred": "forecast/predictions", "actual": "forecast/actuals",
              "status": "forecast/statuses/GENERATED", "mae": "forecast/attempts/1/metrics/mae_kw",
              "rmse": "forecast/attempts/1/metrics/rmse_kw", "model": "forecast/attempts/1/metrics/model_version"}),
        (14, {"run": "forecast/run_id", "pred": "postgres/predictions", "actual": "postgres/actuals",
              "status": "forecast/status_counts/GENERATED", "mae": "forecast/mae_kw", "rmse": "forecast/rmse_kw",
              "model": "training/model_version", "promoted": "training/promoted", "customers": "forecast/customers",
              "origins": "forecast/origin_times", "date": "postgres/origins/0", "wrong-window": "postgres/wrong_window"}),
    ):
        for key, field in mapping.items():
            add(f"s{step}.{key}", STEP[step], field, (lambda value: value.split("T")[0]) if key == "date" else None)
    for stage in ("history", "replay", "actual"):
        add(f"s14.pin-{stage}", STEP[14], f"forecast/source_snapshots/hourly_{stage}_snapshot_id")
        add(f"s15.pin-{stage}", report, f"pinned_hourly_inputs/{stage}/snapshot_id")
    for case in ("duplicate", "missing", "restart", "retry"):
        add(f"s14.{case}", STEP[14], f"recovery/{case}/verdict")
    demo_file = f"{DEMO}/source/LCL-June2015v2_0.csv"
    computed("s14.csv", demo_file, "data rows, excluding header", lambda files: len(files.demo_rows))
    computed("s14.ids", demo_file, "distinct LCLid", lambda files: ", ".join(sorted({row["LCLid"] for row in files.demo_rows})))
    add("s12.build", STEP[12], "tested/live-build/passed")
    add("s12.test", STEP[12], "tested/live-test/passed")
    add("s12.rerun", STEP[12], "report_rerun_identical")
    add("s13.import-errors", STEP[13], "import_errors", len)
    add("s13.rerun-pred", STEP[13], "forecast/attempts/1/metrics/new_predictions")
    add("s13.rerun-actual", STEP[13], "forecast/attempts/1/metrics/new_actuals")
    add("s13.rerun-status", STEP[13], "forecast/attempts/1/metrics/changed_statuses")

    for key, field in (("id", "benchmark_id"), ("verdict", "confirmed_scope_verdict"),
                       ("unresolved", "original_plan/status"), ("cells", "matrix/cells"),
                       ("warm", "benchmark_config/warmup_runs"), ("repetitions", "benchmark_config/repeats"),
                       ("warm-observed", "matrix/warmups_observed"), ("measured-observed", "matrix/measured_observed"),
                       ("total", "matrix/records_observed"), ("messages", "worker/measurement/messages_per_trial")):
        add(f"s15.{key}", report, field)
    for index in range(3):
        add(f"s15.customers-{index}", report, f"benchmark_config/customer_counts/{index}")
        add(f"s15.rate-{index}", report, f"benchmark_config/producer_rates_messages_per_second/{index}")
    for index in range(2):
        add(f"s15.days-{index}", report, f"benchmark_config/history_days/{index}")
    for customers in (50, 100, 370):
        for days in (30, 60):
            cell = f"feature-c{customers}-d{days}"
            add(f"s15.{cell}", report, f"matrix/per_cell/{cell}/elapsed_wall_seconds/median", places=3)
    for rate in (100, 500, 1000):
        cell = f"producer-r{rate}"
        add(f"s15.{cell}", report, f"matrix/per_cell/{cell}/acknowledged_messages_per_second/median", places=3)
    results = f"{BENCH}/results.json"
    for key, column in (("input-largest", "input_rows"), ("output-largest", "output_rows")):
        computed(f"s15.{key}", results, f"feature-c370-d60/{column} maximum",
                 lambda files, column=column: max(row[column] for row in files.trials if row["cell"] == "feature-c370-d60"))
    computed("s15.acks", results, "sum(messages_acknowledged)",
             lambda files: sum(row.get("messages_acknowledged", 0) for row in files.trials))
    computed("s15.trial-errors", results, "count(status != SUCCESS)",
             lambda files: sum(row["status"] != "SUCCESS" for row in files.trials))
    return book


def read_claims(files):
    claims = {}
    problems = []
    for document in DOCUMENTS:
        in_table = False
        for number, line in enumerate(files.text(document).splitlines(), 1):
            if line.strip() == "<!-- evidence-table:start -->":
                in_table = True
            if line.strip() == "<!-- evidence-table:end -->":
                in_table = False
            for match in TAG.finditer(line):
                key = match["key"]
                if key in claims:
                    problems.append(f"{document}:{number}: duplicate check ID {key}")
                claims[key] = (document, number, match["value"])
            if in_table and line.startswith("|"):
                cells = TAG.sub("", line).split("|")[2:-1]
                if any(re.search(r"\d", cell) for cell in cells):
                    problems.append(f"{document}:{number}: unbound numeric value in an evidence table")
        if in_table:
            problems.append(f"{document}: unclosed evidence table")
    return claims, problems


def compare(value, observed, places):
    if isinstance(observed, bool):
        return value == str(observed).lower(), str(observed).lower()
    if isinstance(observed, (Decimal, int)):
        expected = Decimal(observed)
        if places is not None:
            expected = expected.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
        try:
            return Decimal(value) == expected, str(expected)
        except InvalidOperation:
            return False, str(expected)
    return value == str(observed), str(observed)


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def supporting_checks(files):
    """Cross-check raw data and supporting claims beyond the displayed report totals."""
    report = f"{BENCH}/verification.json"

    def trial_matrix():
        plan = files.field(f"{BENCH}/plan.json", "trials")
        observed = files.trials
        config = files.field(report, "benchmark_config")
        matrix = files.field(report, "matrix")
        require(len(observed) == len(plan) == matrix["records_observed"], "Trial count differs from the plan or summary")
        require(all(all(row[key] == expected for key, expected in planned.items())
                    for row, planned in zip(observed, plan)), "Trial order or dimensions differ from the plan")
        require(len({row["run_id"] for row in observed}) == len(observed), "Trial run IDs are not unique")
        require(observed == files.json(f"{BENCH}/raw-results.json"), "Published JSON differs from the raw trial journal")
        require(set(matrix["per_cell"]) == {row["cell"] for row in observed}, "Summary cells differ from the trial data")
        require(Counter(row["phase"] for row in observed) == {
            "warmup": matrix["warmups_observed"], "measured": matrix["measured_observed"],
        }, "Summary warm-up and measured counts differ from the trial data")
        rate_key = "acknowledged_messages_per_second"
        for cell, summary in matrix["per_cell"].items():
            subset = [row for row in observed if row["cell"] == cell]
            require(Counter(row["phase"] for row in subset) == {
                "warmup": config["warmup_runs"], "measured": config["repeats"],
            }, f"Wrong repetition count in {cell}")
            measured = [row for row in subset if row["phase"] == "measured"]
            require(median(row["elapsed_wall_seconds"] for row in measured) == summary["elapsed_wall_seconds"]["median"],
                    f"Wall-time median differs from measured trials in {cell}")
            for row in subset:
                require(row["status"] == "SUCCESS", f"Failed trial {row['run_id']}")
                if row["workload"] == "feature_job":
                    require(row["missing_feature_rows"] == 0 and row["output_rows"] == row["origin_count"]
                            and row["input_rows"] == row["history_rows"] + row["origin_day_input_rows"],
                            f"Feature row accounting differs in {row['run_id']}")
                else:
                    require(row["messages_acknowledged"] == row["broker_offset_delta"] == row["messages_attempted"]
                            == files.field(report, "worker/measurement/messages_per_trial"),
                            f"Kafka ACK, offset delta or message budget differs in {row['run_id']}")
            if summary["workload"] == "kafka_producer":
                require(median(row[rate_key] for row in measured) == summary[rate_key]["median"],
                        f"Kafka ACK-rate median differs from measured trials in {cell}")
        return True

    def protections():
        before = files.json(f"{BENCH}/protected-before.json")
        after = files.json(f"{BENCH}/protected-after.json")
        dag_before = files.json(f"{BENCH}/airflow-before.json")
        dag_after = files.json(f"{BENCH}/airflow-after.json")
        return (before == after and dag_before == dag_after
                and {"postgres", "hdfs", "kafka_topic_offsets", "kafka_group_offsets",
                     "iceberg_current_snapshots"}.issubset(before)
                and bool(before["postgres"]["dbt_views"])
                and set(dag_before) == {"electricity_training", "electricity_hourly_forecast"}
                and all(value["paused"] is True for value in dag_before.values()))

    def lineage():
        with (files.root / DEMO / "source-lineage.csv").open(encoding="utf-8-sig", newline="") as handle:
            return sum(1 for _ in csv.DictReader(handle)) == len(files.demo_rows)

    def early():
        manifest = files.json(f"{EARLY}/model-manifest.json")
        reload = files.json(f"{EARLY}/model-reload-verification.json")
        return (manifest["model_version"] == reload["model_version"]
                and str(manifest["hourly_snapshot_id"]) == reload["hourly_snapshot_id"]
                and manifest["data_run_id"] == reload["run_id"]
                and manifest["split_rows"] == reload["split_rows"])

    return (
        ("early-model-provenance", [f"{EARLY}/model-manifest.json", f"{EARLY}/model-reload-verification.json"], early),
        ("demo-source-lineage", [f"{DEMO}/source-lineage.csv", f"{DEMO}/source/LCL-June2015v2_0.csv"], lineage),
        ("demo-hourly-pins", [STEP[14], report], lambda: all(
            files.field(STEP[14], f"forecast/source_snapshots/hourly_{stage}_snapshot_id")
            == files.field(report, f"pinned_hourly_inputs/{stage}/snapshot_id") for stage in ("history", "replay", "actual"))),
        ("benchmark-raw-trials", [f"{BENCH}/plan.json", f"{BENCH}/raw-results.json", f"{BENCH}/results.json", report], trial_matrix),
        ("benchmark-protected-baseline", [f"{BENCH}/{name}.json" for name in
             ("protected-before", "protected-after", "airflow-before", "airflow-after")], protections),
    )


def verify(root):
    files = Evidence(root)
    book = sources()
    try:
        claims, problems = read_claims(files)
    except (OSError, UnicodeError) as exc:
        claims, problems = {}, [str(exc)]
    for key in sorted(book.keys() - claims.keys()):
        problems.append(f"missing document check marker: {key}")
    for key in sorted(claims.keys() - book.keys()):
        problems.append(f"unknown document check marker: {key}")
    entries = []
    for key, (source, selector, read, places) in book.items():
        document, line, cited = claims.get(key, (None, None, None))
        row = {"id": key, "document": document, "line": line, "cited": cited,
               "artifact": source, "selector": selector, "matches": False}
        try:
            observed = read(files)
            if cited is None:
                row["error"] = "Missing citation in documentation"
            else:
                row["matches"], row["expected"] = compare(cited, observed, places)
                row["artifact_value"] = str(observed)
        except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
            row["error"] = f"{type(exc).__name__}: {exc}"
        entries.append(row)
    checks = []
    for key, paths, read in supporting_checks(files):
        row = {"id": key, "artifacts": paths, "matches": False}
        try:
            row["matches"] = read()
        except (OSError, ValueError, KeyError, IndexError, TypeError) as exc:
            row["error"] = f"{type(exc).__name__}: {exc or 'inconsistent supporting artifact'}"
        checks.append(row)
    passed = not problems and all(row["matches"] for row in entries + checks)
    return {"verdict": "PASS" if passed else "NEEDS_FIX", "citations": entries,
            "supporting_checks": checks, "document_errors": problems}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT, help="Root of the checkout and local evidence")
    parser.add_argument("--json", action="store_true", help="Print the per-claim report as JSON")
    args = parser.parse_args(argv)
    report = verify(args.root.resolve())
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        for row in report["citations"]:
            status = "MATCH" if row["matches"] else "MISMATCH"
            detail = row.get("error") or f"cited={row['cited']} expected={row.get('expected')}"
            print(f"{status} {row['id']} {row['artifact']}#{row['selector']} {detail}")
        for row in report["supporting_checks"]:
            status = "MATCH" if row["matches"] else "MISMATCH"
            print(f"{status} {row['id']} {', '.join(row['artifacts'])} {row.get('error', '')}")
        for error in report["document_errors"]:
            print(error)
        print(f"{report['verdict']} | {len(report['citations'])} citations | {len(report['supporting_checks'])} supporting checks")
    return 0 if report["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
