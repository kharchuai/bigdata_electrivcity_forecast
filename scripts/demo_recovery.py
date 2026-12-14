"""Exercise the four recovery scenarios on run IDs owned by the demo."""

from datetime import datetime, time, timedelta
import json
import subprocess

from run_demo import ROOT, compose, read_query, require, wait_for


def forecast_rows(run_id):
    sql = """
    select jsonb_build_object(
      'predictions', (select count(*) from forecast.predictions where run_id=:'run_id'),
      'actuals', (select count(*) from forecast.actual_hourly where run_id=:'run_id'),
      'generated', (select count(*) from ops.forecast_status where run_id=:'run_id' and status='GENERATED'),
      'waiting', (select count(*) from ops.forecast_status where run_id=:'run_id' and status='WAITING_FOR_DATA'
        and reason is not null and cardinality(missing_intervals)>0),
      'digest', (select md5(string_agg(payload,'' order by payload)) from (
        select to_jsonb(p)::text payload from forecast.predictions p where run_id=:'run_id' union all
        select to_jsonb(a)::text from forecast.actual_hourly a where run_id=:'run_id' union all
        select to_jsonb(s)::text from ops.forecast_status s where run_id=:'run_id') as rows)
    );
    """
    return json.loads(read_query(sql, run_id))


def assert_no_changes(result):
    require(all(result.get(key) == 0 for key in ("new_predictions", "new_actuals", "changed_statuses")),
            "Forecast retry wrote new predictions, actuals or statuses")


def produce(demo, label, run_id, *options):
    return demo.job(label, "stream-replay", run_id, demo.stream_config("actual"), "--phase", "actual",
                    "--speed", str(demo.speed), *options)


def ingest(demo, label, run_id):
    return demo.job(label, "stream-ingest", run_id, demo.stream_config("actual"))


def single_origin(demo, label, run_id, config, snapshot):
    return demo.job(label, "forecast-generate", run_id, config, "--forecast-origin", f"{demo.start}T23:00:00",
                    "--actual-hourly-snapshot-id", str(snapshot))


def duplicate(demo):
    case = demo.recovery_name("duplicate")
    actual, forecast = (f"{demo.run}-{case}-{role}" for role in ("actual", "forecast"))
    produce(demo, f"{case}-produce", actual)
    original = ingest(demo, f"{case}-ingest", actual)
    config = demo.forecast_config(case, actual)
    single_origin(demo, f"{case}-forecast-first", forecast, config, original["hourly_snapshot_id"])
    before = forecast_rows(forecast)
    require(before["generated"] == demo.customers, "Duplicate scenario must start from GENERATED")
    duplicate_batch = produce(demo, f"{case}-produce-again", actual)
    merged = ingest(demo, f"{case}-ingest-again", actual)
    require(duplicate_batch["messages"] == demo.customers * 2 and merged["new_reading_rows"] == 0
            and merged["complete_hours"] == demo.customers and merged["quarantine_rows"] == 0,
            "The replayed duplicate batch changed Silver data")
    retry = single_origin(demo, f"{case}-forecast-again", forecast, config, original["hourly_snapshot_id"])
    assert_no_changes(retry)
    after = forecast_rows(forecast)
    require(before == after, "Duplicate replay changed prediction, actual or status records")
    return {"case": "duplicate", "verdict": "PASS", "before": before, "after": after, "ingest": merged, "retry": retry}


def missing(demo):
    case = demo.recovery_name("missing")
    actual, forecast = (f"{demo.run}-{case}-{role}" for role in ("actual", "forecast"))
    config = demo.forecast_config(case, actual)
    demo.job(f"{case}-forecast-first", "forecast-generate", forecast, config)
    before = forecast_rows(forecast)
    require(before["waiting"] == demo.customers and before["generated"] == demo.customers * 23,
            "The missing target hour must yield WAITING_FOR_DATA with missing intervals")
    produce(demo, f"{case}-backfill", actual)
    filled = ingest(demo, f"{case}-ingest", actual)
    retry = demo.job(f"{case}-forecast-reconcile", "forecast-generate", forecast, config)
    after = forecast_rows(forecast)
    require(retry["new_predictions"] == 0 and retry["new_actuals"] == retry["changed_statuses"] == demo.customers
            and before["predictions"] == after["predictions"] and after["waiting"] == 0
            and after["generated"] == after["actuals"] == demo.customers * 24,
            "Backfill must transition the missing origin to GENERATED without duplicating rows")
    return {"case": "missing", "verdict": "PASS", "before": before, "after": after, "ingest": filled, "retry": retry}


def checkpoint_offsets(content, topic):
    return {str(partition): int(offset) for partition, offset in json.loads(content.strip().splitlines()[-1])[topic].items()}


def restart_boundaries(committed, resumed):
    require(bool(resumed), "Resumed consumer reported no Kafka offsets")
    require(all(int(span["first"]) == committed.get(partition) for partition, span in resumed.items()),
            "Resumed consumer did not read from the committed partition offsets")


def restart(demo):
    case = demo.recovery_name("restart")
    run_id = f"{demo.run}-{case}-actual"
    midpoint = (datetime.combine(demo.end, time()) + timedelta(minutes=30)).isoformat()
    config = demo.stream_config("actual")
    initial = produce(demo, f"{case}-first-half", run_id, "--reading-through", midpoint)
    checkpoint = f"{demo.data['hdfs']['root_uri'].rstrip('/')}/checkpoints/{run_id}/{demo.state['prepared']['streaming']['query_name']}"
    label = f"{case}-continuous"
    container = f"{demo.run}-{label}"
    hdfs = ("exec", "-T", "namenode", "hdfs", "dfs")
    timeout = max(demo.wait["bronze_commit_timeout_seconds"], demo.wait["readiness_timeout_seconds"])
    with (demo.work / (label + ".log")).open("wb") as log:
        process = subprocess.Popen(demo.command(label, "stream-ingest", run_id, config, "--trigger", "continuous",
                                               "--record-sigterm"), cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        try:
            def committed_batch():
                require(process.poll() is None, "Continuous consumer stopped before committing the first batch")
                return compose(*hdfs, "-test", "-e", checkpoint + "/commits/0", check=False).returncode == 0

            wait_for(committed_batch, timeout, demo.wait["poll_seconds"], "Timed out waiting for commit 0")
            before = compose(*hdfs, "-cat", checkpoint + "/offsets/0").stdout
        finally:
            if process.poll() is None:
                subprocess.run(["docker", "kill", "--signal=TERM", container], cwd=ROOT, check=True, capture_output=True)
                process.wait(timeout=timeout)
    require(process.returncode != 0, "Expected the stream consumer to terminate after SIGTERM")
    demo.job(f"{case}-note-termination", "demo-status", run_id, config, "--error-step", "stream_ingest")
    second = produce(demo, f"{case}-second-half", run_id, "--reading-after", midpoint)
    resumed = ingest(demo, f"{case}-resume", run_id)
    require(before == compose(*hdfs, "-cat", checkpoint + "/offsets/0").stdout, "Checkpoint offset file changed")
    compose(*hdfs, "-test", "-e", checkpoint + "/commits/0")
    compose(*hdfs, "-test", "-e", checkpoint + "/commits/" + resumed["last_batch_id"])
    committed = checkpoint_offsets(before, demo.topic)
    consumed = resumed["kafka_offsets"][demo.topic]
    restart_boundaries(committed, consumed)
    require(all(committed.get(partition, -1) >= int(span["end_exclusive"])
                for partition, span in initial["kafka_offsets"].items())
            and all(int(consumed.get(partition, {}).get("end_exclusive", -1)) >= int(span["end_exclusive"])
                    for partition, span in second["kafka_offsets"].items()),
            "Checkpoint offsets did not cover all producer acknowledgements")
    require(initial["messages"] == second["messages"] == resumed["new_reading_rows"] == demo.customers
            and resumed["waiting_hours"] == 0 and resumed["complete_hours"] == demo.customers
            and int(resumed["last_batch_id"]) >= 1 and resumed["checkpoint"] == checkpoint,
            "Resumed ingest lost or repeated an acknowledged reading")
    attempts = json.loads(read_query("select jsonb_agg(jsonb_build_array(status,error_message is not null) order by attempt) "
                                    "from ops.job_runs where run_id=:'run_id' and job_key='stream_ingest';", run_id))
    require(attempts == [["FAILED", True], ["SUCCESS", False]], "Interrupted ingest job was not recorded")
    return {"case": "restart", "verdict": "PASS", "signal": "SIGTERM", "exit_code": process.returncode,
            "checkpoint": checkpoint, "commit_0_offsets": committed, "before_ack": initial["messages"],
            "after_ack": second["messages"], "resumed": resumed, "attempts": attempts}


def retry(demo):
    case = demo.recovery_name("retry")
    forecast = f"{demo.run}-{case}-forecast"
    config = demo.forecast_config(case, demo.run + "-actual")
    pin = demo.state["actual-ingest"]["hourly_snapshot_id"]
    first = single_origin(demo, f"{case}-forecast-first", forecast, config, pin)
    before = forecast_rows(forecast)
    repeated = single_origin(demo, f"{case}-forecast-again", forecast, config, pin)
    assert_no_changes(repeated)
    ignored = {"runtime_seconds", "new_predictions", "new_actuals", "changed_statuses"}
    require({key: value for key, value in first.items() if key not in ignored} ==
            {key: value for key, value in repeated.items() if key not in ignored} and before == forecast_rows(forecast),
            "A same-input forecast retry changed persisted data or metrics")
    return {"case": "retry", "verdict": "PASS", "first": first, "retry": repeated, "rows": before}


recovery_cases = {"duplicate": duplicate, "missing": missing, "restart": restart, "retry": retry}
