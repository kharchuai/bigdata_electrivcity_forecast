"""London demo: recovery."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import json


def check_reports(data):
    """Execute the two dbt SELECTs on an isolated, short-lived PostgreSQL cluster."""
    import os
    import re
    import secrets
    import socket
    import subprocess
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from run_demo import ROOT, require
    from run_demo_forecast import PAIR_SQL, verify_pairs

    def render(path):
        sql = (ROOT / "dbt" / path).read_text(encoding="utf-8")
        sql = re.sub(r"{{ source\('([a-z_]+)', '([a-z_]+)'\) }}", r"\1.\2", sql)
        return re.sub(r"{{ ref\('([a-z_]+)'\) }}", r"dbt_step12_fixture.\1", sql)

    def rows(items):
        # Only locally generated sample values are supplied here.
        return ",".join("(" + ",".join("'" + str(x).replace("'", "''") + "'" for x in row) + ")" for row in items)

    sql = (ROOT / "sql/001_initial.sql").read_text(encoding="utf-8") + render("fixtures/step12.sql")
    sql += "create schema dbt_step12_fixture;\n"
    for model in ("forecast_errors", "forecast_metrics_daily"):
        sql += f"create view dbt_step12_fixture.{model} as " + render(f"models/{model}.sql") + ";\n"
    sql += render("fixtures/verify_step12.sql")
    sql += f"""
    insert into ops.runs(run_id,run_type,config,status) values ('sample','TEST','{{}}','RUNNING');
    insert into forecast.predictions(run_id,customer_id,forecast_origin,target_start,target_end,
        model_version,predicted_kw,generated_at,source_snapshots)
    select 'sample',c,o::timestamp,l::timestamp,r::timestamp,'seasonal',p::float8,o::timestamp,'{{}}'
    from (values {rows(data['predictions'])}) t(c,o,l,r,p);
    insert into ops.forecast_status(run_id,customer_id,forecast_origin,target_start,target_end,status)
    select run_id,customer_id,forecast_origin,target_start,target_end,'GENERATED'
    from forecast.predictions where run_id='sample';
    create temp table incoming as select c,l::timestamp as h,r::timestamp as e,a::float8 as kw
    from (values {rows(data['actuals'])}) t(c,l,r,a);
    """
    for condition in ("h < '2014-01-01'", "h = '2014-01-01'"):
        sql += f"""
        insert into forecast.actual_hourly(run_id,customer_id,hour_start,hour_end,actual_kw,sample_count,source_table,source_snapshot_id)
        select 'sample',c,h,e,kw,2,'sample',102 from incoming where {condition};
        select 'CHECK|' || json_build_array(prediction_rows,matched_prediction_rows,mae_kw,
            (select count(*) from dbt_step12_fixture.forecast_errors
             where run_id='sample' and actual_kw is distinct from predicted_kw +
               case customer_id when 'A' then 1 else 2 end))
        from dbt_step12_fixture.forecast_metrics_daily where run_id='sample';
        """
    for test in sorted((ROOT / "dbt/tests").glob("*.sql")):
        sql += "select 'FAIL|" + test.stem + "' from (" + render(test) + ") violations limit 1;\n"

    sql += "\n\\set run_id sample\n" + PAIR_SQL
    with TemporaryDirectory() as temp:
        directory = Path(temp)
        cluster = str(directory / "pg")
        password = secrets.token_hex(24)
        pwfile = directory / "password"
        pwfile.write_text(password, encoding="ascii")
        subprocess.run(["initdb", "-D", cluster, "-U", "demo", "-A", "scram-sha-256",
                        "--pwfile", str(pwfile), "--no-locale", "-E", "UTF8"], check=True, stdout=subprocess.DEVNULL)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = str(sock.getsockname()[1])
        ctl = ["pg_ctl", "-D", cluster, "-w", "-s"]
        subprocess.run([*ctl, "-l", str(directory / "server.log"), "-o", f"-h 127.0.0.1 -p {port}", "start"], check=True)
        try:
            result = subprocess.run(["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
                                     "-p", port, "-U", "demo", "-d", "postgres"], input=sql, text=True,
                                    env={**os.environ, "PGPASSWORD": password}, stdout=subprocess.PIPE, check=True)
        finally:
            subprocess.run([*ctl, "-m", "fast", "stop"], check=True)
    (ROOT / "artifacts/demo-sample/postgres.log").write_text(result.stdout, encoding="utf-8")
    require("FAIL|" not in result.stdout, "SQL contract failed, see postgres.log")
    checks = [json.loads(line[6:]) for line in result.stdout.splitlines() if line.startswith("CHECK|")]
    require(checks == [[48, 46, 1.5, 2], [48, 48, 1.5, 0]], f"Unexpected counts or MAE: {checks}")
    verify_pairs(dict(matched=checks[1][1], mae_kw=checks[1][2]), json.loads(result.stdout.splitlines()[-1]))
    return dict(before=checks[0][1], matched=checks[1][1], mae_kw=checks[1][2], wrong_actuals=checks[1][3])


class RecoveryPhase:
    phase = "recovery"

    @staticmethod
    def sample(data):
        from run_demo import record_sample
        result = check_reports(data)
        record_sample("recovery", data["actuals"], result)
        return result

    def recover(self):
        from run_demo import emit, require

        from demo_recovery import recovery_cases

        require("forecast" in self.state and (self.end - self.start).days == 1,
                "Recovery requires a completed single-day demo for the same config and prefix")
        self.wait_published_coverage()
        results = dict(self.state.get("recovery", {}))
        pending = {name: case for name, case in recovery_cases.items() if results.get(name, {}).get("verdict") != "PASS"}
        attempts = dict(self.state.get("recovery_attempts", {}))
        for name in pending:
            attempts[name] = attempts.get(name, 0) + 1
        self.save("recovery_attempts", attempts)
        with ThreadPoolExecutor(max_workers=2) as workers:
            cases = {workers.submit(case, self): name for name, case in pending.items()}
            for future in as_completed(cases):
                name = cases[future]
                try:
                    results[name] = future.result()
                except Exception as exc:
                    results[name] = {"case": name, "verdict": "NEEDS_FIX", "error": str(exc)}
                (self.results / f"recovery-{name}.log").write_text(json.dumps(results[name], indent=2) + "\n", encoding="utf-8")
                self.save("recovery", results)
                emit("recovery_case", case=name, verdict=results[name]["verdict"])
        require(all(item["verdict"] == "PASS" for item in results.values()), "One or more recovery cases failed")
        emit("recovery_complete", results=results)

    def recovery_name(self, name):
        attempt = self.state["recovery_attempts"].get(name, 1)
        return name if attempt == 1 else f"{name}-attempt-{attempt}"

if __name__ == "__main__":
    from run_demo import main

    raise SystemExit(main(phase="recovery"))
