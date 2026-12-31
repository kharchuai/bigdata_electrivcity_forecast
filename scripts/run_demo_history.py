"""London demo: history."""

from copy import deepcopy
import hashlib
import json


class HistoryPhase:
    phase = "history"

    @staticmethod
    def sample(_):
        from run_demo import ROOT, record_sample, require
        from electricity_forecast.airflow_jobs import build_job

        conf = dict(run_id="sample", config="demo-portable.yaml",
                    cutoff="2013-12-31T00:00:00", hourly_snapshot_id="101")
        job = build_job("retrain-model", conf, ROOT / "configs")
        require(job["arguments"][-4:] == ["--cutoff", conf["cutoff"], "--hourly-snapshot-id", "101"],
                "Unexpected training arguments")
        # Synthetic hourly averages from the previous day, used as a seasonal baseline.
        history = {customer: [base + hour for hour in range(24)] for customer, base in [("A", 1), ("B", 2)]}
        require(sum(map(len, history.values())) == 48 and history["B"][23] == 25, "Bad history")
        record_sample("history", dict(conf=conf, hourly_kw=history), dict(hours=48, job=job))
        return {"history": history, "start": conf["cutoff"]}

    def history(self):
        from run_demo import require

        if not self.reused_data:
            require(self.source.is_dir(), "Source CSV directory does not exist")
        settings = deepcopy(self.data)
        pin = settings["model"]["version"]
        history_run = self.reused_data["history-load"]["run_id"] if self.reused_data else self.run + "-history"
        if not pin:
            settings["model"]["artifact_namespace"] = self.run
        config = self.config("history", settings)
        if self.reused_data:
            loaded, processed = (self.reused_data[key] for key in ("history-load", "history-process"))
            self.save("history-load", loaded)
            self.save("history-process", processed)
        else:
            loaded = self.remembered("history-load", "load-history", history_run, config)
            processed = self.remembered("history-process", "process-history", history_run, config,
                                        "--bronze-snapshot-id", str(loaded["bronze_snapshot_id"]))
        require(processed["waiting_hours"] == 0 and processed["complete_hours"] > 0,
                "Demo history is incomplete")
        if pin:
            require(all(settings["streaming"].get(key) for key in ("history_run_id", "history_hourly_snapshot_id",
                                                                   "history_cohort_sha256")),
                    "A pinned model requires its compatible history run, snapshot and cohort hash in streaming config")
        else:
            trained = self.remembered("training", "retrain-model", history_run, config,
                                      "--job-run-id", self.run + "-training", "--cutoff", f"{self.start}T00:00:00",
                                      "--hourly-snapshot-id", str(processed["hourly_snapshot_id"]))
            require(trained["promoted"] is False, "Demo training must not promote the model")
            cohort = json.dumps(sorted(loaded["customer_ids"]), separators=(",", ":"), ensure_ascii=True).encode()
            settings["streaming"].update(history_run_id=history_run, history_hourly_snapshot_id=str(processed["hourly_snapshot_id"]),
                                         history_cohort_sha256=hashlib.sha256(cohort).hexdigest())
            settings["model"]["version"] = trained["model_version"]
        self.save("prepared", settings)

if __name__ == "__main__":
    from run_demo import main

    raise SystemExit(main(phase="history"))
