"""London demo: forecast."""

from copy import deepcopy
import json
import math


PAIR_SQL = """
select json_build_object('matched', count(*), 'mae_kw', avg(abs(p.predicted_kw - a.actual_kw)))
from forecast.predictions p
join forecast.actual_hourly a
  on a.run_id = p.run_id and a.customer_id = p.customer_id
 and a.hour_start = p.target_start and a.hour_end = p.target_end
where p.run_id = :'run_id' and a.sample_count = 2
  and p.target_start = p.forecast_origin + interval '1 hour'
  and p.target_end = p.target_start + interval '1 hour';
"""


def verify_pairs(report, measured):
    if (measured["matched"] != report["matched"] or measured["mae_kw"] is None
            or not math.isclose(measured["mae_kw"], report["mae_kw"], rel_tol=1e-9, abs_tol=1e-12)):
        raise RuntimeError(f"Target-hour count or MAE differs from forecast: {measured}")


class ForecastPhase:
    phase = "forecast"

    @staticmethod
    def sample(data):
        from datetime import datetime, timedelta
        from electricity_forecast.contracts import target_window
        from run_demo import record_sample, require

        start = datetime.fromisoformat(data["start"])
        predictions = []
        for customer, history in data["history"].items():
            for hour in range(24):
                origin = start + timedelta(hours=hour)
                left, right = target_window(origin)
                predictions.append([customer, origin.isoformat(), left.isoformat(), right.isoformat(), history[left.hour]])
        require(len(predictions) == 48 and predictions[-1][2:] == ["2014-01-01T00:00:00", "2014-01-01T01:00:00", 2],
                "Bad forecast window")
        record_sample("forecast", predictions, dict(predictions=len(predictions), last_target=predictions[-1][2]))
        return {**data, "predictions": predictions}

    def forecast_config(self, label, actual_run):
        data = deepcopy(self.state["prepared"])
        data["forecast"].update(replay_run_id=self.state["replay-ingest"]["run_id"], actual_run_id=actual_run,
                                replay_hourly_snapshot_id=str(self.state["replay-ingest"]["hourly_snapshot_id"]))
        if self.reused_data:
            data["forecast"]["actual_hourly_snapshot_id"] = str(self.state["actual-ingest"]["hourly_snapshot_id"])
        return self.config(label, data)

    def forecast(self):
        from run_demo import emit, read_query, require

        self.wait_published_coverage()
        config = self.forecast_config("forecast", self.state["actual-ingest"]["run_id"])
        result = self.remembered("forecast", "forecast-generate", self.run + "-forecast", config)
        expected = self.customers * 24 * (self.end - self.start).days
        require(result["predictions"] == result["matched"] == expected and result["status_counts"] == {"GENERATED": expected},
                "Full demo forecast did not cover the completed stream window")
        measured = json.loads(read_query(PAIR_SQL, self.run + "-forecast"))
        verify_pairs(result, measured)
        self.save("target_check", measured)
        emit("demo_complete", **result)

if __name__ == "__main__":
    from run_demo import main

    raise SystemExit(main(phase="forecast"))
