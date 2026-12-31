"""London demo: stream."""

from copy import deepcopy
import json


class StreamPhase:
    phase = "stream"

    @staticmethod
    def sample(data):
        from datetime import datetime, timedelta
        from electricity_forecast.contracts import ReadingEvent
        from run_demo import record_sample, require

        start = datetime.fromisoformat(data["start"])
        events, actuals = [], []
        for customer, history in data["history"].items():
            for hour in range(25):
                clock = start + timedelta(hours=hour)
                # Include the origin hour as a decoy and midnight as the final target.
                kw = history[hour % 24] + (1 if customer == "A" else 2)
                pair = []
                for offset, delta in [(0, -0.5), (30, 0.5)]:
                    t = clock + timedelta(minutes=offset)
                    event = ReadingEvent("sample", customer, t, t + timedelta(minutes=30), kw + delta, "sample")
                    require(event.hour_start == clock, "Wrong reading window")
                    events.append(event.as_dict())
                    pair.append(event.power_kw)
                actuals.append([customer, clock.isoformat(), (clock + timedelta(hours=1)).isoformat(), sum(pair)/2])
        require(len(events) == 100 and len(actuals) == 50 and actuals[-1][3] == 4, "Bad stream")
        record_sample("stream", events, dict(readings=len(events), hourly=len(actuals)))
        return {**data, "actuals": actuals}

    def stream_config(self, phase):
        prepared = deepcopy(self.state["prepared"])
        prepared["streaming"]["phase"] = phase
        return self.config(phase, prepared)

    def stream(self):
        from run_demo import require_coverage

        if self.reused_data:
            for phase in ("replay", "actual"):
                self.save(f"{phase}-ingest", self.reused_data[f"{phase}-ingest"])
            self.wait_published_coverage()
            return
        for phase in ("replay", "actual"):
            run_id = self.run + "-" + phase
            config = self.stream_config(phase)
            self.remembered(f"{phase}-produce", "stream-replay", run_id, config,
                            "--phase", phase, "--speed", str(self.speed))
            self.remembered(f"{phase}-ingest", "stream-ingest", run_id, config, "--record-sigterm")
        require_coverage(self.state["replay-ingest"], self.state["actual-ingest"], self.customers,
                         (self.end - self.start).days, self.data["demo"]["extra_actual_hours"])

    def wait_published_coverage(self):
        from run_demo import read_query, require_coverage, wait_for
        from demo_data import snapshot_id

        sql = """
        select coalesce((select metrics::text from ops.job_runs where run_id=:'run_id'
            and job_key='stream_ingest' and status='SUCCESS' and metrics->>'hourly_snapshot_id' is not null
            and metrics->>'hourly_snapshot_id'='{snapshot}'
            order by attempt desc limit 1),'null');
        """

        def ready():
            results = []
            for phase in ("replay", "actual"):
                source = self.state[f"{phase}-ingest"]
                pinned = snapshot_id(source["hourly_snapshot_id"])
                query = sql.format(snapshot=pinned)
                results.append(json.loads(read_query(query, source["run_id"])))
            if any(result is None for result in results):
                return False
            if any(str(result["hourly_snapshot_id"]) != str(self.state[f"{phase}-ingest"]["hourly_snapshot_id"])
                   for phase, result in zip(("replay", "actual"), results)):
                raise RuntimeError("Published source snapshot no longer matches the recorded demo snapshot")
            require_coverage(*results, self.customers, (self.end - self.start).days, self.data["demo"]["extra_actual_hours"])
            return True

        wait_for(ready, self.wait["bronze_commit_timeout_seconds"], self.wait["poll_seconds"],
                 "Timed out waiting for published replay and actual coverage")

if __name__ == "__main__":
    from run_demo import main

    raise SystemExit(main(phase="stream"))
