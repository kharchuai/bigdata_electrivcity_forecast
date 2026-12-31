from datetime import date
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from demo_recovery import assert_no_changes, checkpoint_offsets, restart_boundaries
from run_demo import json_result, require_coverage, resolve_dates, wait_for
from run_demo_forecast import verify_pairs


class RecoveryContractTests(unittest.TestCase):
    def test_target_hour_reconciliation_rejects_missing_pairs_and_wrong_mae(self):
        expected = {"matched": 48, "mae_kw": 1.5}
        verify_pairs(expected, {"matched": 48, "mae_kw": 1.50000000001})
        for count, mae in [(46, 1.5), (48, 2.5), (48, None)]:
            with self.subTest(count=count, mae=mae), self.assertRaises(RuntimeError):
                verify_pairs(expected, {"matched": count, "mae_kw": mae})

    def test_recovery_resumes_at_exact_committed_int64_offsets(self):
        offset = 7384831663247957126
        checkpoint = "v1\n{}\n" + json.dumps({"step14": {"1": offset}})
        committed = checkpoint_offsets(checkpoint, "step14")
        self.assertEqual({"1": offset}, committed)
        restart_boundaries(committed, {"1": {"first": str(offset), "end_exclusive": str(offset + 2)}})
        with self.assertRaisesRegex(RuntimeError, "committed partition offsets"):
            restart_boundaries(committed, {"1": {"first": "0", "end_exclusive": str(offset + 2)}})

    def test_retry_contract_requires_every_write_count_to_be_zero(self):
        zero = {"new_predictions": 0, "new_actuals": 0, "changed_statuses": 0}
        assert_no_changes(zero)
        for key in zero:
            self.assertRaises(RuntimeError, assert_no_changes, {**zero, key: 1})
        self.assertRaises(RuntimeError, assert_no_changes, {})

    def test_forecast_gate_requires_both_complete_stream_windows(self):
        replay = {"complete_hours": 48, "waiting_hours": 0, "hourly_snapshot_id": "7384831663247957126"}
        actual = {"complete_hours": 2, "waiting_hours": 0, "hourly_snapshot_id": "2331023216305604460"}
        require_coverage(replay, actual, 2, 1, 1)
        with self.assertRaisesRegex(RuntimeError, "not completed"):
            require_coverage(replay, {**actual, "waiting_hours": 1}, 2, 1, 1)
        with self.assertRaisesRegex(RuntimeError, "valid hourly snapshot"):
            require_coverage(replay, {**actual, "hourly_snapshot_id": 2331023216305604460.0}, 2, 1, 1)

    def test_config_dates_and_cli_overrides(self):
        self.assertEqual(resolve_dates({"demo": {}}), (date(2013, 12, 31), date(2014, 1, 1)))
        self.assertEqual(resolve_dates({"demo": {"date": "2013-07-15", "end_date": "2013-07-16"}}),
                         (date(2013, 7, 15), date(2013, 7, 16)))
        self.assertEqual(resolve_dates({"demo": {}}, "2013-12-20", "2013-12-22"),
                         (date(2013, 12, 20), date(2013, 12, 22)))

    def test_cli_log_preserves_snapshot_precision_and_wait_has_a_deadline(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "cli.log"
            path.write_text('Spark log\n{\n "snapshot": 6644567837513832446\n}\nshutdown\n', encoding="utf-8")
            self.assertEqual(json_result(path), {"snapshot": 6644567837513832446})
        self.assertEqual(wait_for(lambda: "commit-0", 0, 1, "timeout"), "commit-0")
        with self.assertRaises(TimeoutError):
            wait_for(lambda: False, 0, 1, "timeout")
