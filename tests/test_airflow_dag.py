import ast
from pathlib import Path
import unittest


DAG_PATH = Path(__file__).resolve().parents[1] / "dags" / "pipeline.py"


class QuarterlyRetrainingDagTests(unittest.TestCase):
    def test_dag_has_historical_quarterly_schedule_and_pinned_inputs(self):
        source = DAG_PATH.read_text(encoding="utf-8")
        ast.parse(source, filename=str(DAG_PATH))
        for expected in (
            'dag_id="electricity_training"',
            'schedule="0 0 2 2,5,8,11 *"',
            "catchup=True",
            'Variable.get("LOW_CARBON_LONDON_RUN_ID")',
            'Variable.get("LOW_CARBON_LONDON_HOURLY_SNAPSHOT_ID")',
            'context["data_interval_end"]',
            '"retrain-model"',
            "start_date=datetime(2012, 11, 3",
        ):
            with self.subTest(expected=expected):
                self.assertIn(expected, source)

    def test_dag_has_one_retrain_task_and_is_limited_to_the_historical_demo(self):
        source = DAG_PATH.read_text(encoding="utf-8")
        self.assertIn('task_id="retrain_model"', source)
        self.assertIn("end_date=datetime(2014, 2, 28", source)
        self.assertNotIn("Optuna", source)


if __name__ == "__main__":
    unittest.main()
