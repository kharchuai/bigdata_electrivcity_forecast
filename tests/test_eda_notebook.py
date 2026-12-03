import json
from pathlib import Path
import unittest


NOTEBOOK = Path(__file__).resolve().parents[1] / "notebooks" / "01_london_eda.ipynb"


class EdaNotebookTests(unittest.TestCase):
    def setUp(self):
        self.notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
        self.code = "\n".join(
            "".join(cell["source"])
            for cell in self.notebook["cells"]
            if cell["cell_type"] == "code"
        )

    def test_notebook_cells_are_valid_python_and_have_no_saved_results(self):
        self.assertEqual(self.notebook["nbformat"], 4)
        self.assertIn("python3", self.notebook["metadata"]["kernelspec"]["name"])
        for cell in self.notebook["cells"]:
            self.assertTrue(cell.get("id"))
            if cell["cell_type"] == "code":
                compile("".join(cell["source"]), str(NOTEBOOK), "exec")
                self.assertIsNone(cell["execution_count"])
                self.assertEqual(cell["outputs"], [])

    def test_eda_reads_a_pinned_train_snapshot_and_caps_before_pandas(self):
        self.assertIn('"2011-11-08T00:00:00"', self.code)
        self.assertIn('"2011-11-28T00:00:00"', self.code)
        self.assertIn('read_iceberg(spark, settings.table("readings"), READINGS_SNAPSHOT_ID)', self.code)
        self.assertIn("MAX_SAMPLE_ROWS = 5_000", self.code)
        self.assertIn("limit(MAX_SAMPLE_ROWS + 1)", self.code)
        self.assertLess(self.code.index("if sample_count > MAX_SAMPLE_ROWS"), self.code.index("toPandas()"))

    def test_notebook_contains_quality_checks_and_sample_provenance(self):
        for expected in (
            "sample_manifest.json", "run_id", "snapshot_id", "customer_ids", "missing_intervals",
            "cohort_customer_ids", "duplicate_keys", "conflicting_values", "energy_kwh", "hourly_avg_kw",
        ):
            with self.subTest(expected=expected):
                self.assertIn(expected, self.code)

    def test_hourly_example_only_reports_hours_with_both_half_hour_samples(self):
        self.assertIn(
            'hourly_example.loc[hourly_example["sample_count"] < 2, "hourly_avg_kw"] = float("nan")',
            self.code,
        )

    def test_notebook_runs_validation_only_optuna_ablation_for_cpu_boosting_models(self):
        for expected in (
            "prepare_training_data", "optuna.create_study", "'spark_gbt'", "'spark_xgboost'",
            "validation", "best_params", "EDA_HOURLY_SNAPSHOT_ID", "2012-11-02T00:00:00",
        ):
            with self.subTest(expected=expected):
                self.assertIn(expected, self.code)
        self.assertIn("ablation_splits['validation']", self.code)
        self.assertNotIn("ablation_splits['test']", self.code)


if __name__ == "__main__":
    unittest.main()
