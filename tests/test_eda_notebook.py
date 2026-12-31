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

    def test_notebook_cells_are_valid_python_and_have_no_error_outputs(self):
        self.assertEqual(self.notebook["nbformat"], 4)
        self.assertIn("python3", self.notebook["metadata"]["kernelspec"]["name"])
        for cell in self.notebook["cells"]:
            self.assertTrue(cell.get("id"))
            if cell["cell_type"] == "code":
                compile("".join(cell["source"]), str(NOTEBOOK), "exec")
                if cell["execution_count"] is not None:
                    self.assertIsInstance(cell["execution_count"], int)
                    self.assertGreater(cell["execution_count"], 0)
                self.assertFalse(any(
                    output.get("output_type") == "error"
                    for output in cell["outputs"]
                ))

    def test_eda_reads_a_pinned_train_snapshot_and_caps_before_pandas(self):
        self.assertIn('_split_boundaries(settings, parse_timestamp(CUTOFF))', self.code)
        self.assertIn('train_start = boundaries["train_start"]', self.code)
        self.assertIn('SAMPLE_DAYS = 20', self.code)
        self.assertIn('boundaries["validation_start"]', self.code)
        self.assertIn('current_snapshot_id(spark, settings.table("readings"))', self.code)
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

    def test_model_ablation_is_kept_in_the_dedicated_notebook(self):
        self.assertNotIn("optuna", self.code)
        ablation_path = NOTEBOOK.with_name("02_small_model_ablation.ipynb")
        ablation_notebook = json.loads(ablation_path.read_text(encoding="utf-8"))
        ablation_code = "\n".join(
            "".join(cell["source"])
            for cell in ablation_notebook["cells"]
            if cell["cell_type"] == "code"
        )
        for expected in (
            "build_feature_frames", "spark_gbt", "spark_xgboost", "spark_random_forest",
            "validation_mae", "current_snapshot_id", "source_run_id", "candidate_results",
        ):
            with self.subTest(expected=expected):
                self.assertIn(expected, ablation_code)
        self.assertNotIn("EDA_DATA_RUN_ID", ablation_code)
        self.assertNotIn("EDA_HOURLY_SNAPSHOT_ID", ablation_code)



if __name__ == "__main__":
    unittest.main()
