from datetime import datetime, timedelta
from unittest.mock import patch
import unittest

from electricity_forecast.config import load_config
from electricity_forecast.ml import _publish_model_artifact, _split_boundaries, build_estimator, retrain_model


class TrainingSplitTests(unittest.TestCase):
    def test_full_history_cutoff_uses_8_month_train_and_2_month_holdouts(self):
        splits = _split_boundaries(load_config(), datetime(2012, 11, 2))
        self.assertEqual(splits["history_start"], datetime(2011, 11, 1))
        self.assertEqual(splits["train_start"], datetime(2011, 11, 8))
        self.assertEqual(splits["validation_start"], datetime(2012, 7, 5))
        self.assertEqual(splits["test_start"], datetime(2012, 9, 3))
        self.assertEqual(splits["first_validation_origin"], datetime(2012, 7, 4, 23))
        self.assertEqual(splits["first_test_origin"], datetime(2012, 9, 2, 23))
        self.assertEqual(splits["nominal_target_hours"], {"train": 5759, "validation": 1439, "test": 1440})

    def test_cutoff_must_be_timezone_naive_hour_boundary(self):
        with self.assertRaisesRegex(ValueError, "whole-hour"):
            _split_boundaries(load_config(), datetime(2013, 6, 1, 0, 30))


class EstimatorTests(unittest.TestCase):
    def test_spark_gbt_uses_its_validation_stopping_parameters(self):
        with patch("pyspark.ml.regression.GBTRegressor") as constructor:
            build_estimator("spark_gbt", {"maxDepth": 4, "maxIter": 100}, validation_col="is_validation")
        constructor.assert_called_once_with(
            featuresCol="features", labelCol="label", validationIndicatorCol="is_validation",
            validationTol=0.001, maxIter=100, stepSize=0.03, maxDepth=4,
            minInstancesPerNode=5, lossType="absolute", seed=42,
        )

    def test_spark_xgboost_is_cpu_only_and_uses_validation_early_stopping(self):
        with patch("xgboost.spark.SparkXGBRegressor") as constructor:
            build_estimator("spark_xgboost", {"max_depth": 4}, validation_col="is_validation")
        constructor.assert_called_once_with(
            features_col="features", label_col="label", validation_indicator_col="is_validation",
            device="cpu", tree_method="hist", n_estimators=2000, learning_rate=0.03,
            max_depth=4, min_child_weight=5.0, reg_lambda=1.0, eval_metric="mae",
            early_stopping_rounds=100, num_workers=1, random_state=42,
        )

    def test_rejects_gpu_and_unknown_estimators(self):
        with self.assertRaisesRegex(ValueError, "device"):
            build_estimator("spark_xgboost", {"device": "cuda"}, validation_col="is_validation")
        with self.assertRaisesRegex(ValueError, "Unsupported"):
            build_estimator("random_forest", {}, validation_col="is_validation")


class RetrainingTests(unittest.TestCase):
    def test_model_artifact_is_published_by_no_overwrite_rename(self):
        from unittest.mock import MagicMock

        spark = MagicMock()
        model = MagicMock()
        settings = load_config()
        fs = MagicMock()
        fs.exists.side_effect = [False, False]
        spark._jvm.org.apache.hadoop.fs.Path.return_value.getFileSystem.return_value = fs
        spark._jvm.org.apache.hadoop.fs.FileContext.getFileContext.return_value = MagicMock()
        spark._jvm.org.apache.hadoop.fs.Options.Rename.NONE = 0
        spark.sparkContext._gateway.new_array.return_value = [None]
        stream = MagicMock()
        fs.create.return_value = stream

        uri = _publish_model_artifact(spark, model, settings, {"algorithm": "spark_xgboost"}, "v1")

        self.assertEqual(uri, f"{settings.hdfs_root}/models/low_carbon_london/v1")
        model.write.return_value.save.assert_called_once()
        spark._jvm.org.apache.hadoop.fs.FileContext.getFileContext.return_value.rename.assert_called_once()
        stream.write.assert_called_once()
        stream.close.assert_called_once()

    def test_model_artifact_refuses_to_overwrite_existing_version(self):
        from unittest.mock import MagicMock

        spark = MagicMock()
        spark._jvm.org.apache.hadoop.fs.Path.return_value.getFileSystem.return_value.exists.return_value = True
        with self.assertRaisesRegex(FileExistsError, "already exists"):
            _publish_model_artifact(spark, MagicMock(), load_config(), {"algorithm": "spark_xgboost"}, "v1")

    def test_retrain_fits_one_configured_model_and_publishes_test_metrics(self):
        from unittest.mock import MagicMock

        settings = load_config()
        settings.data["training"].update(algorithm="spark_xgboost", params={"max_depth": 4})
        splits = {key: MagicMock(name=key) for key in ("train", "validation", "test")}
        manifest = {"split_rows": {"train": 100, "validation": 20, "test": 20}}
        fitted_pipeline = MagicMock(name="fitted_pipeline")
        transformed = MagicMock(name="test_predictions")
        fitted_pipeline.transform.return_value = transformed

        with patch("electricity_forecast.ml.prepare_training_data", return_value=(splits, manifest)), \
             patch("electricity_forecast.ml.build_estimator", return_value=object()) as estimator, \
             patch("pyspark.ml.Pipeline") as pipeline_cls, \
             patch("pyspark.ml.feature.StringIndexer") as indexer_cls, \
             patch("pyspark.ml.feature.VectorAssembler") as assembler_cls, \
             patch("pyspark.ml.evaluation.RegressionEvaluator") as evaluator_cls, \
             patch("pyspark.sql.functions.lit", side_effect=lambda value: value), \
             patch("electricity_forecast.ml._publish_model_artifact", return_value="hdfs://nn/models/v1") as publish:
            pipeline_cls.return_value.fit.return_value = fitted_pipeline
            evaluator_cls.return_value.evaluate.side_effect = [0.25, 0.4]
            result = retrain_model(
                object(), settings, "run-1", cutoff="2013-06-01T00:00:00", hourly_snapshot_id=7,
            )

        estimator.assert_called_once_with("spark_xgboost", {"max_depth": 4}, validation_col="is_validation")
        indexer_cls.assert_called_once_with(
            inputCol="customer_id", outputCol="customer_index", handleInvalid="keep",
        )
        assembler_cls.assert_called_once_with(
            inputCols=[
                "last_completed_hour_kw", "same_target_hour_previous_day_kw",
                "same_target_hour_previous_week_kw", "mean_previous_24h_kw",
                "target_hour", "target_day_of_week", "customer_index",
            ],
            outputCol="features", handleInvalid="error",
        )
        pipeline_cls.return_value.fit.assert_called_once()
        fitted_pipeline.transform.assert_called_once_with(splits["test"])
        self.assertEqual(result["test_mae"], 0.25)
        self.assertEqual(result["test_rmse"], 0.4)
        self.assertEqual(result["model_uri"], "hdfs://nn/models/v1")
        publish.assert_called_once()
        self.assertEqual(publish.call_args.args[3]["test_metrics"], {"mae": 0.25, "rmse": 0.4})

    def test_retrain_refuses_empty_temporal_splits_before_fitting(self):
        from unittest.mock import MagicMock

        settings = load_config()
        settings.data["training"].update(algorithm="spark_xgboost", params={})
        splits = {key: MagicMock(name=key) for key in ("train", "validation", "test")}
        manifest = {"split_rows": {"train": 0, "validation": 20, "test": 20}}
        with patch("electricity_forecast.ml.prepare_training_data", return_value=(splits, manifest)), \
             patch("electricity_forecast.ml.build_estimator") as estimator:
            with self.assertRaisesRegex(ValueError, "empty"):
                retrain_model(object(), settings, "run-1", cutoff="2013-06-01T00:00:00", hourly_snapshot_id=7)
        estimator.assert_not_called()


if __name__ == "__main__":
    unittest.main()
