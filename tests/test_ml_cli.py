from contextlib import redirect_stdout
from io import StringIO
import json
import unittest
from unittest.mock import patch

from electricity_forecast.cli import main
from electricity_forecast.config import load_config


class RetrainCommandTests(unittest.TestCase):
    def test_retrain_command_passes_explicit_snapshot_and_stops_spark(self):
        settings = load_config(env_file="tests/connection.env")
        with patch("electricity_forecast.cli.load_config", return_value=settings), \
             patch("electricity_forecast.config.Settings.validate_connections"), \
             patch("electricity_forecast.storage.create_spark") as create, \
             patch("electricity_forecast.ml.retrain_model", return_value={"model_uri": "hdfs://nn/model/v1"}) as retrain, \
             redirect_stdout(StringIO()) as output:
            result = main([
                "retrain-model", "--run-id", "history-1", "--hourly-snapshot-id", "42",
                "--cutoff", "2014-02-15T00:00:00",
            ])

        self.assertEqual(result, 0)
        retrain.assert_called_once_with(
            create.return_value, settings, "history-1", cutoff="2014-02-15T00:00:00", hourly_snapshot_id=42,
        )
        create.return_value.stop.assert_called_once()
        self.assertEqual(json.loads(output.getvalue()), {"model_uri": "hdfs://nn/model/v1"})


if __name__ == "__main__":
    unittest.main()
