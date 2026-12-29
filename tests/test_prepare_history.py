"""Verify the compact CSV batch entry point and its shared pipeline integration."""
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts' / 'prepare_history.py'
spec = importlib.util.spec_from_file_location('standalone_history', SCRIPT)
batch = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = batch
spec.loader.exec_module(batch)

from electricity_forecast.replay import HistoryWindow, _scan_file


class PrepareHistoryTests(unittest.TestCase):
    def fixture(self, directory):
        directory = Path(directory)
        data = yaml.safe_load((ROOT / 'configs' / 'local.yaml').read_text(encoding='utf-8-sig'))
        data['source']['path'] = 'csv'
        config = directory / 'bulk.yaml'
        config.write_text(yaml.safe_dump(data), encoding='utf-8')
        csv = directory / 'csv'
        csv.mkdir()
        (csv / 'LCL-June2015v2_0.csv').write_text(
            'LCLid,stdorToU,DateTime,KWH/hh (per half hour)\n'
            'MAC000001,Std,2013-12-21 00:00:00,1\n'  # start boundary excluded
            'MAC000001,Std,2013-12-21 00:30:00,1\n'
            'MAC000002,Std,2013-12-21 01:00:00,Null\n'  # incomplete customer retained
            'MAC000002,Std,2013-12-21 02:00:00,2\n'
            'MAC000001,Std,2013-12-21 02:30:00,1\n', encoding='utf-8')
        return config

    def test_runs_from_unrelated_working_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            config = self.fixture(directory)
            completed = subprocess.run([sys.executable, str(SCRIPT), '--config', str(config), '--check-only', '--no-docker'],
                                       cwd=Path(directory) / 'csv', capture_output=True, text=True)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertEqual(json.loads(completed.stdout)['file_count'], 1)
            self.assertEqual(json.loads(completed.stdout)['customers'], 'all')

    def test_batch_window_preserves_missing_data_and_endpoints(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = batch.load_batch_config(self.fixture(directory), start="2013-12-21T00:00:00", end="2013-12-21T02:00:00")
            window = HistoryWindow.from_settings(settings)
            source, = batch.source_manifest(settings.path('csv'), settings['source']['file_glob'])
            rows = list(_scan_file(source, directory=str(settings.path('csv')), window=window))
            self.assertEqual([row[2] for row in rows[:-1]], [3, 4, 5])
            self.assertEqual(rows[1][8], ['MISSING_ENERGY'])
            self.assertEqual(rows[-2][9], 'history')

    def test_rejects_reversed_fractional_or_timezone_windows(self):
        for end in ('2013-12-20T00:00:00', '2013-12-21T02:00:00Z', '2013-12-21T02:00:00.1'):
            with self.subTest(end=end), tempfile.TemporaryDirectory() as directory:
                config = self.fixture(directory)
                with self.assertRaises(batch.ConfigError):
                    batch.load_batch_config(config, start="2013-12-21T00:00:00", end=end)

    def test_local_config_uses_project_paths_without_demo_boundaries(self):
        settings = batch.load_batch_config(ROOT / 'configs/local.yaml')
        self.assertEqual(settings.project_root, ROOT)
        self.assertEqual(settings.path(settings['source']['path']), (ROOT / settings['source']['path']).resolve())
        self.assertEqual(settings['batch'], {'start': None, 'end': None})
        self.assertEqual(settings['source']['customer_ids'], [])

    def test_inferred_bounds_include_first_and_last_reading(self):
        with tempfile.TemporaryDirectory() as directory:
            config = self.fixture(directory)
            settings = batch.load_batch_config(config)
            bounds = batch.resolve_batch_window(settings)
            self.assertEqual(bounds, {'start': '2013-12-20T23:00:00', 'end': '2013-12-21T03:00:00'})
            settings = batch.load_batch_config(config, start='2013-12-21T01:00:00')
            self.assertEqual(batch.resolve_batch_window(settings)['end'], '2013-12-21T03:00:00')
            settings = batch.load_batch_config(config, end='2013-12-21T01:00:00')
            self.assertEqual(batch.resolve_batch_window(settings)['start'], '2013-12-20T23:00:00')

    def test_explicit_cli_bounds_skip_inference(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = batch.load_batch_config(self.fixture(directory), start='2013-12-21T01:00:00', end='2013-12-21T04:00:00')
            with patch.object(batch, 'source_manifest', side_effect=AssertionError('must not scan')):
                self.assertEqual(batch.resolve_batch_window(settings)['end'], '2013-12-21T04:00:00')

    def test_default_dispatch_uses_shared_config_and_docker(self):
        with patch.object(batch, 'run_in_docker', return_value=0) as docker:
            self.assertEqual(batch.main(['--source', str(ROOT / 'data/demo'), '--run-id', 'unit-dispatch']), 0)
            options, settings = docker.call_args.args
            self.assertTrue(options.docker)
            self.assertEqual(settings.config_path, ROOT / 'configs/local.yaml')
            self.assertEqual(settings['batch'], {'start': None, 'end': None})

    def test_container_gets_native_flag_and_all_parser_overrides(self):
        with tempfile.TemporaryDirectory() as directory:
            config = self.fixture(directory)
            settings = batch.load_batch_config(config)
            options = SimpleNamespace(compose_file=str(ROOT / 'compose.yaml'), env_file=None,
                                      run_id='forward-test', start='2013-12-21T00:00:00',
                                      end='2013-12-21T02:00:00', bronze_only=True, check_only=True)
            with patch.object(batch.subprocess, 'run', return_value=SimpleNamespace(returncode=0)) as run:
                self.assertEqual(batch.run_in_docker(options, settings), 0)
                args = run.call_args.args[0]
                for option in ('--no-docker', '--no-deps', '--bronze-only', '--check-only'):
                    self.assertIn(option, args)
                self.assertEqual(args[args.index('--start') + 1], options.start)
                self.assertEqual(args[args.index('--end') + 1], options.end)
                self.assertEqual(args[args.index('--run-id') + 1], options.run_id)

    def test_csv_change_is_detected_during_scan(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = batch.load_batch_config(self.fixture(directory), start="2013-12-21T00:00:00", end="2013-12-21T02:00:00")
            source, = batch.source_manifest(settings.path('csv'), settings['source']['file_glob'])
            with (settings.path('csv') / source.name).open('a') as handle:
                handle.write('MAC000001,Std,2013-12-21 01:30:00,1\n')
            with self.assertRaisesRegex(batch.StorageError, 'source changed'):
                list(_scan_file(source, directory=str(settings.path('csv')),
                                      window=HistoryWindow.from_settings(settings)))


if __name__ == '__main__':
    unittest.main()
