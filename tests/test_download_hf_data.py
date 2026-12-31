from io import BytesIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from scripts.download_hf_data import REMOTE_DIR, download_dataset


class DownloadHuggingFaceDataTests(unittest.TestCase):
    def test_existing_csv_skips_without_network_access(self):
        with tempfile.TemporaryDirectory() as folder:
            destination = Path(folder) / "Small LCL Data"
            destination.mkdir()
            (destination / "LCL-June2015v2_0.csv").write_text("existing", encoding="utf-8")
            open_url = Mock()

            self.assertFalse(download_dataset(destination, open_url=open_url))

        open_url.assert_not_called()

    def test_downloads_only_matching_csv_files_and_publishes_complete_directory(self):
        csv_path = f"{REMOTE_DIR}/LCL-June2015v2_0.csv"
        csv_bytes = b"LCLid,stdorToU,DateTime,KWH/hh (per half hour)\r\n"
        responses = [
            BytesIO(json.dumps([
                {"type": "file", "path": csv_path, "size": len(csv_bytes)},
                {"type": "file", "path": f"{REMOTE_DIR}/notes.txt", "size": 4},
            ]).encode()),
            BytesIO(csv_bytes),
        ]
        open_url = Mock(side_effect=responses)

        with tempfile.TemporaryDirectory() as folder:
            destination = Path(folder) / "Small LCL Data"
            self.assertTrue(download_dataset(destination, open_url=open_url))
            self.assertEqual((destination / "LCL-June2015v2_0.csv").read_bytes(), csv_bytes)

        self.assertEqual(open_url.call_count, 2)


if __name__ == "__main__":
    unittest.main()
