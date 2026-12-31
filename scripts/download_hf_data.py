"""Download the London CSV files used by configs/local.yaml from Hugging Face."""

from __future__ import annotations

import json
from pathlib import Path
import re
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


REPO_ID = "Sufiyan83/Low-Carbon-London-Smart-Meter-Cleaned-FeatureReady"
REMOTE_DIR = "Partitioned LCL Data/Small LCL Data"
FILE_PATTERN = re.compile(r"LCL-June2015v2_[0-9]+\.csv")
ROOT = Path(__file__).resolve().parents[1]
DESTINATION = ROOT / "data" / "london" / "Small LCL Data"
API_URL = (
    f"https://huggingface.co/api/datasets/{REPO_ID}/tree/main"
    "?recursive=true&limit=1000"
)


def download_dataset(destination: Path = DESTINATION, *, open_url=None) -> bool:
    """Download the repository's matching CSVs unless the configured data is present."""
    open_url = open_url or urlopen
    destination = Path(destination)
    if destination.is_dir() and any(FILE_PATTERN.fullmatch(path.name) for path in destination.iterdir()):
        print(f"London CSV data already exists in {destination}; skipping download.")
        return False
    if destination.exists() and (not destination.is_dir() or any(destination.iterdir())):
        raise RuntimeError(f"Destination exists but has no matching London CSV files: {destination}")

    request = Request(API_URL, headers={"User-Agent": "electricity-forecast-data-downloader/1.0"})
    with open_url(request, timeout=60) as response:
        entries = json.loads(response.read())
    prefix = REMOTE_DIR + "/"
    files = sorted(
        (entry["path"] for entry in entries
         if entry.get("type") == "file" and entry.get("path", "").startswith(prefix)
         and FILE_PATTERN.fullmatch(entry["path"].rsplit("/", 1)[-1])),
    )
    if not files:
        raise RuntimeError(f"No {FILE_PATTERN.pattern} files found under {REMOTE_DIR} in {REPO_ID}")
    remote_sizes = {entry["path"]: entry.get("size") for entry in entries if entry.get("path") in files}

    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = destination.parent / f".{destination.name}.hf-download"
    staging.mkdir(exist_ok=True)
    for index, remote_path in enumerate(files, start=1):
        name = remote_path.rsplit("/", 1)[-1]
        target = staging / name
        if target.is_file():
            continue
        part = target.with_suffix(target.suffix + ".part")
        part.unlink(missing_ok=True)
        url = f"https://huggingface.co/datasets/{REPO_ID}/resolve/main/{quote(remote_path, safe='/')}"
        request = Request(url, headers={"User-Agent": "electricity-forecast-data-downloader/1.0"})
        print(f"Downloading {index}/{len(files)} {name}", flush=True)
        try:
            with open_url(request, timeout=120) as response, part.open("wb") as output:
                while chunk := response.read(1024 * 1024):
                    output.write(chunk)
            target_size = remote_sizes[remote_path]
            if target_size is not None and part.stat().st_size != target_size:
                raise RuntimeError(f"Downloaded size mismatch for {name}")
            part.replace(target)
        finally:
            part.unlink(missing_ok=True)

    downloaded = {path.name for path in staging.iterdir() if path.is_file() and FILE_PATTERN.fullmatch(path.name)}
    expected = {path.rsplit("/", 1)[-1] for path in files}
    if downloaded != expected:
        raise RuntimeError(f"Incomplete Hugging Face download: {len(downloaded)} of {len(expected)} CSV files")
    if destination.exists():
        destination.rmdir()
    staging.rename(destination)
    print(f"Downloaded {len(files)} CSV files to {destination}.")
    return True


def main() -> int:
    try:
        download_dataset()
    except (HTTPError, URLError, OSError, RuntimeError, ValueError) as exc:
        print(f"Hugging Face download failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
