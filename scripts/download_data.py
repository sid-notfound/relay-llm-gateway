"""Download public datasets used by Relay. Files stay in data/ and are gitignored."""

from __future__ import annotations

import json
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"

AZURE_CONV = "https://raw.githubusercontent.com/Azure/AzurePublicDataset/master/data/AzureLLMInferenceTrace_conv.csv"
AZURE_CODE = "https://raw.githubusercontent.com/Azure/AzurePublicDataset/master/data/AzureLLMInferenceTrace_code.csv"
DOLLY = "https://huggingface.co/datasets/databricks/databricks-dolly-15k/resolve/main/databricks-dolly-15k.jsonl"


def download(url: str, dest: Path) -> dict:
    dest.parent.mkdir(parents=True, exist_ok=True)
    print(f"downloading {url}")
    urllib.request.urlretrieve(url, dest)
    size = dest.stat().st_size
    print(f"saved {dest} ({size} bytes)")
    return {"url": url, "path": str(dest.relative_to(ROOT)), "bytes": size}


def main() -> None:
    DATA.mkdir(parents=True, exist_ok=True)
    manifest = {
        "azure_conv": download(AZURE_CONV, DATA / "AzureLLMInferenceTrace_conv.csv"),
        "azure_code": download(AZURE_CODE, DATA / "AzureLLMInferenceTrace_code.csv"),
        "dolly": download(DOLLY, DATA / "databricks-dolly-15k.jsonl"),
    }
    (DATA / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print("wrote data/manifest.json")


if __name__ == "__main__":
    main()
