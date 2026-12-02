"""Verify row counts, image dimensions, and photometry in the Rusty COSMOS HATS build."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

from scripts.cosmos.build_nircam_hats import BANDS, IMAGE_SIZE, DEFAULT_OUTPUT, DEFAULT_SCRATCH


def main() -> None:
    scratch = Path(DEFAULT_SCRATCH)
    output = Path(DEFAULT_OUTPUT)
    inner = output / "cosmos/cosmos"
    dataset = inner / "dataset"
    markers = sorted(scratch.glob("cosmos_*.done.json"))
    if len(markers) != 20:
        raise ValueError(f"Expected 20 complete tile markers, found {len(markers)}")
    expected = sum(json.loads(path.read_text())["rows"] for path in markers)
    files = sorted(dataset.glob("Norder=*/Dir=*/Npix=*.parquet"))
    if not files or not (dataset / "_common_metadata").is_file():
        raise FileNotFoundError(f"HATS catalog is incomplete: {dataset}")
    actual = sum(pq.read_metadata(path).num_rows for path in files)
    if actual != expected:
        raise ValueError(f"HATS row count {actual} differs from tile shards {expected}")

    photo_map = json.loads((scratch / "augmentation_config.json").read_text())
    sample_file = next(path for path in files if pq.read_metadata(path).num_rows)
    batch = next(pq.ParquetFile(sample_file).iter_batches(batch_size=1))
    schema = batch.schema
    absent = set(photo_map) - set(schema.names)
    if absent:
        raise ValueError(f"HATS omitted photometry columns: {sorted(absent)[:10]}")
    row = batch.to_pylist()[0]
    if row["image"]["band"] != list(BANDS):
        raise ValueError("NIRCam band order differs from source configuration")
    if np.shape(row["image"]["flux"]) != (len(BANDS), IMAGE_SIZE, IMAGE_SIZE):
        raise ValueError("Image cutout shape differs from source configuration")
    if np.shape(row["image"]["ivar"]) != (len(BANDS), IMAGE_SIZE, IMAGE_SIZE):
        raise ValueError("Inverse-variance cutout shape differs from source configuration")
    if np.shape(row["image"]["mask"]) != (len(BANDS), IMAGE_SIZE, IMAGE_SIZE):
        raise ValueError("Image mask shape differs from source configuration")

    for flag in ("warn_flag", "flag_star", "flag_blend", "flag_star_hsc"):
        if flag not in schema.names:
            raise ValueError(f"HATS omitted quality flag {flag}")
    report = {"rows": actual, "tiles": len(markers), "partitions": len(files),
              "bands": BANDS, "image_shape": (len(BANDS), IMAGE_SIZE, IMAGE_SIZE),
              "source_catalog_columns": len(photo_map), "sample_object_id": row["object_id"]}
    (output / "cosmos" / "COSMOS2025_NIRCAM_VALIDATION.json").write_text(
        json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
