"""Validate a completed CANDELS ACS or WFC3 HATS catalog on Rusty."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pyarrow.parquet as pq

from mmu.hats_configs import MMU_V2_HATS_ROOT
from scripts.candels.build_hats import FIELDS, SCALE, SIZE, source_specs, RAW_ROOT


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--instrument", choices=tuple(SCALE), required=True)
    args = parser.parse_args()
    name = f"candels_{args.instrument}"
    root = Path(MMU_V2_HATS_ROOT) / name
    inner = root / name / name
    provenance = root / f"{name.upper()}_PROVENANCE.json"
    if not provenance.is_file():
        raise FileNotFoundError(provenance)
    build = json.loads(provenance.read_text())["build_reports"]
    expected = sum(build[f]["rows"] for f in FIELDS)
    files = sorted((inner / "dataset").rglob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No HATS partitions under {inner / 'dataset'}")
    rows = sum(pq.read_metadata(path).num_rows for path in files)
    if rows != expected:
        raise ValueError(f"HATS rows {rows} differ from build rows {expected}")
    expected_columns = {name for field in source_specs(RAW_ROOT).values() for name in field}
    expected_columns.update(("object_id", "catalog_row", "ra", "dec", "candels_field", "image"))
    schema = pq.read_schema(files[0])
    missing = expected_columns - set(schema.names)
    if missing:
        raise ValueError(f"HATS schema lacks {len(missing)} columns: {sorted(missing)[:5]}")
    ids = set()
    field_counts = {f: 0 for f in FIELDS}
    sample_checked = False
    for path in files:
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(columns=["object_id", "candels_field"]):
            for object_id, field in zip(batch.column(0).to_pylist(), batch.column(1).to_pylist()):
                if field not in field_counts or not object_id.startswith(field + ":"):
                    raise ValueError(f"Invalid CANDELS identity: {field} {object_id}")
                if object_id in ids:
                    raise ValueError(f"Duplicate object_id: {object_id}")
                ids.add(object_id)
                field_counts[field] += 1
        if not sample_checked and parquet.metadata.num_rows:
            row = next(parquet.iter_batches(batch_size=1, columns=["image"])).to_pylist()[0]
            image = row["image"]
            if not image["band"] or any(
                len(stamp) != SIZE or any(len(line) != SIZE for line in stamp)
                for stamp in image["flux"]
            ):
                raise ValueError("Invalid image band or cutout size")
            if any(abs(value - SCALE[args.instrument]) > 0.001 for value in image["scale"]):
                raise ValueError("Unexpected pixel scale")
            sample_checked = True
    if field_counts != {f: build[f]["rows"] for f in FIELDS}:
        raise ValueError(f"Per-field HATS counts differ from build reports: {field_counts}")
    report = {"instrument": args.instrument, "rows": rows,
              "field_counts": field_counts, "partitions": len(files),
              "columns": len(schema.names), "image_size": SIZE,
              "pixel_scale_arcsec": SCALE[args.instrument]}
    (root / f"{name.upper()}_VALIDATION.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
