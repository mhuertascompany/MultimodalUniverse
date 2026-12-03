"""Build native-scale, 160-pixel CANDELS ACS and WFC3 HATS image catalogs.

Each instrument produces one catalog spanning the five CANDELS fields. Every
scalar column in the official multiband photometry, GOODS-N SHARDS photometry,
and Barro et al. infrared photometry/flag tables is retained under a
field/source-qualified name. No magnitude cut is imposed; sources without
weight-map coverage in the requested instrument are omitted.

Run one field/instrument build per Slurm task, then ingest each instrument.
Build shards and completion markers are restartable without touching the other
field jobs. Mosaics are the full-depth v1.0 totals at their native pixel scale.
"""

from __future__ import annotations

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import re

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from astropy.io import fits
from astropy.wcs import WCS

FIELDS = ("cosmos", "egs", "goods-n", "goods-s", "uds")
RAW_ROOT = Path("/mnt/ceph/users/polymathic/external_data/astro/CANDELS")
SCRATCH_ROOT = Path("/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch")
HATS_ROOT = Path("/mnt/ceph/users/polymathic/MultimodalUniverse_v1.6")
SIZE = 160
CHUNK = 128
SCALE = {"acs": 0.03, "wfc3": 0.06}
PSF_FWHM = {"F606W": 0.08, "F814W": 0.09, "F850LP": 0.10,
            "F105W": 0.12, "F125W": 0.14, "F160W": 0.17}


def one(directory: Path, pattern: str) -> Path:
    matches = sorted(directory.rglob(pattern))
    if len(matches) != 1:
        raise FileNotFoundError(f"Expected one {pattern} in {directory}; got {len(matches)}")
    return matches[0]


def source_paths(root: Path, field: str) -> dict[str, Path]:
    directory = root / field / "catalogs/v1"
    if field == "goods-n":
        sources = {
            f"part{n}": one(directory, f"*goodsn-barro19*multi_v1-{n}_photometry-cat.fits")
            for n in (1, 2, 3)
        }
        sources["shards"] = one(directory, "*goodsn-barro19*photometry-shards-cat.fits")
    else:
        sources = {"main": one(directory, "*multiband*f160w_v1_cat.fits")}
    short_field = {"cosmos": "cos", "egs": "egs", "goods-n": "gdn",
                   "goods-s": "gds", "uds": "uds"}[field]
    sources["sfr"] = one(directory, f"*barro19*multi_v1_sfr-{short_field}-cat.fits")
    for band in ("mips", "pacs", "spire"):
        sources[f"sfr_flag_{band}"] = one(
            directory, f"*barro19*multi_v1_sfr-flag-{band}-{short_field}-cat.fits")
    return sources


def source_specs(root: Path) -> dict[str, dict[str, dict[str, object]]]:
    result = {}
    for field in FIELDS:
        specs = {}
        for tag, path in source_paths(root, field).items():
            with fits.open(path, memmap=True) as hdul:
                hdu = next(h for h in hdul if isinstance(h, fits.BinTableHDU))
                for col in hdu.columns:
                    safe = re.sub(r"[^a-z0-9]+", "_", col.name.lower()).strip("_")
                    name = f"{field.replace('-', '_')}__{tag}__{safe}"
                    if name in specs:
                        raise ValueError(f"Duplicate normalized source name: {name}")
                    if col.format.endswith("A"):
                        kind = "string"
                    elif col.format == "D":
                        kind = "float64"
                    elif col.format == "E":
                        kind = "float32"
                    elif col.format in {"K", "J", "I", "B"}:
                        kind = "int64"
                    else:
                        raise ValueError(f"Unsupported FITS format {path}: {col.name} {col.format}")
                    specs[name] = {"tag": tag, "column": col.name, "kind": kind,
                                   "unit": col.unit, "source": str(path)}
        result[field] = specs
    return result


def image_paths(root: Path, field: str, instrument: str) -> dict[str, tuple[Path, Path]]:
    total = {"cosmos": "cos-tot", "egs": "egs-tot", "goods-n": "gn-tot",
             "goods-s": "gs-tot", "uds": "uds-tot"}[field]
    base = root / field / total / "v1.0"
    if field in {"egs", "goods-n"}:
        base /= "30mas-acs" if instrument == "acs" else "60mas-all"
    science = {}
    for path in sorted(base.glob(f"hlsp_candels_hst_{instrument}_*_v1.0_drz.fits")):
        # Section mosaics are redundant with the full-depth total mosaics.
        if re.search(r"(?:sect|section)\d+", path.name):
            continue
        band = re.search(r"_(f\d+(?:w|lp|m))_v1\.0_drz\.fits$", path.name)
        if not band:
            raise ValueError(f"Cannot identify filter: {path}")
        band = band.group(1).upper()
        weight = path.with_name(path.name.replace("_drz.fits", "_wht.fits"))
        if not weight.is_file():
            raise FileNotFoundError(weight)
        if band in science:
            raise ValueError(f"Duplicate mosaic for {field} {instrument} {band}")
        science[band] = (path, weight)
    if not science or "F160W" not in science and instrument == "wfc3":
        raise FileNotFoundError(f"Missing full-depth {field} {instrument} mosaics")
    return dict(sorted(science.items()))


def arrow_type(kind: str) -> pa.DataType:
    return {"string": pa.string(), "float32": pa.float32(),
            "float64": pa.float64(), "int64": pa.int64()}[kind]


def column_values(data, indices: np.ndarray, column: str, kind: str) -> pa.Array:
    values = data[column][indices]
    if kind == "string":
        return pa.array([v.decode("ascii", "replace").strip() if isinstance(v, bytes)
                         else str(v).strip() for v in values], type=pa.string())
    if kind == "float32":
        return pa.array(np.asarray(values, dtype=np.float32), type=pa.float32())
    if kind == "float64":
        return pa.array(np.asarray(values, dtype=np.float64), type=pa.float64())
    return pa.array(np.asarray(values, dtype=np.int64), type=pa.int64())


def cutout(data: np.ndarray, x: float, y: float) -> np.ndarray:
    """Copy one centered stamp from a memory-mapped mosaic, zero-padding edges."""
    result = np.zeros((SIZE, SIZE), dtype=np.float32)
    if not np.isfinite(x) or not np.isfinite(y):
        return result
    x0, y0 = int(np.floor(x + 0.5)) - SIZE // 2, int(np.floor(y + 0.5)) - SIZE // 2
    x1, y1 = max(0, x0), max(0, y0)
    x2, y2 = min(data.shape[1], x0 + SIZE), min(data.shape[0], y0 + SIZE)
    if x2 > x1 and y2 > y1:
        result[y1 - y0:y2 - y0, x1 - x0:x2 - x0] = data[y1:y2, x1:x2]
    return np.nan_to_num(result, copy=False, nan=0.0, posinf=0.0, neginf=0.0)


def image_array(records: list[dict]) -> pa.StructArray:
    def cube(name: str, dtype: pa.DataType) -> pa.Array:
        return pa.array([r[name].tolist() for r in records],
                        type=pa.large_list(pa.large_list(pa.large_list(dtype))))
    return pa.StructArray.from_arrays([
        pa.array([r["bands"] for r in records], type=pa.list_(pa.string())),
        cube("flux", pa.float32()), cube("ivar", pa.float32()),
        cube("mask", pa.bool_()),
        pa.array([r["psf_fwhm"] for r in records], type=pa.list_(pa.float32())),
        pa.array([r["scale"] for r in records], type=pa.list_(pa.float32())),
    ], names=["band", "flux", "ivar", "mask", "psf_fwhm", "scale"])


def write_chunk(records: list[dict], tables: dict, rowmaps: dict, specs: dict, field: str,
                output: Path) -> None:
    indices = np.asarray([r["index"] for r in records], dtype=np.int64)
    columns = {
        "object_id": pa.array([r["object_id"] for r in records], type=pa.string()),
        "catalog_row": pa.array(indices, type=pa.int64()),
        "ra": pa.array([r["ra"] for r in records], type=pa.float64()),
        "dec": pa.array([r["dec"] for r in records], type=pa.float64()),
        "candels_field": pa.array([field] * len(records), type=pa.string()),
        "image": image_array(records),
    }
    for source_field, field_specs in specs.items():
        for name, spec in field_specs.items():
            columns[name] = (column_values(tables[spec["tag"]], rowmaps[spec["tag"]][indices],
                                           spec["column"], spec["kind"])
                             if source_field == field else
                             pa.nulls(len(records), type=arrow_type(spec["kind"])))
    temporary = output.with_suffix(".parquet.tmp")
    pq.write_table(pa.table(columns), temporary, compression="zstd")
    temporary.replace(output)


def build_field(args, specs: dict, field: str, scratch: Path, schema_hash: str) -> None:
    marker = scratch / f"{field}.done.json"
    config_path = scratch / f"{field}.build.json"
    config = {"schema_hash": schema_hash, "instrument": args.instrument,
              "field": field, "image_size": SIZE, "max_rows": args.max_rows,
              "raw_root": str(args.raw_root.resolve())}
    if config_path.is_file():
        if json.loads(config_path.read_text()) != config:
            raise RuntimeError(f"Changed build configuration: {config_path}")
    else:
        config_path.write_text(json.dumps(config, indent=2) + "\n")
    shards = sorted(scratch.glob(f"{field}_*.parquet"))
    if marker.is_file():
        report = json.loads(marker.read_text())
        if (report.get("schema_hash") == schema_hash and report.get("shards") == len(shards)
                and report.get("rows") == sum(pq.read_metadata(x).num_rows for x in shards)):
            print(f"{field} {args.instrument}: already complete ({report['rows']} rows)", flush=True)
            return
        raise RuntimeError(f"Incomplete or incompatible checkpoint: {marker}")
    for incomplete in scratch.glob(f"{field}_*.parquet.tmp"):
        incomplete.unlink()  # Final parquet shards are installed atomically.
    if [p.name for p in shards] != [f"{field}_{n:05d}.parquet" for n in range(len(shards))]:
        raise RuntimeError(f"Nonconsecutive shards for {field}; inspect {scratch}")
    selected = sum(pq.read_metadata(x).num_rows for x in shards)
    start_index = int(pq.read_table(shards[-1], columns=["catalog_row"])
                      .column("catalog_row")[-1].as_py()) + 1 if shards else 0
    paths = source_paths(args.raw_root, field)
    mosaics = image_paths(args.raw_root, field, args.instrument)
    bands = list(mosaics)
    count = len(shards)
    with ExitStack() as stack:
        tables = {}
        for tag, path in paths.items():
            hdul = stack.enter_context(fits.open(path, memmap=True))
            tables[tag] = next(h for h in hdul if isinstance(h, fits.BinTableHDU)).data
        primary = tables["part1" if field == "goods-n" else "main"]
        ids = np.asarray(primary["ID"], dtype=np.int64)
        rowmaps = {}
        for tag, table in tables.items():
            id_column = next((name for name in table.names if name.lower() == "id"), None)
            if id_column is None or len(table) != len(ids):
                raise ValueError(f"Catalog IDs do not align: {field} {tag}")
            other_ids = np.asarray(table[id_column], dtype=np.int64)
            order = np.argsort(other_ids)
            if not np.array_equal(other_ids[order], np.sort(ids)):
                raise ValueError(f"Catalog IDs do not match: {field} {tag}")
            # GOODS-N SHARDS is sorted lexicographically by ID in the release.
            rowmaps[tag] = order[np.searchsorted(other_ids[order], ids)]
        ra = np.asarray(primary["RA"], dtype=np.float64)
        dec_name = "DEC" if "DEC" in primary.names else "Dec"
        dec = np.asarray(primary[dec_name], dtype=np.float64)
        frames = {}
        for band, (sci_path, wht_path) in mosaics.items():
            sci_hdul = stack.enter_context(fits.open(sci_path, memmap=True))
            wht_hdul = stack.enter_context(fits.open(wht_path, memmap=True))
            sci, wht = sci_hdul[0], wht_hdul[0]
            if sci.data is None or wht.data is None or sci.data.shape != wht.data.shape:
                raise ValueError(f"Invalid SCI/WHT pair: {sci_path}")
            wcs = WCS(sci.header, fobj=sci_hdul).celestial
            # Drizzled images are rectified; the linear WCS avoids stale SIP/LUT
            # distortions present in some release headers.
            x, y = wcs.wcs_world2pix(ra, dec, 0)
            pixel_scale = 3600.0 * np.sqrt(abs(np.linalg.det(wcs.pixel_scale_matrix)))
            if abs(pixel_scale - SCALE[args.instrument]) > 0.001:
                raise ValueError(f"Unexpected {band} pixel scale: {pixel_scale}")
            frames[band] = (sci.data, wht.data, x, y)
        chunk = []
        for index in range(start_index, len(ids)):
            if args.max_rows and selected >= args.max_rows:
                break
            if not np.isfinite(ra[index]) or not np.isfinite(dec[index]):
                continue
            fluxes, ivars, masks = [], [], []
            for band in bands:
                sci, wht, x, y = frames[band]
                flux = cutout(sci, x[index], y[index])
                ivar = np.maximum(cutout(wht, x[index], y[index]), 0)
                fluxes.append(flux)
                ivars.append(ivar)
                masks.append(ivar > 0)
            if not any(mask[SIZE // 2, SIZE // 2] for mask in masks):
                continue
            chunk.append({
                "index": index, "object_id": f"{field}:{ids[index]}",
                "ra": float(ra[index]), "dec": float(dec[index]), "bands": bands,
                "flux": np.stack(fluxes), "ivar": np.stack(ivars),
                "mask": np.stack(masks),
                "psf_fwhm": [PSF_FWHM[band] for band in bands],
                "scale": [SCALE[args.instrument]] * len(bands),
            })
            selected += 1
            if len(chunk) == CHUNK:
                write_chunk(chunk, tables, rowmaps, specs, field,
                            scratch / f"{field}_{count:05d}.parquet")
                count += 1
                chunk.clear()
                if count % 32 == 0:
                    print(f"{field} {args.instrument}: {selected} rows", flush=True)
            if args.max_rows and selected >= args.max_rows:
                break
        if chunk:
            write_chunk(chunk, tables, rowmaps, specs, field,
                        scratch / f"{field}_{count:05d}.parquet")
            count += 1
    marker.write_text(json.dumps({"field": field, "instrument": args.instrument,
                                  "rows": selected, "shards": count,
                                  "schema_hash": schema_hash}, indent=2) + "\n")
    print(f"{field} {args.instrument}: complete {selected} rows in {count} shards", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--instrument", choices=tuple(SCALE), required=True)
    parser.add_argument("--field", choices=FIELDS)
    parser.add_argument("--phase", choices=("build", "ingest", "all"), default="all")
    parser.add_argument("--raw-root", type=Path, default=RAW_ROOT)
    parser.add_argument("--scratch-dir", type=Path)
    parser.add_argument("--output-root", type=Path)
    parser.add_argument("--max-rows", type=int, help="Smoke test only")
    parser.add_argument("--ingest-workers", type=int, default=2)
    parser.add_argument("--pixel-threshold", type=int, default=4096)
    args = parser.parse_args(argv)
    if args.phase == "ingest" and args.field:
        parser.error("--field is only valid for a build")
    name = f"candels_{args.instrument}"
    scratch = args.scratch_dir or SCRATCH_ROOT / name
    output_root = args.output_root or HATS_ROOT / name
    scratch.mkdir(parents=True, exist_ok=True)
    specs = source_specs(args.raw_root)
    schema_json = json.dumps(specs, sort_keys=True)
    schema_hash = hashlib.sha256(schema_json.encode()).hexdigest()
    if args.phase in ("build", "all"):
        for field in (args.field,) if args.field else FIELDS:
            build_field(args, specs, field, scratch, schema_hash)
    if args.phase in ("ingest", "all"):
        for field in FIELDS:
            marker = scratch / f"{field}.done.json"
            if not marker.is_file() or json.loads(marker.read_text()).get("schema_hash") != schema_hash:
                raise RuntimeError(f"Missing or incompatible build marker: {marker}")
        from mmu.hats_import import write_hats_from_parquet_dir
        provenance = output_root / f"{name.upper()}_PROVENANCE.json"
        if provenance.is_file():
            print(f"Already ingested: {output_root / name}", flush=True)
            return 0
        output_root.mkdir(parents=True, exist_ok=True)
        result = write_hats_from_parquet_dir(
            str(scratch), output_path=str(output_root.parent), catalog_name=name,
            pixel_threshold=args.pixel_threshold, n_workers=args.ingest_workers,
            tmp_dir=str(SCRATCH_ROOT / f"{name}_hats_tmp"),
            create_optional_summaries=False,
        )
        provenance.write_text(json.dumps({
            "instrument": args.instrument, "pixel_scale_arcsec": SCALE[args.instrument],
            "image_size": SIZE, "fields": list(FIELDS),
            "catalog_columns": specs, "schema_hash": schema_hash,
            "build_reports": {f: json.loads((scratch / f"{f}.done.json").read_text())
                              for f in FIELDS},
        }, indent=2) + "\n")
        print(f"HATS catalog complete: {result}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
