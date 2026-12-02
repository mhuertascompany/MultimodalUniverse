"""Build the COSMOS-Web NIRCam image + COSMOS2025 photometry HATS catalog.

This is the Rusty counterpart of ``scripts/jwst/build_parent_sample_hats.py``.
It uses the published COSMOS2025 ``phot.fits`` catalog and the IRSA NIRCam
v0.8 30 mas SCI/WHT mosaics. Images are NIRCam only; all available catalog
photometry, morphology, and quality flags are included as scalar columns.

Run from the repository root with ``python -m scripts.cosmos.build_nircam_hats``.
The build phase writes resumable per-tile parquet shards. The augmentation
phase adds all source columns without recutting images. The ingest phase
converts them to the normal MMU HATS collection with the JADES image schema.
"""

from __future__ import annotations

import argparse
import glob
import json
from multiprocessing import Pool
import os
from pathlib import Path
import re
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from astropy.io import fits
from astropy.nddata import Cutout2D
from astropy.wcs import WCS

CATALOG_NAME = "cosmos"
RAW_ROOT = Path("/mnt/ceph/users/polymathic/external_data/astro/COSMOSWeb")
DEFAULT_CATALOG = RAW_ROOT / "catalogs/COSMOS2025_VizieR_mirror/phot.fits"
DEFAULT_IMAGES = RAW_ROOT / "NIRCam/v0.8"
DEFAULT_SCRATCH = Path("/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_phot")
DEFAULT_OUTPUT = Path("/mnt/ceph/users/polymathic/MultimodalUniverse_v1.6")
BANDS = ("F115W", "F150W", "F277W", "F444W")
TILES = tuple(f"{letter}{n}" for letter in "AB" for n in range(1, 11))
IMAGE_SIZE = 160  # Match the requested JADES cutout dimensions.
CHUNK_SIZE = 128
MAG_LIMIT = 27.0
PSF_FWHM = {"F115W": 0.040, "F150W": 0.050, "F277W": 0.092, "F444W": 0.145}


def mosaic_path(images: Path, tile: str, band: str, kind: str) -> Path:
    return images / f"mosaic_nircam_{band.lower()}_COSMOS-Web_30mas_{tile}_v0_8_{kind}.fits"


def photometry_columns(columns: fits.ColDefs) -> dict[str, str]:
    """Map every scalar numeric NIRCam catalog measurement to a safe name."""
    output = {}
    for column in columns:
        name = column.name
        if not any(band in name for band in BANDS):
            continue
        # Exclude another survey's measurements even if a name mentions a band.
        if "HST-" in name or "F770W" in name:
            continue
        safe = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
        if safe in output:
            raise ValueError(f"Photometry name collision: {name} and {output[safe]}")
        output[safe] = name
    required = {f"{stem}_{band.lower()}" for band in BANDS for stem in
                ("flux_auto", "e_flux_auto", "mag_auto")}
    if not required.issubset(output):
        raise ValueError(f"Catalog lacks NIRCam photometry: {sorted(required - output.keys())}")
    return output


def all_catalog_columns(columns: fits.ColDefs) -> dict[str, dict[str, str | None]]:
    """Normalize every scalar column of the published COSMOS2025 phot table."""
    result = {}
    for column in columns:
        safe = re.sub(r"[^a-z0-9]+", "_", column.name.lower()).strip("_")
        if safe in result or safe in {"object_id", "ra", "dec", "image"}:
            raise ValueError(f"Catalog column name collision: {column.name}")
        if column.format not in {"D", "J", "I", "B", "3A", "4A"}:
            raise ValueError(f"Unsupported catalog column format: {column.name} {column.format}")
        result[safe] = {"source": column.name, "format": column.format,
                        "unit": column.unit}
    return result


def selection(catalog, max_rows_per_tile: int | None = None) -> dict[str, np.ndarray]:
    """JADES-style detection cut and positive flux in all four NIRCam bands."""
    mag = np.asarray(catalog["mag-auto-F277W"], dtype=np.float64)
    keep = np.isfinite(mag) & (mag > 0) & (mag < MAG_LIMIT)
    for band in BANDS:
        flux = np.asarray(catalog[f"Flux-auto-{band}"], dtype=np.float64)
        keep &= np.isfinite(flux) & (flux > 0)
    ra = np.asarray(catalog["RAJ2000"], dtype=np.float64)
    dec = np.asarray(catalog["DEJ2000"], dtype=np.float64)
    keep &= np.isfinite(ra) & np.isfinite(dec) & (ra >= 0) & (ra < 360)
    keep &= (dec >= -90) & (dec <= 90)
    tile_values = np.char.strip(np.asarray(catalog["Tile"]).astype("U3"))
    groups = {}
    for tile in TILES:
        indices = np.flatnonzero(keep & (tile_values == tile))
        if max_rows_per_tile is not None:
            indices = indices[:max_rows_per_tile]
        if len(indices):
            groups[tile] = indices
    return groups


def preflight(images: Path, tiles: tuple[str, ...]) -> None:
    missing = [str(mosaic_path(images, tile, band, kind))
               for tile in tiles for band in BANDS for kind in ("sci", "wht")
               if not mosaic_path(images, tile, band, kind).is_file()]
    if missing:
        raise FileNotFoundError(f"Missing {len(missing)} NIRCam inputs; first: {missing[:5]}")


def cutout(data: np.ndarray, wcs: WCS, ra: float, dec: float) -> np.ndarray:
    x, y = wcs.all_world2pix(ra, dec, 0)
    stamp = Cutout2D(data, (x, y), (IMAGE_SIZE, IMAGE_SIZE), mode="partial",
                     fill_value=0).data
    return np.nan_to_num(np.asarray(stamp, dtype=np.float32), copy=False,
                         nan=0.0, posinf=0.0, neginf=0.0)


def image_column(records: list[dict]) -> pa.StructArray:
    def cubes(field: str, dtype: pa.DataType) -> pa.Array:
        return pa.array([r[field].tolist() for r in records],
                        type=pa.large_list(pa.large_list(pa.large_list(dtype))))

    return pa.StructArray.from_arrays([
        pa.array([r["bands"] for r in records], type=pa.list_(pa.string())),
        cubes("flux", pa.float32()),
        cubes("ivar", pa.float32()),
        cubes("mask", pa.bool_()),
        pa.array([r["psf_fwhm"] for r in records], type=pa.list_(pa.float32())),
        pa.array([r["scale"] for r in records], type=pa.list_(pa.float32())),
    ], names=["band", "flux", "ivar", "mask", "psf_fwhm", "scale"])


def write_chunk(records: list[dict], output: Path, photo_map: dict[str, str]) -> int:
    columns = {
        "object_id": pa.array([r["object_id"] for r in records], type=pa.string()),
        "ra": pa.array([r["ra"] for r in records], type=pa.float64()),
        "dec": pa.array([r["dec"] for r in records], type=pa.float64()),
        "image": image_column(records),
    }
    for name in photo_map:
        columns[name] = pa.array([r["photometry"][name] for r in records],
                                 type=pa.float32())
    table = pa.table(columns)
    temporary = output.with_suffix(".parquet.tmp")
    codec = "zstd" if pa.Codec.is_available("zstd") else None
    pq.write_table(table, temporary, compression=codec)
    temporary.replace(output)
    return table.num_rows


def process_tile(work: tuple) -> tuple[str, int, str | None]:
    tile, indices, catalog_path, images_path, scratch_path, photo_map = work
    images = Path(images_path)
    scratch = Path(scratch_path)
    marker = scratch / f"cosmos_{tile}.done.json"
    if marker.is_file():
        report = json.loads(marker.read_text())
        shards = sorted(scratch.glob(f"cosmos_{tile}_*.parquet"))
        if (report.get("rows") == sum(pq.read_metadata(p).num_rows for p in shards)
                and report.get("shards") == len(shards)):
            return tile, report["rows"], None
        raise RuntimeError(f"Incomplete checkpoint for {tile}; inspect {scratch}")

    for partial in scratch.glob(f"cosmos_{tile}_*.parquet"):
        partial.unlink()
    for partial in scratch.glob(f"cosmos_{tile}_*.parquet.tmp"):
        partial.unlink()

    handles = []
    try:
        frames = {}
        for band in BANDS:
            sci_hdu = fits.open(mosaic_path(images, tile, band, "sci"), memmap=True)
            wht_hdu = fits.open(mosaic_path(images, tile, band, "wht"), memmap=True)
            handles.extend((sci_hdu, wht_hdu))
            sci = sci_hdu[0]
            wht = wht_hdu[0]
            if sci.data is None or wht.data is None or sci.data.shape != wht.data.shape:
                raise ValueError(f"Missing or misaligned SCI/WHT data for {tile} {band}")
            wcs = WCS(sci.header)
            scale = float(np.sqrt(abs(np.linalg.det(wcs.pixel_scale_matrix))) * 3600)
            frames[band] = (sci.data, wht.data, wcs, scale)

        count = 0
        chunk = []
        with fits.open(catalog_path, memmap=True) as catalog_hdu:
            catalog = catalog_hdu[1].data
            for index in indices:
                row = catalog[int(index)]
                ra, dec = float(row["RAJ2000"]), float(row["DEJ2000"])
                fluxes, ivars, masks, scales = [], [], [], []
                try:
                    for band in BANDS:
                        sci, wht, wcs, scale = frames[band]
                        flux = cutout(sci, wcs, ra, dec)
                        ivar = cutout(wht, wcs, ra, dec)
                        ivar = np.where(ivar > 0, ivar, 0).astype(np.float32)
                        fluxes.append(flux)
                        ivars.append(ivar)
                        masks.append(ivar > 0)
                        scales.append(scale)
                except (ValueError, RuntimeError) as error:
                    raise ValueError(f"Cutout failed for tile={tile} ID={row['Id']}: {error}") from error

                phot = {}
                for safe, original in photo_map.items():
                    value = row[original]
                    phot[safe] = np.float32(value) if np.isfinite(value) else np.float32(np.nan)
                chunk.append({
                    "object_id": str(int(row["Id"])), "ra": ra, "dec": dec,
                    "bands": list(BANDS), "flux": np.stack(fluxes),
                    "ivar": np.stack(ivars), "mask": np.stack(masks),
                    "psf_fwhm": [PSF_FWHM[band] for band in BANDS],
                    "scale": scales, "photometry": phot,
                })
                if len(chunk) == CHUNK_SIZE:
                    count += write_chunk(chunk, scratch / f"cosmos_{tile}_{count // CHUNK_SIZE:05d}.parquet", photo_map)
                    chunk.clear()
                    if count % 2048 == 0:
                        print(f"{tile}: {count}/{len(indices)} objects", flush=True)
            if chunk:
                count += write_chunk(chunk, scratch / f"cosmos_{tile}_{count // CHUNK_SIZE:05d}.parquet", photo_map)
        shards = list(scratch.glob(f"cosmos_{tile}_*.parquet"))
        temporary = marker.with_suffix(".tmp")
        temporary.write_text(json.dumps({"tile": tile, "rows": count, "shards": len(shards)}) + "\n")
        temporary.replace(marker)
        return tile, count, None
    except Exception as error:
        return tile, 0, f"{type(error).__name__}: {error}"
    finally:
        for handle in handles:
            handle.close()


_AUGMENT_HDU = None
_AUGMENT_DATA = None
_AUGMENT_COLUMNS = None


def _init_augment(catalog_path: str, column_map: dict) -> None:
    global _AUGMENT_HDU, _AUGMENT_DATA, _AUGMENT_COLUMNS
    _AUGMENT_HDU = fits.open(catalog_path, memmap=True)
    _AUGMENT_DATA = _AUGMENT_HDU[1].data
    _AUGMENT_COLUMNS = column_map


def _augment_shard(path: str) -> tuple[str, str, str | None]:
    """Atomically add missing source columns to an existing image shard."""
    shard = Path(path)
    try:
        table = pq.read_table(shard)
        if set(_AUGMENT_COLUMNS).issubset(table.schema.names):
            return shard.name, "already complete", None
        ids = np.asarray([int(value) for value in table.column("object_id").to_pylist()],
                         dtype=np.int64)
        if np.any(ids < 0) or np.any(ids >= len(_AUGMENT_DATA)):
            raise ValueError("Object ID outside catalog range")
        if not np.array_equal(np.asarray(_AUGMENT_DATA["Id"])[ids], ids):
            raise ValueError("Object ID does not match COSMOS2025 catalog row")
        for safe, spec in _AUGMENT_COLUMNS.items():
            if safe in table.schema.names:
                continue
            values = np.asarray(_AUGMENT_DATA[spec["source"]])[ids]
            fmt = spec["format"]
            if fmt.endswith("A"):
                column = pa.array([v.decode("ascii", "replace").strip()
                                   if isinstance(v, bytes) else str(v).strip()
                                   for v in values], type=pa.string())
            elif fmt == "B":
                column = pa.array(np.asarray(values, dtype=np.uint8), type=pa.uint8())
            elif fmt == "I":
                column = pa.array(np.asarray(values, dtype=np.int16), type=pa.int16())
            elif fmt == "J":
                column = pa.array(np.asarray(values, dtype=np.int32), type=pa.int32())
            else:
                column = pa.array(np.asarray(values, dtype=np.float32), type=pa.float32())
            table = table.append_column(safe, column)
        temporary = shard.with_name(shard.name + ".augmenting")
        pq.write_table(table, temporary,
                       compression="zstd" if pa.Codec.is_available("zstd") else None)
        temporary.replace(shard)
        return shard.name, "augmented", None
    except Exception as error:
        return shard.name, "failed", f"{type(error).__name__}: {error}"


def augment_shards(scratch: Path, catalog_path: Path, column_map: dict, workers: int) -> None:
    """Resume-safe upgrade of image shards to the complete photometry schema."""
    shards = sorted(scratch.glob("cosmos_*.parquet"))
    if not shards:
        raise FileNotFoundError(f"No image shards under {scratch}")
    config_path = scratch / "augmentation_config.json"
    if config_path.is_file():
        if json.loads(config_path.read_text()) != column_map:
            raise ValueError("Augmentation source schema changed; use a new scratch directory")
    else:
        config_path.write_text(json.dumps(column_map, indent=2) + "\n")
    failures = []
    completed = 0
    with Pool(workers, initializer=_init_augment,
              initargs=(str(catalog_path), column_map)) as pool:
        for name, state, error in pool.imap_unordered(_augment_shard, map(str, shards)):
            completed += 1
            if error:
                failures.append(f"{name}: {error}")
                print(f"AUGMENT FAILED {failures[-1]}", flush=True)
            if completed % 100 == 0 or completed == len(shards):
                print(f"Augmented/checked {completed}/{len(shards)} image shards", flush=True)
    if failures:
        raise RuntimeError(f"{len(failures)} shard augmentations failed: {failures[:3]}")
    (scratch / "augmentation_complete.json").write_text(json.dumps({
        "shards": len(shards), "columns": len(column_map),
        "source": str(catalog_path.resolve())}, indent=2) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog-path", type=Path, default=DEFAULT_CATALOG)
    parser.add_argument("--images-root", type=Path, default=DEFAULT_IMAGES)
    parser.add_argument("--scratch-dir", type=Path, default=DEFAULT_SCRATCH)
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--phase", choices=("build", "augment", "ingest", "all"), default="all")
    parser.add_argument("--num-processes", type=int, default=4)
    parser.add_argument("--ingest-workers", type=int, default=4)
    parser.add_argument("--pixel-threshold", type=int, default=8192)
    parser.add_argument("--max-tiles", type=int)
    parser.add_argument("--max-rows-per-tile", type=int)
    args = parser.parse_args(argv)

    if not args.catalog_path.is_file():
        parser.error(f"Catalog not found: {args.catalog_path}")
    if args.num_processes < 1 or args.ingest_workers < 1:
        parser.error("Worker counts must be positive")
    args.scratch_dir.mkdir(parents=True, exist_ok=True)
    with fits.open(args.catalog_path, memmap=True) as hdul:
        if len(hdul) < 2 or hdul[1].data is None:
            raise ValueError("COSMOS photometry FITS table is missing")
        photo_map = photometry_columns(hdul[1].columns)
        full_map = all_catalog_columns(hdul[1].columns)
        groups = selection(hdul[1].data, args.max_rows_per_tile)
    tiles = tuple(tile for tile in TILES if tile in groups)
    if args.max_tiles is not None:
        tiles = tiles[:args.max_tiles]
    if not tiles:
        raise ValueError("No COSMOS2025 objects pass the selection")
    preflight(args.images_root, tiles)

    config = {
        "catalog": str(args.catalog_path.resolve()),
        "catalog_size": args.catalog_path.stat().st_size,
        "images_root": str(args.images_root.resolve()),
        "tiles": tiles,
        "image_size": IMAGE_SIZE,
        "chunk_size": CHUNK_SIZE,
        "mag_limit": MAG_LIMIT,
        "max_rows_per_tile": args.max_rows_per_tile,
        "photometry_columns": photo_map,
    }
    config_path = args.scratch_dir / "build_config.json"
    if config_path.exists():
        if json.loads(config_path.read_text()) != json.loads(json.dumps(config)):
            raise ValueError(f"Scratch configuration changed; use a different --scratch-dir: {args.scratch_dir}")
    else:
        config_path.write_text(json.dumps(config, indent=2) + "\n")
    print(f"Selected {sum(len(groups[t]) for t in tiles)} objects in {len(tiles)} tiles; "
          f"{len(photo_map)} NIRCam photometry columns", flush=True)

    if args.phase in ("build", "all"):
        work = [(tile, groups[tile], str(args.catalog_path), str(args.images_root),
                 str(args.scratch_dir), photo_map) for tile in tiles]
        if args.num_processes > 1:
            with Pool(args.num_processes) as pool:
                results = pool.map(process_tile, work)
        else:
            results = list(map(process_tile, work))
        failures = [(tile, error) for tile, _, error in results if error]
        for tile, count, error in results:
            print(f"{tile}: {count} rows" + (f"; ERROR {error}" if error else ""), flush=True)
        if failures:
            raise RuntimeError(f"{len(failures)} tile builds failed; rerun to resume: {failures[:3]}")

    if args.phase in ("augment", "all"):
        missing = [tile for tile in tiles if not (args.scratch_dir / f"cosmos_{tile}.done.json").is_file()]
        if missing:
            raise RuntimeError(f"Cannot augment until every tile is complete: {missing}")
        augment_shards(args.scratch_dir, args.catalog_path, full_map, args.num_processes)

    if args.phase in ("ingest", "all"):
        from mmu.hats_import import write_hats_from_parquet_dir

        missing = [tile for tile in tiles if not (args.scratch_dir / f"cosmos_{tile}.done.json").is_file()]
        if missing:
            raise RuntimeError(f"Tile shards are incomplete: {missing}")
        augmented = args.scratch_dir / "augmentation_complete.json"
        if not augmented.is_file() or json.loads(augmented.read_text()).get("columns") != len(full_map):
            raise RuntimeError("Full photometry augmentation has not completed")
        complete_marker = args.output_root / CATALOG_NAME / "COSMOS2025_NIRCAM_PROVENANCE.json"
        if complete_marker.is_file():
            print(f"Already ingested: {args.output_root / CATALOG_NAME / CATALOG_NAME}", flush=True)
            return 0
        ingest_tmp = args.scratch_dir.parent / f"{args.scratch_dir.name}_hats_tmp"
        output = write_hats_from_parquet_dir(
            str(args.scratch_dir), output_path=str(args.output_root),
            catalog_name=CATALOG_NAME, pixel_threshold=args.pixel_threshold,
            n_workers=args.ingest_workers, tmp_dir=str(ingest_tmp), debug=False,
            create_optional_summaries=False,
        )
        complete_marker.write_text(json.dumps({
            "build": config, "full_photometry_columns": full_map,
            "catalog_columns": len(full_map)}, indent=2) + "\n")
        print(f"HATS catalog complete: {output}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
