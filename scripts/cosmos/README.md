# COSMOS-Web NIRCam HATS on Rusty

The Rusty builder is [`build_nircam_hats.py`](build_nircam_hats.py). It follows
the JADES HATS procedure: select catalog objects, cut SCI and WHT stamps,
write per-tile Parquet shards, and ingest them as a HATS collection. Each row
contains `object_id`, `ra`, `dec`, an `image` struct with `band`, `flux`,
`ivar`, `mask`, `psf_fwhm`, and `scale`, plus all columns of the published
COSMOS2025 photometry table.

Source data:

- COSMOS2025 published `phot.fits` table (VizieR mirror), 784,016 source rows.
- COSMOS-Web v0.8 NIRCam 30 mas SCI/WHT mosaics for F115W, F150W, F277W,
  F444W and tiles A1–A10/B1–B10.

The catalog selection is `0 < mag-auto-F277W < 27` with positive finite
`Flux-auto` in all four NIRCam bands. The output contains 160×160-pixel
NIRCam cutouts and all 360 columns of the published phot table. These include
HST, MIRI, ground-based, and IRAC photometry, morphology, and the four quality
flags `warn_flag`, `flag_star`, `flag_blend`, and `flag_star_hsc`. Column names
are normalized to lower-case underscores; the original-to-output map is saved
in `augmentation_config.json` and the output provenance file. Only the image
cutouts are limited to NIRCam.

With the current published table, 485,869 objects across all 20 tiles pass
the selection. Quality flags are carried into HATS without additional cuts.

On Rusty, the launcher stages this folder and the required `mmu` helpers,
installs `hats-import` in a dedicated Python environment, and submits
[`run_nircam_rusty.sbatch`](run_nircam_rusty.sbatch) with Slurm:

```bash
bash scripts/cosmos/launch_nircam_rusty.sh
```

The output collection is
`/mnt/ceph/users/polymathic/MultimodalUniverse_v1.6/cosmos`; the inner
HATS catalog is `cosmos/cosmos` beneath that collection.
Intermediate Parquet shards remain in
`/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_phot`
so interrupted jobs can resume completed tiles. The builder adds all source
catalog columns to those shards before HATS ingest, avoiding any need to
recut images when expanding the photometry. It fails if an input SCI/WHT
mosaic is missing or a tile fails to build.

A dependent Slurm validation job checks the final row count, all 20 tiles,
four 160×160 image bands, all 360 source columns, and the quality flags. Its
report is written as `COSMOS2025_NIRCAM_VALIDATION.json` next to the HATS
collection. To monitor the production jobs:

```bash
ssh rusty 'squeue -u "$USER" -n cosmos_nircam_hats,cosmos_nircam_check'
ssh rusty 'tail -n 20 /mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_phot/logs/slurm-<JOBID>.out'
```

The source phot table names these flags `warn-flag`, `flag-star`,
`flag-blend`, and `flag-star-HSC`. HATS exports them as underscore names.

The older `build_parent_sample_hats.py` targets the Candide master catalog and
includes MIRI. It is separate from this NIRCam-only Rusty workflow.
