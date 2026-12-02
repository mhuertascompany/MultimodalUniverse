# CANDELS ACS and WFC3 HATS catalogs

`build_hats.py` makes two HATS catalogs spanning COSMOS, EGS, GOODS-N,
GOODS-S, and UDS:

| Catalog | Image bands | Native mosaic scale | Cutout |
| --- | --- | --- | --- |
| `candels_acs` | F606W, F814W; GOODS fields also F850LP | 0.03 arcsec/pixel | 160 × 160 pixels |
| `candels_wfc3` | F125W, F160W; GOODS fields also F105W | 0.06 arcsec/pixel | 160 × 160 pixels |

The images come from MAST CANDELS v1.0 full-depth total DRZ/WHT mosaics.
Their flux and inverse variance retain the native FITS units. The `image`
struct follows the JADES/COSMOS schema (`band`, `flux`, `ivar`, `mask`,
`psf_fwhm`, `scale`). The PSF FWHM values are approximate filter values in
arcseconds. No magnitude cut is applied; a source is included when at least
one instrument band has positive weight at the cutout center.

All scalar columns from the official multiband catalog are kept. GOODS-N's
three photometry parts and SHARDS table are joined by `ID`. The Barro et al.
2019 infrared photometry and MIPS/PACS/SPIRE flag tables are also kept for
all five fields. Columns are named `<field>__<source>__<original_column>` in
lowercase with punctuation replaced by underscores. Other fields' columns
are null. The `object_id` is `<field>:<ID>` and `candels_field` identifies the
field. FITS units and source paths are recorded in the provenance JSON.

On Rusty, stage this script and `mmu/{hats_configs,hats_import}.py` under
`~/candels_hats_project`, then run `bash scripts/candels/launch_hats_rusty.sh`
there. The Slurm build job runs four independent field/instrument processes
within one node allocation; dependent jobs ingest each completed instrument
into HATS. Per-field parquet shards in
`/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/candels_{acs,wfc3}`
are restartable. Final collections are under
`/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats/candels_{acs,wfc3}`.
Run `python -m scripts.candels.validate_hats --instrument acs` (or `wfc3`)
after ingest to verify row counts, field identities, unique IDs, image size,
pixel scale, and the complete source schema. It writes a `*_VALIDATION.json`
report beside the collection.
