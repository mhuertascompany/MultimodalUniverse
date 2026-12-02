#!/bin/bash
# Submit CANDELS ACS/WFC3 builds and dependent HATS imports on Rusty.
set -euo pipefail
cd /mnt/home/mhuertas/candels_hats_project
mkdir -p logs
build_id=$(sbatch --parsable scripts/candels/build_hats_packed_rusty.sbatch)
acs_id=$(sbatch --parsable --dependency="afterok:${build_id}" \
  scripts/candels/ingest_hats_rusty.sbatch acs)
wfc3_id=$(sbatch --parsable --dependency="afterok:${build_id}" \
  scripts/candels/ingest_hats_rusty.sbatch wfc3)
acs_check_id=$(sbatch --parsable --dependency="afterok:${acs_id}" \
  scripts/candels/validate_hats_rusty.sbatch acs)
wfc3_check_id=$(sbatch --parsable --dependency="afterok:${wfc3_id}" \
  scripts/candels/validate_hats_rusty.sbatch wfc3)
printf 'build_job=%s\nacs_ingest=%s\nwfc3_ingest=%s\nacs_validation=%s\nwfc3_validation=%s\n' \
  "$build_id" "$acs_id" "$wfc3_id" "$acs_check_id" "$wfc3_check_id"
