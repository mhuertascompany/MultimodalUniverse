#!/usr/bin/env bash
# Stage the NIRCam-only COSMOS HATS build on Rusty and submit it to Slurm.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"
ssh -o ConnectTimeout=30 rusty 'mkdir -p "$HOME/cosmos_hats_project/scripts/cosmos" "$HOME/cosmos_hats_project/mmu"'
rsync -avR \
    scripts/cosmos/__init__.py \
    scripts/cosmos/build_nircam_hats.py \
    scripts/cosmos/run_nircam_rusty.sbatch \
    scripts/cosmos/validate_nircam_hats.py \
    scripts/cosmos/validate_nircam_rusty.sbatch \
    mmu/__init__.py \
    mmu/hats_configs.py \
    mmu/hats_import.py \
    rusty:cosmos_hats_project/
ssh -o ConnectTimeout=30 rusty 'module load python/3.11.11; if ! "$HOME/cosmos_hats_venv/bin/python" -c "import astropy, hats_import, numba; import pyarrow as pa; assert pa.Codec.is_available(\"zstd\")" 2>/dev/null; then python -m venv --system-site-packages "$HOME/cosmos_hats_venv"; "$HOME/cosmos_hats_venv/bin/python" -m pip install --upgrade "pyarrow==26.0.1" "hats-import==0.12.0" "numpy==2.4.6" "astropy==8.0.3" "coverage>=7.18"; fi'
build_job=$(ssh -o ConnectTimeout=30 rusty 'mkdir -p /mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_phot/logs; if test -n "$(squeue -h -u "$USER" -n cosmos_nircam_hats)"; then echo "A COSMOS NIRCam build is already queued or running" >&2; exit 1; fi; sbatch --parsable --output=/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_phot/logs/slurm-%j.out --error=/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_phot/logs/slurm-%j.err "$HOME/cosmos_hats_project/scripts/cosmos/run_nircam_rusty.sbatch"')
if [[ ! "$build_job" =~ ^[0-9]+$ ]]; then
    printf 'Unexpected Slurm job ID: %s\n' "$build_job" >&2
    exit 1
fi
check_job=$(ssh -o ConnectTimeout=30 rusty "sbatch --parsable --dependency=afterok:$build_job --output=/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_phot/logs/validate-%j.out --error=/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_phot/logs/validate-%j.err \"\$HOME/cosmos_hats_project/scripts/cosmos/validate_nircam_rusty.sbatch\"")
printf 'COSMOS build job: %s\nValidation job: %s\n' "$build_job" "$check_job"
