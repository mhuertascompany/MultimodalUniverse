#!/usr/bin/env bash
#SBATCH --job-name=cosmos_nircam_smoke
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=16G
#SBATCH --time=00:30:00

set -euo pipefail
module load python/3.11.11
export PYTHONPATH="$HOME/cosmos_hats_project${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export SETUPTOOLS_SCM_PRETEND_VERSION=0.0.0+cosmos
cd "$HOME/cosmos_hats_project"
common_args=( \
    --num-processes 1 \
    --ingest-workers 1 \
    --max-tiles 1 \
    --max-rows-per-tile 2 \
    --scratch-dir /mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_phot_smoke160_full \
    --output-root /mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/cosmos_nircam_smoke160_full_hats \
)
"$HOME/cosmos_hats_venv/bin/python" -u -m scripts.cosmos.build_nircam_hats --phase build "${common_args[@]}"
"$HOME/cosmos_hats_venv/bin/python" -u -m scripts.cosmos.build_nircam_hats --phase augment "${common_args[@]}"
