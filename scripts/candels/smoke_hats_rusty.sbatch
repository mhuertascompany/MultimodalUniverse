#!/bin/bash
#SBATCH --job-name=candels_hats_smoke
#SBATCH --partition=gen
#SBATCH --time=00:45:00
#SBATCH --cpus-per-task=2
#SBATCH --mem=32G
#SBATCH --output=/mnt/home/mhuertas/candels_hats_project/logs/smoke_%j.log

set -euo pipefail
cd /mnt/home/mhuertas/candels_hats_project
export PYTHONPATH=/mnt/home/mhuertas/candels_hats_project
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
python=/mnt/home/mhuertas/cosmos_hats_venv/bin/python
scratch=/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch/candels_acs_smoke_v2
"$python" -u -m scripts.candels.build_hats --instrument acs --field cosmos \
  --phase build --max-rows 1 --scratch-dir "$scratch"
"$python" -u -m scripts.candels.smoke_ingest
