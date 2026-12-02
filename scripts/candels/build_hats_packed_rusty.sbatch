#!/bin/bash
#SBATCH --job-name=candels_hats_build
#SBATCH --partition=gen
#SBATCH --time=3-00:00:00
#SBATCH --cpus-per-task=8
#SBATCH --mem=192G
#SBATCH --output=/mnt/home/mhuertas/candels_hats_project/logs/build_packed_%j.log

set -euo pipefail
cd /mnt/home/mhuertas/candels_hats_project
export PYTHONPATH=/mnt/home/mhuertas/candels_hats_project
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
exec /mnt/home/mhuertas/cosmos_hats_venv/bin/python -u -m scripts.candels.run_builds_rusty
