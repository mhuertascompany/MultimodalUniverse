#!/bin/bash
#SBATCH --job-name=candels_hats_build
#SBATCH --partition=gen
#SBATCH --time=3-00:00:00
#SBATCH --cpus-per-task=2
#SBATCH --mem=64G
#SBATCH --array=0-9%2
#SBATCH --output=/mnt/home/mhuertas/candels_hats_project/logs/build_%A_%a.log

set -euo pipefail
cd /mnt/home/mhuertas/candels_hats_project
fields=(cosmos egs goods-n goods-s uds)
instruments=(acs wfc3)
field=${fields[$((SLURM_ARRAY_TASK_ID % 5))]}
instrument=${instruments[$((SLURM_ARRAY_TASK_ID / 5))]}
export PYTHONPATH=/mnt/home/mhuertas/candels_hats_project
exec /mnt/home/mhuertas/cosmos_hats_venv/bin/python -m scripts.candels.build_hats \
  --instrument "$instrument" --field "$field" --phase build
