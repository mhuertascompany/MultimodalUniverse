#!/bin/bash
#SBATCH --job-name=candels_hats_validate
#SBATCH --partition=gen
#SBATCH --time=02:00:00
#SBATCH --cpus-per-task=1
#SBATCH --mem=16G
#SBATCH --output=/mnt/home/mhuertas/candels_hats_project/logs/validate_%j.log

set -euo pipefail
cd /mnt/home/mhuertas/candels_hats_project
export PYTHONPATH=/mnt/home/mhuertas/candels_hats_project
exec /mnt/home/mhuertas/cosmos_hats_venv/bin/python -m scripts.candels.validate_hats \
  --instrument "$1"
