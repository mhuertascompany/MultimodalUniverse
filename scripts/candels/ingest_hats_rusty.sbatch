#!/bin/bash
#SBATCH --job-name=candels_hats_ingest
#SBATCH --partition=gen
#SBATCH --time=3-00:00:00
#SBATCH --cpus-per-task=2
#SBATCH --mem=192G
#SBATCH --output=/mnt/home/mhuertas/candels_hats_project/logs/ingest_%j.log

set -euo pipefail
cd /mnt/home/mhuertas/candels_hats_project
export PYTHONPATH=/mnt/home/mhuertas/candels_hats_project
exec /mnt/home/mhuertas/cosmos_hats_venv/bin/python -m scripts.candels.build_hats \
  --instrument "$1" --phase ingest --ingest-workers 2 --pixel-threshold 2048
