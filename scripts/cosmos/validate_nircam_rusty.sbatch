#!/usr/bin/env bash
#SBATCH --job-name=cosmos_nircam_check
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=16G
#SBATCH --time=02:00:00

set -euo pipefail
module load python/3.11.11
export PYTHONPATH="$HOME/cosmos_hats_project${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
cd "$HOME/cosmos_hats_project"
"$HOME/cosmos_hats_venv/bin/python" -u -m scripts.cosmos.validate_nircam_hats
