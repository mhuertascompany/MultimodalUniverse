#!/usr/bin/env bash
#SBATCH --job-name=cosmos_nircam_hats
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem=128G
#SBATCH --time=2-00:00:00

set -euo pipefail
module load python/3.11.11

project_dir="$HOME/cosmos_hats_project"
venv_dir="$HOME/cosmos_hats_venv"
export PYTHONPATH="$project_dir${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export SETUPTOOLS_SCM_PRETEND_VERSION=0.0.0+cosmos

"$venv_dir/bin/python" -c 'import astropy, pyarrow, hats_import, dask.distributed'
cd "$project_dir"
"$venv_dir/bin/python" -u -m scripts.cosmos.build_nircam_hats \
    --num-processes 4 \
    --ingest-workers 4
