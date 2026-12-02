"""Run independent CANDELS field/instrument builds within one Slurm node."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import os
from pathlib import Path
import subprocess
import sys

from scripts.candels.build_hats import FIELDS


def build(instrument: str, field: str) -> tuple[str, str, int]:
    project = Path("/mnt/home/mhuertas/candels_hats_project")
    log_dir = project / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    job = os.environ.get("SLURM_JOB_ID", "manual")
    log = log_dir / f"build_{job}_{instrument}_{field}.log"
    command = [sys.executable, "-u", "-m", "scripts.candels.build_hats",
               "--instrument", instrument, "--field", field, "--phase", "build"]
    print(f"Starting {instrument} {field}: {log}", flush=True)
    with log.open("a") as output:
        result = subprocess.run(command, cwd=project, stdout=output,
                                stderr=subprocess.STDOUT, check=False)
    return instrument, field, result.returncode


def main() -> int:
    tasks = [(instrument, field) for instrument in ("acs", "wfc3") for field in FIELDS]
    failures = []
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {executor.submit(build, instrument, field): (instrument, field)
                   for instrument, field in tasks}
        for future in as_completed(futures):
            instrument, field, status = future.result()
            print(f"Finished {instrument} {field}: exit {status}", flush=True)
            if status:
                failures.append((instrument, field, status))
    if failures:
        print(f"Failed builds: {failures}", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
