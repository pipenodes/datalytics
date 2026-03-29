"""Chama json_to_parquet_staging para batch_id=1..365 se a pasta existir."""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--data", type=Path, default=None, help="Raiz data/ (default ../data)")
    p.add_argument("--day-min", type=int, default=1)
    p.add_argument("--day-max", type=int, default=365)
    args = p.parse_args()
    root = args.data or Path(__file__).resolve().parent.parent / "data"
    script = Path(__file__).resolve().parent / "json_to_parquet_staging.py"
    for day in range(args.day_min, args.day_max + 1):
        rel = f"json/incremental/batch_id={day}"
        if not (root / rel).is_dir():
            continue
        subprocess.run(
            [sys.executable, str(script), "--data", str(root), "--batch", rel],
            check=True,
        )
        if day % 50 == 0:
            print(f"convertido ate batch_id={day}")


if __name__ == "__main__":
    main()
