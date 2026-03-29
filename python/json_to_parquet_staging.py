"""
Le NDJSON gerado (full ou incremental) e grava Parquet ZSTD em data/staging/parquet/.
Copia o mesmo conteudo para data/staging/archive/batch_id=X/ (backup para benchmark).
Estoque e vendas: partition_by ano, mes, dia (Hive).
"""
from __future__ import annotations

import argparse
import re
import shutil
from pathlib import Path

import polars as pl

ENT_DIM = ("compradores", "vendedores", "produtos")
ENT_PART = ("estoque", "vendas")


def parse_batch_id(path_str: str) -> int:
    m = re.search(r"batch_id=(\d+)", path_str)
    if not m:
        raise ValueError(f"batch_id nao encontrado em {path_str}")
    return int(m.group(1))


def convert_one_batch(data_root: Path, batch_dir: Path, staging_root: Path) -> None:
    """batch_dir aponta para .../batch_id=X (com subpastas de entidade)."""
    rel = batch_dir.relative_to(data_root)
    s = str(rel)
    bid = parse_batch_id(s)

    for name in ENT_DIM:
        ent_dir = batch_dir / name
        if not ent_dir.is_dir():
            continue
        files = sorted(ent_dir.glob("part-*.jsonl"))
        if not files:
            continue
        df = pl.concat([pl.read_ndjson(f) for f in files], how="vertical")
        out = staging_root / "parquet" / name / f"batch_id={bid}"
        out.mkdir(parents=True, exist_ok=True)
        out_file = out / f"{name}.parquet"
        df.write_parquet(out_file, compression="zstd")

    for name in ENT_PART:
        ent_dir = batch_dir / name
        if not ent_dir.is_dir():
            continue
        files = sorted(ent_dir.glob("part-*.jsonl"))
        if not files:
            continue
        df = pl.concat([pl.read_ndjson(f) for f in files], how="vertical")
        out = staging_root / "parquet" / name / f"batch_id={bid}"
        out.mkdir(parents=True, exist_ok=True)
        df.write_parquet(out, partition_by=["ano", "mes", "dia"], compression="zstd")


def main() -> None:
    parser = argparse.ArgumentParser(description="NDJSON -> Parquet staging (zstd, Hive para TS)")
    parser.add_argument(
        "--data",
        type=Path,
        default=None,
        help="Raiz dados (default ../data)",
    )
    parser.add_argument(
        "--batch",
        type=str,
        required=True,
        help='Relativo a data/: ex. "json/full/batch_id=0" ou "json/incremental/batch_id=7"',
    )
    args = parser.parse_args()
    root = args.data
    if root is None:
        root = Path(__file__).resolve().parent.parent / "data"
    root = root.resolve()
    batch_dir = (root / args.batch).resolve()
    if not batch_dir.is_dir():
        raise SystemExit(f"Pasta inexistente: {batch_dir}")

    staging = root / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    convert_one_batch(root, batch_dir, staging)
    seg = batch_dir.name
    archive = staging / "archive" / seg
    if archive.exists():
        shutil.rmtree(archive)
    shutil.copytree(staging / "parquet", archive, dirs_exist_ok=True)
    print(f"Parquet staging em {staging / 'parquet'}; arquivo em {archive} para {args.batch}")


if __name__ == "__main__":
    main()
