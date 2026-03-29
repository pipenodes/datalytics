"""Funcoes partilhadas: volumes base, datas, escrita NDJSON, Pareto."""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl

BASE_N_COMPRADORES = 1_000_000
BASE_N_VENDEDORES = 20_000
BASE_N_PRODUTOS = 100_000
BASE_N_ESTOQUE = 1_000_000
BASE_N_VENDAS = 1_000_000

JSON_CHUNK_ROWS = 100_000

ANCHOR = date(2025, 1, 1)


def semana_iso_int(d: date) -> int:
    y, w, _ = d.isocalendar()
    return y * 100 + w


def pareto_indices(rng: np.random.Generator, n: int, high: int, shape: float = 1.35) -> np.ndarray:
    x = rng.pareto(shape, size=n)
    idx = (x / (x.max() + 1e-9) * (high - 1)).astype(np.int64) + 1
    return np.clip(idx, 1, high)


@dataclass
class Counts:
    compr: int
    vend: int
    prod: int
    estq: int
    vendas: int


def counts_for_scale(scale: int) -> Counts:
    return Counts(
        compr=BASE_N_COMPRADORES * scale,
        vend=BASE_N_VENDEDORES * scale,
        prod=BASE_N_PRODUTOS * scale,
        estq=BASE_N_ESTOQUE * scale,
        vendas=BASE_N_VENDAS * scale,
    )


def write_ndjson_chunks(df: pl.DataFrame, out_dir: Path, name: str) -> None:
    d = out_dir / name
    d.mkdir(parents=True, exist_ok=True)
    n = df.height
    part = 0
    for start in range(0, n, JSON_CHUNK_ROWS):
        part += 1
        chunk = df.slice(start, min(JSON_CHUNK_ROWS, n - start))
        path = d / f"part-{part:05d}.jsonl"
        with path.open("w", encoding="utf-8") as f:
            for row in chunk.iter_rows(named=True):
                f.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
