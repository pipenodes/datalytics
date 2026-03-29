"""
Gera dados sinteticos determinísticos: Parquet + NDJSON particionado.
Volumes base (scale=1): 1M compradores, 20k vendedores, 100k produtos, 1M estoque, 1M vendas.
Use --scale N para multiplicar todos os volumes (ex.: --scale 5 quintuplica).
Cada rodada recebe --batch-id; IDs naturais são deslocados para nao colidir entre lotes no modo incremental.
Coluna batch_id em todas as entidades para filtro nas camadas Silver/Gold incrementais.
"""
from __future__ import annotations

import argparse
import json
from datetime import timedelta
from pathlib import Path

import numpy as np
import polars as pl

from genlib import ANCHOR, semana_iso_int

# Volumes base (scale=1) — alinhado ao RF inicial
BASE_N_COMPRADORES = 1_000_000
BASE_N_VENDEDORES = 20_000
BASE_N_PRODUTOS = 100_000
BASE_N_ESTOQUE = 1_000_000
BASE_N_VENDAS = 1_000_000

JSON_CHUNK_ROWS = 100_000


def pareto_indices(rng: np.random.Generator, n: int, high: int, shape: float = 1.35) -> np.ndarray:
    """Índices 1..high com viés tipo Pareto (cauda pesada)."""
    x = rng.pareto(shape, size=n)
    idx = (x / (x.max() + 1e-9) * (high - 1)).astype(np.int64) + 1
    return np.clip(idx, 1, high)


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


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Gera Parquet + NDJSON; --scale multiplica volumes base; --batch-id desloca IDs."
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Raiz de saida (default: ../data relativo a este script)",
    )
    parser.add_argument(
        "--scale",
        type=int,
        default=1,
        help="Multiplicador dos volumes base (ex.: 5 para quintuplicar). Default: 1",
    )
    parser.add_argument(
        "--batch-id",
        type=int,
        default=1,
        help="Identificador do lote (>=1). IDs de negocio sao deslocados por lote para append sem colisao.",
    )
    args = parser.parse_args()
    if args.scale < 1:
        raise SystemExit("--scale deve ser >= 1")
    if args.batch_id < 1:
        raise SystemExit("--batch-id deve ser >= 1")

    rng = np.random.default_rng(args.seed)
    scale = args.scale
    bid = args.batch_id

    n_compr = BASE_N_COMPRADORES * scale
    n_vend = BASE_N_VENDEDORES * scale
    n_prod = BASE_N_PRODUTOS * scale
    n_estq = BASE_N_ESTOQUE * scale
    n_vendas = BASE_N_VENDAS * scale

    # Deslocamento global por entidade para que lotes consecutivos nao reutilizem o mesmo ID
    off_compr = (bid - 1) * n_compr
    off_vend = (bid - 1) * n_vend
    off_prod = (bid - 1) * n_prod
    off_estq = (bid - 1) * n_estq
    off_vendas = (bid - 1) * n_vendas

    root = args.out
    if root is None:
        root = Path(__file__).resolve().parent.parent / "data"
    pq_dir = root / "parquet"
    js_dir = root / "json"
    pq_dir.mkdir(parents=True, exist_ok=True)
    js_dir.mkdir(parents=True, exist_ok=True)

    bid_lit = pl.lit(bid).cast(pl.Int64).alias("batch_id")

    compradores = pl.DataFrame(
        {
            "comprador_id": np.arange(1, n_compr + 1, dtype=np.int64) + off_compr,
            "nome": [f"comprador_{i}" for i in range(off_compr + 1, off_compr + n_compr + 1)],
            "email": [f"c{i}@example.invalid" for i in range(off_compr + 1, off_compr + n_compr + 1)],
        }
    ).with_columns(bid_lit)

    vendedores = pl.DataFrame(
        {
            "vendedor_id": np.arange(1, n_vend + 1, dtype=np.int64) + off_vend,
            "nome": [f"vendedor_{i}" for i in range(off_vend + 1, off_vend + n_vend + 1)],
            "regiao_id": rng.integers(1, 28, size=n_vend, dtype=np.int64),
        }
    ).with_columns(bid_lit)

    produto_ids = np.arange(1, n_prod + 1, dtype=np.int64) + off_prod
    precos = np.round(rng.uniform(5.0, 5000.0, size=n_prod), 2)
    produtos = pl.DataFrame(
        {
            "produto_id": produto_ids,
            "vendedor_id": rng.integers(off_vend + 1, off_vend + n_vend + 1, size=n_prod, dtype=np.int64),
            "nome": [f"produto_{i}" for i in range(off_prod + 1, off_prod + n_prod + 1)],
            "preco_unit": precos,
        }
    ).with_columns(bid_lit)

    preco_by_pid = dict(zip(produto_ids.tolist(), precos.tolist()))

    estoque_ids = np.arange(1, n_estq + 1, dtype=np.int64) + off_estq
    produto_estq = pareto_indices(rng, n_estq, n_prod) + off_prod
    dias_e = rng.integers(0, 730, size=n_estq, dtype=np.int64)
    data_mov_list = [ANCHOR + timedelta(int(d)) for d in dias_e]
    ano_e = np.array([d.year for d in data_mov_list], dtype=np.int32)
    mes_e = np.array([d.month for d in data_mov_list], dtype=np.int32)
    dia_e = np.array([d.day for d in data_mov_list], dtype=np.int32)
    sem_e = np.array([semana_iso_int(d) for d in data_mov_list], dtype=np.int64)
    estoque = pl.DataFrame(
        {
            "estoque_id": estoque_ids,
            "produto_id": produto_estq,
            "quantidade": rng.integers(1, 500, size=n_estq, dtype=np.int64),
            "deposito_id": rng.integers(1, 11, size=n_estq, dtype=np.int64),
            "data_movimento": pl.Series("data_movimento", data_mov_list, dtype=pl.Date),
            "ano": ano_e,
            "mes": mes_e,
            "dia": dia_e,
            "semana_iso": sem_e,
        }
    ).with_columns(bid_lit)

    pv = pareto_indices(rng, n_vendas, n_prod) + off_prod
    qtds = rng.integers(1, 15, size=n_vendas, dtype=np.int64)
    vendas = pl.DataFrame(
        {
            "venda_id": np.arange(1, n_vendas + 1, dtype=np.int64) + off_vendas,
            "comprador_id": rng.integers(off_compr + 1, off_compr + n_compr + 1, size=n_vendas, dtype=np.int64),
            "produto_id": pv,
            "qtd": qtds,
        }
    )
    vendedor_por_produto = {
        r["produto_id"]: r["vendedor_id"] for r in produtos.select(["produto_id", "vendedor_id"]).iter_rows(named=True)
    }
    vendas = vendas.with_columns(
        pl.Series(
            "vendedor_id",
            [vendedor_por_produto[int(pid)] for pid in vendas["produto_id"].to_list()],
            dtype=pl.Int64,
        )
    )
    valor_total = [
        float(preco_by_pid[int(pid)] * int(q))
        for pid, q in zip(vendas["produto_id"].to_list(), vendas["qtd"].to_list())
    ]
    vendas = vendas.with_columns(pl.Series("valor_total", valor_total, dtype=pl.Float64))
    dias = rng.integers(0, 730, size=n_vendas, dtype=np.int64)
    data_v_list = [ANCHOR + timedelta(int(d)) for d in dias]
    ano_v = np.array([d.year for d in data_v_list], dtype=np.int32)
    mes_v = np.array([d.month for d in data_v_list], dtype=np.int32)
    dia_v = np.array([d.day for d in data_v_list], dtype=np.int32)
    sem_v = np.array([semana_iso_int(d) for d in data_v_list], dtype=np.int64)
    vendas = vendas.with_columns(
        pl.Series("data_venda", data_v_list, dtype=pl.Date),
        pl.Series("ano", ano_v, dtype=pl.Int32),
        pl.Series("mes", mes_v, dtype=pl.Int32),
        pl.Series("dia", dia_v, dtype=pl.Int32),
        pl.Series("semana_iso", sem_v, dtype=pl.Int64),
        bid_lit,
    )

    compradores.write_parquet(pq_dir / "compradores.parquet", compression="zstd")
    vendedores.write_parquet(pq_dir / "vendedores.parquet", compression="zstd")
    produtos.write_parquet(pq_dir / "produtos.parquet", compression="zstd")
    estoque.write_parquet(pq_dir / "estoque.parquet", compression="zstd")
    vendas.write_parquet(pq_dir / "vendas.parquet", compression="zstd")

    write_ndjson_chunks(compradores, js_dir, "compradores")
    write_ndjson_chunks(vendedores, js_dir, "vendedores")
    write_ndjson_chunks(produtos, js_dir, "produtos")
    write_ndjson_chunks(estoque, js_dir, "estoque")
    write_ndjson_chunks(vendas, js_dir, "vendas")

    print(f"Parquet em {pq_dir}")
    print(f"NDJSON em {js_dir}")
    print(f"scale={scale} batch_id={bid} counts: compr={n_compr} vend={n_vend} prod={n_prod} estq={n_estq} vendas={n_vendas}")


if __name__ == "__main__":
    main()
