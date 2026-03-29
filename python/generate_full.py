"""
Carga inicial JSON (full) com scale padrao 10 e batch_id=0.
Saida: data/json/full/<entidade>/batch_id=0/part-*.jsonl
Estoque e vendas incluem data_movimento/data_venda, ano, mes, dia, semana_iso.
"""
from __future__ import annotations

import argparse
from datetime import timedelta
from pathlib import Path

import numpy as np
import polars as pl

from genlib import (
    ANCHOR,
    JSON_CHUNK_ROWS,
    counts_for_scale,
    pareto_indices,
    semana_iso_int,
    write_ndjson_chunks,
)

BATCH_ID = 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Gera JSON full (scale 10 default) em data/json/full/")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--scale", type=int, default=10, help="Multiplicador base (default 10 = full)")
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Raiz dados (default: ../data)",
    )
    args = parser.parse_args()
    if args.scale < 1:
        raise SystemExit("--scale >= 1")

    rng = np.random.default_rng(args.seed)
    scale = args.scale
    c = counts_for_scale(scale)

    root = args.out
    if root is None:
        root = Path(__file__).resolve().parent.parent / "data"
    js = root / "json" / "full"
    js.mkdir(parents=True, exist_ok=True)
    batch_seg = f"batch_id={BATCH_ID}"

    off_compr = 0
    off_vend = 0
    off_prod = 0
    off_estq = 0
    off_vendas = 0

    bid_lit = pl.lit(BATCH_ID).cast(pl.Int64).alias("batch_id")

    compradores = pl.DataFrame(
        {
            "comprador_id": np.arange(1, c.compr + 1, dtype=np.int64) + off_compr,
            "nome": [f"comprador_{i}" for i in range(off_compr + 1, off_compr + c.compr + 1)],
            "email": [f"c{i}@example.invalid" for i in range(off_compr + 1, off_compr + c.compr + 1)],
        }
    ).with_columns(bid_lit)

    vendedores = pl.DataFrame(
        {
            "vendedor_id": np.arange(1, c.vend + 1, dtype=np.int64) + off_vend,
            "nome": [f"vendedor_{i}" for i in range(off_vend + 1, off_vend + c.vend + 1)],
            "regiao_id": rng.integers(1, 28, size=c.vend, dtype=np.int64),
        }
    ).with_columns(bid_lit)

    produto_ids = np.arange(1, c.prod + 1, dtype=np.int64) + off_prod
    precos = np.round(rng.uniform(5.0, 5000.0, size=c.prod), 2)
    produtos = pl.DataFrame(
        {
            "produto_id": produto_ids,
            "vendedor_id": rng.integers(off_vend + 1, off_vend + c.vend + 1, size=c.prod, dtype=np.int64),
            "nome": [f"produto_{i}" for i in range(off_prod + 1, off_prod + c.prod + 1)],
            "preco_unit": precos,
        }
    ).with_columns(bid_lit)

    preco_by_pid = dict(zip(produto_ids.tolist(), precos.tolist()))

    estoque_ids = np.arange(1, c.estq + 1, dtype=np.int64) + off_estq
    produto_estq = pareto_indices(rng, c.estq, c.prod) + off_prod
    dias_e = rng.integers(0, 730, size=c.estq, dtype=np.int64)
    data_mov_list = [ANCHOR + timedelta(int(d)) for d in dias_e]
    ano_e = np.array([d.year for d in data_mov_list], dtype=np.int32)
    mes_e = np.array([d.month for d in data_mov_list], dtype=np.int32)
    dia_e = np.array([d.day for d in data_mov_list], dtype=np.int32)
    sem_e = np.array([semana_iso_int(d) for d in data_mov_list], dtype=np.int64)

    estoque = pl.DataFrame(
        {
            "estoque_id": estoque_ids,
            "produto_id": produto_estq,
            "quantidade": rng.integers(1, 500, size=c.estq, dtype=np.int64),
            "deposito_id": rng.integers(1, 11, size=c.estq, dtype=np.int64),
            "data_movimento": pl.Series("data_movimento", data_mov_list, dtype=pl.Date),
            "ano": ano_e,
            "mes": mes_e,
            "dia": dia_e,
            "semana_iso": sem_e,
        }
    ).with_columns(bid_lit)

    pv = pareto_indices(rng, c.vendas, c.prod) + off_prod
    qtds = rng.integers(1, 15, size=c.vendas, dtype=np.int64)
    vendas = pl.DataFrame(
        {
            "venda_id": np.arange(1, c.vendas + 1, dtype=np.int64) + off_vendas,
            "comprador_id": rng.integers(off_compr + 1, off_compr + c.compr + 1, size=c.vendas, dtype=np.int64),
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
    dias_v = rng.integers(0, 730, size=c.vendas, dtype=np.int64)
    data_v_list = [ANCHOR + timedelta(int(d)) for d in dias_v]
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

    base = js / batch_seg
    write_ndjson_chunks(compradores, base, "compradores")
    write_ndjson_chunks(vendedores, base, "vendedores")
    write_ndjson_chunks(produtos, base, "produtos")
    write_ndjson_chunks(estoque, base, "estoque")
    write_ndjson_chunks(vendas, base, "vendas")

    print(f"JSON full em {js}/{batch_seg}")
    print(
        f"scale={scale} batch_id={BATCH_ID} counts: compr={c.compr} vend={c.vend} "
        f"prod={c.prod} estq={c.estq} vendas={c.vendas}"
    )


if __name__ == "__main__":
    main()
