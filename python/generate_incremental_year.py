"""
Gera 365 cargas incrementais diarias: batch_id = dia (1..365), scale aleatorio 1..3.
IDs continuam apos a carga full (offsets cumulativos).
Saida: data/json/incremental/batch_id=<d>/<entidade>/part-*.jsonl
"""
from __future__ import annotations

import argparse
from datetime import timedelta
from pathlib import Path

import numpy as np
import polars as pl

from genlib import (
    ANCHOR,
    counts_for_scale,
    pareto_indices,
    semana_iso_int,
    write_ndjson_chunks,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="365 dias incrementais (scale 1-3 aleatorio)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Raiz dados (default: ../data)",
    )
    parser.add_argument(
        "--full-scale",
        type=int,
        default=10,
        help="Scale da carga full ja gerada (para offsets iniciais)",
    )
    parser.add_argument("--day-min", type=int, default=1, help="Primeiro dia (1..365)")
    parser.add_argument("--day-max", type=int, default=365, help="Ultimo dia inclusive")
    args = parser.parse_args()
    if args.day_min < 1 or args.day_max > 365 or args.day_max < args.day_min:
        raise SystemExit("--day-min/--day-max invalidos")

    rng = np.random.default_rng(args.seed)
    scales = rng.integers(1, 4, size=365, dtype=np.int64)

    root = args.out
    if root is None:
        root = Path(__file__).resolve().parent.parent / "data"
    root = root.resolve()
    js = root / "json" / "incremental"
    js.mkdir(parents=True, exist_ok=True)

    full = counts_for_scale(args.full_scale)
    off_compr = full.compr
    off_vend = full.vend
    off_prod = full.prod
    off_estq = full.estq
    off_vendas = full.vendas

    for day in range(1, args.day_min):
        sc = int(scales[day - 1])
        c = counts_for_scale(sc)
        off_compr += c.compr
        off_vend += c.vend
        off_prod += c.prod
        off_estq += c.estq
        off_vendas += c.vendas

    for day in range(args.day_min, args.day_max + 1):
        sc = int(scales[day - 1])
        c = counts_for_scale(sc)
        batch_id = day
        batch_seg = f"batch_id={batch_id}"
        base = js / batch_seg

        bid_lit = pl.lit(batch_id).cast(pl.Int64).alias("batch_id")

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

        d_cal = ANCHOR + timedelta(days=day - 1)
        ano = np.int32(d_cal.year)
        mes = np.int32(d_cal.month)
        dia = np.int32(d_cal.day)
        sem = np.int64(semana_iso_int(d_cal))

        estoque_ids = np.arange(1, c.estq + 1, dtype=np.int64) + off_estq
        produto_estq = pareto_indices(rng, c.estq, c.prod) + off_prod
        n_est = c.estq
        estoque = pl.DataFrame(
            {
                "estoque_id": estoque_ids,
                "produto_id": produto_estq,
                "quantidade": rng.integers(1, 500, size=n_est, dtype=np.int64),
                "deposito_id": rng.integers(1, 11, size=n_est, dtype=np.int64),
                "data_movimento": [d_cal] * n_est,
                "ano": [int(ano)] * n_est,
                "mes": [int(mes)] * n_est,
                "dia": [int(dia)] * n_est,
                "semana_iso": [int(sem)] * n_est,
            }
        ).with_columns(
            pl.col("data_movimento").cast(pl.Date),
            pl.col("ano").cast(pl.Int32),
            pl.col("mes").cast(pl.Int32),
            pl.col("dia").cast(pl.Int32),
            pl.col("semana_iso").cast(pl.Int64),
            bid_lit,
        )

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
        vendas = vendas.with_columns(
            pl.Series("valor_total", valor_total, dtype=pl.Float64),
            pl.lit(d_cal).cast(pl.Date).alias("data_venda"),
            pl.lit(ano).cast(pl.Int32).alias("ano"),
            pl.lit(mes).cast(pl.Int32).alias("mes"),
            pl.lit(dia).cast(pl.Int32).alias("dia"),
            pl.lit(sem).cast(pl.Int64).alias("semana_iso"),
            bid_lit,
        )

        write_ndjson_chunks(compradores, base, "compradores")
        write_ndjson_chunks(vendedores, base, "vendedores")
        write_ndjson_chunks(produtos, base, "produtos")
        write_ndjson_chunks(estoque, base, "estoque")
        write_ndjson_chunks(vendas, base, "vendas")

        off_compr += c.compr
        off_vend += c.vend
        off_prod += c.prod
        off_estq += c.estq
        off_vendas += c.vendas

        if day % 50 == 0 or day == 1:
            print(f"day {batch_id} scale={sc} compr={c.compr} ... ok")

    print(f"Incremental concluido: {js}/batch_id={args.day_min}..{args.day_max}")


if __name__ == "__main__":
    main()
