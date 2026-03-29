"""
Le `year_benchmark.csv` (benchmark-year) e gera resumo em Markdown + graficos PNG.
Uso: python report_year.py [--csv benchmarks/year_benchmark.csv] [--out benchmarks/]
"""
from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--csv",
        type=Path,
        default=None,
        help="CSV gerado pelo benchmark-year",
    )
    parser.add_argument("--out", type=Path, default=None, help="Diretorio de saida")
    args = parser.parse_args()

    root = Path(__file__).resolve().parent
    csv_path = args.csv or (root / "year_benchmark.csv")
    if not csv_path.is_file():
        raise SystemExit(f"CSV nao encontrado: {csv_path}")

    out_dir = args.out or csv_path.parent
    out_dir.mkdir(parents=True, exist_ok=True)

    df = pl.read_csv(csv_path)
    summary = (
        df.group_by("layer")
        .agg(
            [
                pl.col("seconds").mean().alias("seconds_mean"),
                pl.col("seconds").median().alias("seconds_median"),
                pl.col("mem_kb").mean().alias("mem_kb_mean"),
                pl.col("disk_read_kb").mean().alias("disk_read_kb_mean"),
                pl.col("disk_write_kb").mean().alias("disk_write_kb_mean"),
                pl.col("rows").sum().alias("rows_total"),
            ]
        )
        .sort("layer")
    )

    md = out_dir / "year_benchmark_summary.md"
    text = "\n".join(
        [
            "# Relatorio benchmark anual (Delta B/S/G)",
            "",
            f"Fonte: `{csv_path.name}`",
            "",
            "## Agregado por camada",
            "",
            str(summary),
            "",
        ]
    )
    md.write_text(text, encoding="utf-8")

    for layer in df["layer"].unique().to_list():
        sub = df.filter(pl.col("layer") == layer)
        fig, ax = plt.subplots(figsize=(10, 4))
        ax.plot(sub["day"].to_list(), sub["seconds"].to_list())
        ax.set_title(f"Tempo (s) por dia — {layer}")
        ax.set_xlabel("day")
        ax.set_ylabel("seconds")
        ax.grid(True, alpha=0.3)
        fig.tight_layout()
        png = out_dir / f"year_benchmark_{layer}_seconds.png"
        fig.savefig(png, dpi=120)
        plt.close(fig)

    print(f"Markdown: {md}")
    print(f"Graficos em {out_dir}")


if __name__ == "__main__":
    main()
