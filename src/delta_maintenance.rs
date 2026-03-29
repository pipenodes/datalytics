//! OPTIMIZE em todas as tabelas Delta (VACUUM omitido: limitacoes em Windows com particoes + retencao).

use std::path::Path;

use anyhow::Result;
use deltalake::open_table;
use tracing::info;

use crate::paths::{bronze_dir, dir_to_delta_url, gold_dir, silver_dir};

fn bronze_entities() -> [&'static str; 5] {
    [
        "compradores",
        "vendedores",
        "produtos",
        "estoque",
        "vendas",
    ]
}

fn silver_tables() -> [&'static str; 2] {
    ["produtos_estoque", "produtos_venda"]
}

fn gold_tables() -> [&'static str; 2] {
    [
        "produtos_mais_vendidos_com_10pct_em_estoque",
        "produto_menos_vendidos_ocupando_10pct_do_estoque",
    ]
}

async fn optimize_path(path: &Path) -> Result<()> {
    if !path.join("_delta_log").exists() {
        return Ok(());
    }
    let url = dir_to_delta_url(path)?;
    let table = open_table(url).await?;
    let (_table, metrics) = table.optimize().await?;
    info!(path = %path.display(), partitions = metrics.partitions_optimized, "OPTIMIZE concluido");
    Ok(())
}

pub async fn run_maintenance(data_root: &Path) -> Result<()> {
    let br = bronze_dir(data_root);
    for e in bronze_entities() {
        optimize_path(&br.join(e)).await?;
    }
    let sv = silver_dir(data_root);
    for t in silver_tables() {
        optimize_path(&sv.join(t)).await?;
    }
    let g = gold_dir(data_root);
    for t in gold_tables() {
        optimize_path(&g.join(t)).await?;
    }
    Ok(())
}
