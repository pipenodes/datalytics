use std::path::Path;

use anyhow::{Context, Result};
use deltalake::datafusion::arrow::array::RecordBatch;
use deltalake::datafusion::execution::context::SessionContext;
use deltalake::delta_datafusion::create_session;
use deltalake::open_table;
use deltalake::parquet::basic::{Compression, ZstdLevel};
use deltalake::parquet::file::properties::WriterProperties;
use deltalake::protocol::SaveMode;
use deltalake::DeltaTable;
use futures::try_join;
use tracing::info;

use crate::options::{ParallelismConfig, RunOptions};
use crate::paths::{bronze_dir, dir_to_delta_url, silver_dir};

fn zstd_props() -> Result<WriterProperties> {
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).map_err(|e| anyhow::anyhow!("zstd: {e}"))?,
        ))
        .build())
}

pub async fn run_silver(
    data_root: &Path,
    opts: RunOptions,
    par: ParallelismConfig,
) -> Result<u64> {
    let sv = silver_dir(data_root);
    tokio::fs::create_dir_all(&sv).await?;

    let (sql_pe, sql_pv) = build_silver_sqls(opts);

    let total = if par.silver_parallel_tables {
        let (a, b) = try_join!(
            run_single_silver_table(data_root, opts, &sql_pe, "produtos_estoque"),
            run_single_silver_table(data_root, opts, &sql_pv, "produtos_venda"),
        )?;
        info!("Silver produtos_estoque gravado");
        info!("Silver produtos_venda gravado");
        a + b
    } else {
        let ctx = build_silver_context(data_root).await?;
        let a = write_sql_to_delta(&ctx, &sql_pe, &sv.join("produtos_estoque"), opts).await?;
        info!("Silver produtos_estoque gravado");
        let b = write_sql_to_delta(&ctx, &sql_pv, &sv.join("produtos_venda"), opts).await?;
        info!("Silver produtos_venda gravado");
        a + b
    };

    Ok(total)
}

async fn run_single_silver_table(
    data_root: &Path,
    opts: RunOptions,
    sql: &str,
    table_name: &str,
) -> Result<u64> {
    let ctx = build_silver_context(data_root).await?;
    let sv = silver_dir(data_root);
    write_sql_to_delta(&ctx, sql, &sv.join(table_name), opts).await
}

async fn build_silver_context(data_root: &Path) -> Result<SessionContext> {
    let br = bronze_dir(data_root);
    let ctx: SessionContext = create_session().into_inner();

    let url_prod = dir_to_delta_url(&br.join("produtos"))?;
    let url_est = dir_to_delta_url(&br.join("estoque"))?;
    let url_ven = dir_to_delta_url(&br.join("vendas"))?;

    let t_prod = open_table(url_prod).await?;
    let t_est = open_table(url_est).await?;
    let t_ven = open_table(url_ven).await?;

    ctx.register_table("produtos", t_prod.table_provider().await?)?;
    ctx.register_table("estoque", t_est.table_provider().await?)?;
    ctx.register_table("vendas", t_ven.table_provider().await?)?;
    Ok(ctx)
}

fn build_silver_sqls(opts: RunOptions) -> (String, String) {
    let filter_pe = batch_filter_sql("p", "e", opts);
    let filter_pv = batch_filter_sql("p", "v", opts);

    let sql_pe = format!(
        r#"
        SELECT
            p.batch_id,
            p.produto_id,
            p.vendedor_id,
            p.nome AS produto_nome,
            p.preco_unit,
            e.estoque_id,
            e.quantidade AS estoque_quantidade,
            e.deposito_id
        FROM produtos AS p
        INNER JOIN estoque AS e
          ON p.produto_id = e.produto_id AND p.batch_id = e.batch_id
        {filter_pe}
    "#
    );

    let sql_pv = format!(
        r#"
        SELECT
            p.batch_id,
            p.produto_id,
            p.vendedor_id,
            p.nome AS produto_nome,
            p.preco_unit,
            v.venda_id,
            v.comprador_id,
            v.qtd,
            v.valor_total,
            v.data_venda
        FROM produtos AS p
        INNER JOIN vendas AS v
          ON p.produto_id = v.produto_id AND p.batch_id = v.batch_id
        {filter_pv}
    "#
    );
    (sql_pe, sql_pv)
}

fn batch_filter_sql(alias_a: &str, alias_b: &str, opts: RunOptions) -> String {
    if opts.incremental {
        format!(
            "WHERE {a}.batch_id = {bid} AND {b}.batch_id = {bid}",
            a = alias_a,
            b = alias_b,
            bid = opts.batch_id
        )
    } else {
        String::new()
    }
}

async fn write_sql_to_delta(
    ctx: &SessionContext,
    sql: &str,
    delta_dir: &Path,
    opts: RunOptions,
) -> Result<u64> {
    let save_mode = if opts.incremental {
        SaveMode::Append
    } else {
        SaveMode::Overwrite
    };

    if !opts.incremental && delta_dir.exists() {
        tokio::fs::remove_dir_all(delta_dir)
            .await
            .with_context(|| format!("remove {:?}", delta_dir))?;
    }
    tokio::fs::create_dir_all(delta_dir)
        .await
        .with_context(|| format!("create {:?}", delta_dir))?;

    let df = ctx.sql(sql).await?;
    let batches: Vec<RecordBatch> = df.collect().await?;
    if batches.is_empty() {
        anyhow::bail!("Consulta Silver sem batches");
    }
    let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();

    let url = dir_to_delta_url(delta_dir)?;
    let table = DeltaTable::try_from_url(url).await?;
    let wp = zstd_props()?;
    table
        .write(batches)
        .with_save_mode(save_mode)
        .with_writer_properties(wp)
        .await?;
    Ok(rows)
}
