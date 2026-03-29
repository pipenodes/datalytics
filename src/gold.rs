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
use crate::paths::{bronze_dir, dir_to_delta_url, gold_dir};

fn zstd_props() -> Result<WriterProperties> {
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).map_err(|e| anyhow::anyhow!("zstd: {e}"))?,
        ))
        .build())
}

pub async fn run_gold(
    data_root: &Path,
    opts: RunOptions,
    par: ParallelismConfig,
) -> Result<u64> {
    let g = gold_dir(data_root);
    tokio::fs::create_dir_all(&g).await?;

    let (sql_top, sql_bottom) = build_gold_sqls(opts);

    let total = if par.gold_parallel_datamarts {
        let (a, b) = try_join!(
            run_single_gold_table(
                data_root,
                opts,
                &sql_top,
                "produtos_mais_vendidos_com_10pct_em_estoque",
            ),
            run_single_gold_table(
                data_root,
                opts,
                &sql_bottom,
                "produto_menos_vendidos_ocupando_10pct_do_estoque",
            ),
        )?;
        info!("Gold produtos_mais_vendidos_com_10pct_em_estoque gravado");
        info!("Gold produto_menos_vendidos_ocupando_10pct_do_estoque gravado");
        a + b
    } else {
        let ctx = build_gold_context(data_root).await?;
        let a = write_sql_to_delta(
            &ctx,
            &sql_top,
            &g.join("produtos_mais_vendidos_com_10pct_em_estoque"),
            opts,
        )
        .await?;
        info!("Gold produtos_mais_vendidos_com_10pct_em_estoque gravado");
        let b = write_sql_to_delta(
            &ctx,
            &sql_bottom,
            &g.join("produto_menos_vendidos_ocupando_10pct_do_estoque"),
            opts,
        )
        .await?;
        info!("Gold produto_menos_vendidos_ocupando_10pct_do_estoque gravado");
        a + b
    };

    Ok(total)
}

async fn run_single_gold_table(
    data_root: &Path,
    opts: RunOptions,
    sql: &str,
    table_name: &str,
) -> Result<u64> {
    let ctx = build_gold_context(data_root).await?;
    let g = gold_dir(data_root);
    write_sql_to_delta(&ctx, sql, &g.join(table_name), opts).await
}

async fn build_gold_context(data_root: &Path) -> Result<SessionContext> {
    let br = bronze_dir(data_root);
    let ctx: SessionContext = create_session().into_inner();

    let url_est = dir_to_delta_url(&br.join("estoque"))?;
    let url_ven = dir_to_delta_url(&br.join("vendas"))?;

    let t_est = open_table(url_est).await?;
    let t_ven = open_table(url_ven).await?;

    ctx.register_table("estoque", t_est.table_provider().await?)?;
    ctx.register_table("vendas", t_ven.table_provider().await?)?;
    Ok(ctx)
}

fn build_gold_sqls(opts: RunOptions) -> (String, String) {
    let bid = opts.batch_id;
    let (vendas_where, estoque_where, batch_out) = if opts.incremental {
        (
            format!("WHERE batch_id = {bid}"),
            format!("WHERE batch_id = {bid}"),
            format!("CAST({bid} AS BIGINT)"),
        )
    } else {
        (
            String::new(),
            String::new(),
            "CAST(-1 AS BIGINT)".to_string(),
        )
    };

    let sql_top = format!(
        r#"
        WITH vendas_agg AS (
            SELECT produto_id,
                   SUM(qtd)::DOUBLE AS unidades_vendidas,
                   SUM(valor_total)::DOUBLE AS receita
            FROM vendas
            {vendas_where}
            GROUP BY produto_id
        ),
        estoque_agg AS (
            SELECT produto_id,
                   SUM(quantidade)::DOUBLE AS estoque_atual,
                   MAX(quantidade)::DOUBLE AS estoque_max
            FROM estoque
            {estoque_where}
            GROUP BY produto_id
        ),
        ranked AS (
            SELECT v.produto_id,
                   v.unidades_vendidas,
                   v.receita,
                   e.estoque_atual,
                   e.estoque_max,
                   NTILE(10) OVER (ORDER BY v.receita DESC) AS decil_receita
            FROM vendas_agg v
            INNER JOIN estoque_agg e ON v.produto_id = e.produto_id
        )
        SELECT produto_id,
               unidades_vendidas,
               receita,
               estoque_atual,
               estoque_max,
               decil_receita,
               {batch_out} AS batch_id
        FROM ranked
        WHERE decil_receita = 1
          AND estoque_max > 0.0
          AND estoque_atual >= 0.10 * estoque_max
    "#
    );

    let sql_bottom = format!(
        r#"
        WITH vendas_agg AS (
            SELECT produto_id,
                   COALESCE(SUM(qtd), 0)::DOUBLE AS unidades_vendidas
            FROM vendas
            {vendas_where}
            GROUP BY produto_id
        ),
        estoque_agg AS (
            SELECT produto_id,
                   SUM(quantidade)::DOUBLE AS estoque_atual
            FROM estoque
            {estoque_where}
            GROUP BY produto_id
        ),
        joined AS (
            SELECT v.produto_id,
                   v.unidades_vendidas,
                   e.estoque_atual
            FROM vendas_agg v
            INNER JOIN estoque_agg e ON v.produto_id = e.produto_id
        ),
        ordered AS (
            SELECT produto_id,
                   unidades_vendidas,
                   estoque_atual,
                   SUM(estoque_atual) OVER (
                       ORDER BY unidades_vendidas ASC, produto_id ASC
                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                   ) AS cum_estoque
            FROM joined
        ),
        tot AS (
            SELECT COALESCE(SUM(estoque_atual), 0.0)::DOUBLE AS t FROM estoque_agg
        ),
        cut AS (
            SELECT MIN(o.cum_estoque) AS limite
            FROM ordered o, tot
            WHERE o.cum_estoque >= 0.10 * tot.t
        )
        SELECT o.produto_id,
               o.unidades_vendidas,
               o.estoque_atual,
               o.cum_estoque,
               {batch_out} AS batch_id
        FROM ordered o, tot, cut c
        WHERE c.limite IS NOT NULL
          AND o.cum_estoque <= c.limite
    "#
    );
    (sql_top, sql_bottom)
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
        anyhow::bail!("Consulta Gold sem batches");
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
