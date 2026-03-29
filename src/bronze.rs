use std::fs::File;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use arrow::compute::cast;
use arrow::datatypes::DataType;
use deltalake::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake::parquet::basic::{Compression, ZstdLevel};
use deltalake::parquet::file::properties::WriterProperties;
use deltalake::protocol::SaveMode;
use deltalake::DeltaTable;
use futures::future::try_join_all;
use tracing::info;
use walkdir::WalkDir;

use crate::options::{ParallelismConfig, RunOptions};
use crate::paths::{bronze_dir, dir_to_delta_url, staging_parquet_dir, staging_processed_dir};

const ENTITIES: &[&str] = &[
    "compradores",
    "vendedores",
    "produtos",
    "estoque",
    "vendas",
];

fn partition_cols_for(entity: &str) -> Option<Vec<&'static str>> {
    match entity {
        "estoque" | "vendas" => Some(vec!["ano", "mes", "dia"]),
        _ => None,
    }
}

fn writer_props_zstd() -> Result<WriterProperties> {
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).map_err(|e| anyhow::anyhow!("zstd level: {e}"))?,
        ))
        .build())
}

/// Garante ano, mes, dia como Int32 para particao Delta.
fn ensure_partition_int32(batch: deltalake::arrow::record_batch::RecordBatch) -> Result<deltalake::arrow::record_batch::RecordBatch> {
    let schema = batch.schema();
    let mut cols = batch.columns().to_vec();
    let mut fields: Vec<deltalake::arrow::datatypes::Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();

    for name in ["ano", "mes", "dia"] {
        if let Some((i, f)) = fields.iter().enumerate().find(|(_, f)| f.name() == name) {
            if f.data_type() != &DataType::Int32 {
                cols[i] = cast(&cols[i], &DataType::Int32)?;
                fields[i] = deltalake::arrow::datatypes::Field::new(name, DataType::Int32, f.is_nullable());
            }
        }
    }

    let new_schema = std::sync::Arc::new(deltalake::arrow::datatypes::Schema::new(fields));
    deltalake::arrow::record_batch::RecordBatch::try_new(new_schema, cols).map_err(|e| e.into())
}

fn collect_parquet_batches(parquet_path: &Path) -> Result<Vec<deltalake::arrow::record_batch::RecordBatch>> {
    let file = File::open(parquet_path).with_context(|| format!("open {:?}", parquet_path))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("parquet reader {:?}", parquet_path))?;
    let reader = builder.with_batch_size(65_536).build()?;
    let mut out = Vec::new();
    for batch in reader {
        let b = batch.with_context(|| format!("read batch {:?}", parquet_path))?;
        out.push(ensure_partition_int32(b)?);
    }
    Ok(out)
}

fn list_parquet_files(dir: &Path) -> Result<Vec<PathBuf>> {
    if !dir.exists() {
        anyhow::bail!("Pasta staging ausente: {:?}. Rode json_to_parquet_staging.py para este batch_id.", dir);
    }
    let mut v: Vec<PathBuf> = WalkDir::new(dir)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .map(|e| e.path().to_path_buf())
        .filter(|p| p.extension().map(|x| x == "parquet").unwrap_or(false))
        .collect();
    v.sort();
    if v.is_empty() {
        anyhow::bail!("Nenhum .parquet em {:?}", dir);
    }
    Ok(v)
}

async fn ingest_one(
    data_root: &Path,
    entity: &'static str,
    opts: RunOptions,
) -> Result<u64> {
    let staging_base = staging_parquet_dir(data_root);
    let batch_seg = format!("batch_id={}", opts.batch_id);
    let src_dir = staging_base.join(entity).join(&batch_seg);

    let paths = list_parquet_files(&src_dir)?;
    let mut all_batches = Vec::new();
    for p in paths {
        let mut bs = collect_parquet_batches(&p)?;
        all_batches.append(&mut bs);
    }

    if all_batches.is_empty() {
        anyhow::bail!("Nenhum RecordBatch em {:?}", src_dir);
    }

    let rows: u64 = all_batches.iter().map(|b| b.num_rows() as u64).sum();

    let save_mode = if opts.incremental {
        SaveMode::Append
    } else {
        SaveMode::Overwrite
    };

    let delta_path = bronze_dir(data_root).join(entity);
    if !opts.incremental && delta_path.exists() {
        tokio::fs::remove_dir_all(&delta_path)
            .await
            .with_context(|| format!("remove {:?}", delta_path))?;
    }
    tokio::fs::create_dir_all(&delta_path)
        .await
        .with_context(|| format!("create {:?}", delta_path))?;

    let url = dir_to_delta_url(&delta_path)?;
    let table = DeltaTable::try_from_url(url).await?;
    let wp = writer_props_zstd()?;

    let mut write = table
        .write(all_batches)
        .with_save_mode(save_mode)
        .with_writer_properties(wp);

    if let Some(pc) = partition_cols_for(entity) {
        write = write.with_partition_columns(pc);
    }

    write.await.with_context(|| format!("delta write {}", entity))?;

    info!(
        entity = entity,
        incremental = opts.incremental,
        batch_id = opts.batch_id,
        rows,
        "Bronze Delta gravado"
    );
    Ok(rows)
}

async fn move_staging_batch_to_processed(data_root: &Path, batch_id: i64) -> Result<()> {
    let from_root = staging_parquet_dir(data_root);
    let to_root = staging_processed_dir(data_root);
    let seg = format!("batch_id={batch_id}");
    for name in ENTITIES {
        let from = from_root.join(name).join(&seg);
        if !from.exists() {
            continue;
        }
        let to = to_root.join(name).join(&seg);
        if let Some(parent) = to.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        if to.exists() {
            tokio::fs::remove_dir_all(&to).await?;
        }
        tokio::fs::rename(&from, &to)
            .await
            .with_context(|| format!("rename staging {:?} -> {:?}", from, to))?;
    }
    Ok(())
}

pub async fn run_bronze(
    data_root: &Path,
    opts: RunOptions,
    par: ParallelismConfig,
) -> Result<u64> {
    let base = bronze_dir(data_root);
    tokio::fs::create_dir_all(&base).await?;

    let total: u64 = if par.bronze_parallel_entities {
        let mut futs = Vec::new();
        for name in ENTITIES {
            futs.push(ingest_one(data_root, name, opts));
        }
        let rs = try_join_all(futs).await?;
        rs.iter().sum()
    } else {
        let mut s = 0u64;
        for name in ENTITIES {
            s += ingest_one(data_root, name, opts).await?;
        }
        s
    };

    move_staging_batch_to_processed(data_root, opts.batch_id).await?;
    Ok(total)
}
