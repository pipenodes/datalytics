mod benchmark;
mod bronze;
mod delta_maintenance;
mod gold;
mod metrics;
mod options;
mod paths;
mod silver;

use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use crate::benchmark::BenchmarkSuite;
use crate::options::{BatchIdArg, ParallelismConfig, RunOptions};

#[derive(Parser)]
#[command(name = "datalytics-pipeline")]
#[command(about = "Bronze/Silver/Gold Delta Lake (local) para MVP Datalytics")]
struct Cli {
    /// Diretorio raiz dos dados (default: ./data). Também lê env DATALYTICS_DATA.
    #[arg(long, global = true)]
    data: Option<PathBuf>,

    /// Recria tabelas Delta (overwrite). Default: modo incremental (append).
    #[arg(long, global = true, default_value_t = false)]
    full_refresh: bool,

    /// Lote: 0 = full inicial; 1..365 = dia incremental; `all` = todos os lotes com Parquet pendente em staging/parquet (ordem crescente).
    #[arg(long, global = true, default_value = "0", value_name = "ID_OR_ALL", value_parser = clap::value_parser!(BatchIdArg))]
    batch_id: BatchIdArg,

    /// Pipeline interno sequencial (Bronze/Silver/Gold sem paralelismo entre entidades/tabelas).
    #[arg(long, global = true, default_value_t = false)]
    sequential: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Parquet -> Delta Bronze (5 tabelas em paralelo)
    Bronze,
    /// Joins a partir do Bronze
    Silver,
    /// Datamarts a partir do Bronze
    Gold,
    /// Bronze, depois Silver, depois Gold
    All,
    /// Benchmark: scale_min..=scale_max (1..=10), gera dados limpos por escala; suite sequencial e/ou paralela
    Benchmark {
        #[arg(long, default_value_t = 1)]
        scale_min: u8,
        #[arg(long, default_value_t = 10)]
        scale_max: u8,
        #[arg(long, value_enum, default_value_t = BenchmarkSuite::Both)]
        suite: BenchmarkSuite,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Benchmark anual: dias day_min..=day_max (restaura staging/archive -> parquet, mede B/S/G, CSV)
    BenchmarkYear {
        #[arg(long, default_value_t = 1)]
        day_min: u32,
        #[arg(long, default_value_t = 365)]
        day_max: u32,
        #[arg(long)]
        output_csv: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("info".parse()?))
        .init();

    let cli = Cli::parse();
    let data_root = cli
        .data
        .clone()
        .or_else(|| std::env::var("DATALYTICS_DATA").ok().map(PathBuf::from))
        .unwrap_or_else(paths::workspace_data_root);

    if matches!(cli.batch_id, BatchIdArg::All) && cli.full_refresh {
        anyhow::bail!(
            "--batch-id all nao pode ser usado com --full-refresh; use um unico ID numerico"
        );
    }

    let par = if cli.sequential {
        ParallelismConfig::sequential()
    } else {
        ParallelismConfig::default()
    };

    match &cli.command {
        Command::Benchmark {
            scale_min,
            scale_max,
            suite,
            output,
        } => {
            if matches!(cli.batch_id, BatchIdArg::All) {
                anyhow::bail!("--batch-id all nao se aplica ao subcomando benchmark");
            }
            benchmark::run_benchmark(
                data_root.clone(),
                *scale_min,
                *scale_max,
                *suite,
                output.clone(),
            )
            .await?;
        }
        Command::BenchmarkYear {
            day_min,
            day_max,
            output_csv,
        } => {
            if matches!(cli.batch_id, BatchIdArg::All) {
                anyhow::bail!("--batch-id all nao se aplica ao subcomando benchmark-year");
            }
            benchmark::run_benchmark_year(
                data_root.clone(),
                *day_min,
                *day_max,
                output_csv.clone(),
                par,
            )
            .await?;
        }
        Command::Bronze | Command::Silver | Command::Gold | Command::All => {
            let batch_ids: Vec<i64> = match &cli.batch_id {
                BatchIdArg::Single(n) => vec![*n],
                BatchIdArg::All => paths::discover_staging_batch_ids(&data_root)?,
            };
            tracing::info!(count = batch_ids.len(), ?batch_ids, "batch-ids a processar");

            for batch_id in batch_ids {
                let opts = RunOptions {
                    incremental: !cli.full_refresh,
                    batch_id,
                };
                opts.validate()?;

                match &cli.command {
                    Command::Bronze => {
                        let _ = bronze::run_bronze(&data_root, opts, par).await?;
                    }
                    Command::Silver => {
                        let _ = silver::run_silver(&data_root, opts, par).await?;
                    }
                    Command::Gold => {
                        let _ = gold::run_gold(&data_root, opts, par).await?;
                    }
                    Command::All => {
                        let _ = bronze::run_bronze(&data_root, opts, par).await?;
                        let _ = silver::run_silver(&data_root, opts, par).await?;
                        let _ = gold::run_gold(&data_root, opts, par).await?;
                        crate::delta_maintenance::run_maintenance(&data_root).await?;
                    }
                    _ => unreachable!(),
                }
            }
        }
    }

    Ok(())
}
