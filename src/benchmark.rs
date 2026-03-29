//! Execução de benchmarks: limpa dados, gera sintéticos (Python), Bronze/Silver/Gold com métricas.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use serde::Serialize;
use tokio::fs;

use crate::bronze;
use crate::delta_maintenance;
use crate::gold;
use crate::metrics::{measure_async_phase, measure_child_phase, PhaseMetrics};
use crate::options::{ParallelismConfig, RunOptions};
use crate::paths::{bronze_dir, gold_dir, parquet_dir, silver_dir, staging_parquet_dir};
use crate::silver;

const PY_SCRIPT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/python/generate_synthetic_data.py");
const SAMPLE_MS: u64 = 100;

#[derive(Clone, Copy, Debug, Default, Serialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkSuite {
    Sequential,
    Parallel,
    #[default]
    Both,
}

#[derive(Debug, Serialize)]
pub struct ScaleRun {
    pub scale: u8,
    pub suite: String,
    pub generate: PhaseMetrics,
    pub bronze: PhaseMetrics,
    pub silver: PhaseMetrics,
    pub gold: PhaseMetrics,
}

#[derive(Debug, Serialize)]
pub struct BenchmarkReport {
    pub scale_min: u8,
    pub scale_max: u8,
    pub data_root: String,
    pub runs: Vec<ScaleRun>,
}

fn python_cmd() -> String {
    std::env::var("PYTHON").unwrap_or_else(|_| "python".to_string())
}

/// Remove parquet, json e delta (bronze/silver/gold) sob `data_root`.
pub async fn wipe_data_root(data_root: &Path) -> Result<()> {
    for rel in [
        "parquet",
        "json",
        "staging",
        "delta/bronze",
        "delta/silver",
        "delta/gold",
    ] {
        let p = data_root.join(rel);
        if p.exists() {
            fs::remove_dir_all(&p)
                .await
                .with_context(|| format!("remove_dir_all {:?}", p))?;
        }
    }
    fs::create_dir_all(parquet_dir(data_root)).await?;
    fs::create_dir_all(data_root.join("json")).await?;
    fs::create_dir_all(data_root.join("staging").join("parquet")).await?;
    fs::create_dir_all(data_root.join("staging").join("processed")).await?;
    fs::create_dir_all(data_root.join("staging").join("archive")).await?;
    fs::create_dir_all(bronze_dir(data_root)).await?;
    fs::create_dir_all(silver_dir(data_root)).await?;
    fs::create_dir_all(gold_dir(data_root)).await?;
    Ok(())
}

fn run_generate(data_root: &Path, scale: u8, batch_id: i64) -> Result<PhaseMetrics> {
    let exe = python_cmd();
    let mut cmd = std::process::Command::new(&exe);
    cmd.arg(PY_SCRIPT)
        .arg("--out")
        .arg(data_root)
        .arg("--scale")
        .arg(scale.to_string())
        .arg("--batch-id")
        .arg(batch_id.to_string());
    let interval = Duration::from_millis(SAMPLE_MS);
    let (m, status) = measure_child_phase(interval, cmd).context("spawn Python generate")?;
    if !status.success() {
        anyhow::bail!("Python terminou com status {:?}", status.code());
    }
    Ok(m)
}

async fn run_bronze_m(
    data_root: &Path,
    opts: RunOptions,
    par: ParallelismConfig,
) -> Result<PhaseMetrics> {
    let root = data_root.to_path_buf();
    let interval = Duration::from_millis(SAMPLE_MS);
    let (m, r) = measure_async_phase(interval, async move {
        bronze::run_bronze(&root, opts, par).await
    })
    .await;
    r?;
    Ok(m)
}

async fn run_silver_m(
    data_root: &Path,
    opts: RunOptions,
    par: ParallelismConfig,
) -> Result<PhaseMetrics> {
    let root = data_root.to_path_buf();
    let interval = Duration::from_millis(SAMPLE_MS);
    let (m, r) = measure_async_phase(interval, async move {
        silver::run_silver(&root, opts, par).await
    })
    .await;
    r?;
    Ok(m)
}

async fn run_gold_m(
    data_root: &Path,
    opts: RunOptions,
    par: ParallelismConfig,
) -> Result<PhaseMetrics> {
    let root = data_root.to_path_buf();
    let interval = Duration::from_millis(SAMPLE_MS);
    let (m, r) = measure_async_phase(interval, async move {
        gold::run_gold(&root, opts, par).await
    })
    .await;
    r?;
    Ok(m)
}

async fn one_scale(
    data_root: &Path,
    scale: u8,
    suite_name: &str,
    par: ParallelismConfig,
) -> Result<ScaleRun> {
    wipe_data_root(data_root).await?;
    let opts = RunOptions {
        incremental: false,
        batch_id: 1,
    };
    opts.validate()?;

    let gen = run_generate(data_root, scale, 1)?;
    let bronze_m = run_bronze_m(data_root, opts, par).await?;
    let silver_m = run_silver_m(data_root, opts, par).await?;
    let gold_m = run_gold_m(data_root, opts, par).await?;

    Ok(ScaleRun {
        scale,
        suite: suite_name.to_string(),
        generate: gen,
        bronze: bronze_m,
        silver: silver_m,
        gold: gold_m,
    })
}

pub async fn run_benchmark(
    data_root: PathBuf,
    scale_min: u8,
    scale_max: u8,
    suite: BenchmarkSuite,
    output: Option<PathBuf>,
) -> Result<()> {
    if scale_min < 1 || scale_max < scale_min || scale_max > 10 {
        anyhow::bail!("scale_min deve ser >=1, scale_max entre scale_min e 10");
    }
    fs::create_dir_all(&data_root).await?;

    let mut runs = Vec::new();
    let suites: Vec<(&str, ParallelismConfig)> = match suite {
        BenchmarkSuite::Sequential => vec![("sequential", ParallelismConfig::sequential())],
        BenchmarkSuite::Parallel => vec![("parallel", ParallelismConfig::max_parallel())],
        BenchmarkSuite::Both => vec![
            ("sequential", ParallelismConfig::sequential()),
            ("parallel", ParallelismConfig::max_parallel()),
        ],
    };

    for s in scale_min..=scale_max {
        for (name, par) in &suites {
            tracing::info!(scale = s, suite = name, "benchmark iteracao");
            let run = one_scale(&data_root, s, name, *par).await?;
            runs.push(run);
        }
    }

    let report = BenchmarkReport {
        scale_min,
        scale_max,
        data_root: data_root.display().to_string(),
        runs,
    };

    let json = serde_json::to_string_pretty(&report)?;
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let out_path = output.unwrap_or_else(|| {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("benchmarks").join(format!(
            "benchmark_{}_{}_{}.json",
            scale_min, scale_max, ts
        ))
    });
    if let Some(parent) = out_path.parent() {
        fs::create_dir_all(parent).await?;
    }
    fs::write(&out_path, json.as_bytes())
        .await
        .with_context(|| format!("write {:?}", out_path))?;
    tracing::info!(path = %out_path.display(), "benchmark concluido");
    Ok(())
}

fn copy_archive_to_staging(data_root: &Path, batch_id: i64) -> anyhow::Result<()> {
    use std::fs;
    use walkdir::WalkDir;

    let src = data_root
        .join("staging")
        .join("archive")
        .join(format!("batch_id={batch_id}"));
    if !src.is_dir() {
        anyhow::bail!("Arquivo nao encontrado (rode json_to_parquet_staging): {:?}", src);
    }
    let dst = staging_parquet_dir(data_root);
    if dst.exists() {
        fs::remove_dir_all(&dst)?;
    }
    fs::create_dir_all(&dst)?;
    for e in WalkDir::new(&src).min_depth(1) {
        let e = e?;
        let p = e.path();
        let rel = p.strip_prefix(&src)?;
        let target = dst.join(rel);
        if p.is_dir() {
            fs::create_dir_all(&target)?;
        } else {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(p, target)?;
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct YearCsvRow {
    day: u32,
    layer: &'static str,
    seconds: f64,
    cpu_peak_pct: f32,
    mem_kb: f64,
    disk_read_kb: f64,
    disk_write_kb: f64,
    rows: u64,
    batch_id: i64,
}

fn metrics_to_csv_row(
    day: u32,
    layer: &'static str,
    m: &PhaseMetrics,
    rows: u64,
    batch_id: i64,
) -> YearCsvRow {
    YearCsvRow {
        day,
        layer,
        seconds: m.duration_ms as f64 / 1000.0,
        cpu_peak_pct: m.peak_cpu_percent,
        mem_kb: m.peak_memory_bytes as f64 / 1024.0,
        disk_read_kb: m.disk_read_bytes as f64 / 1024.0,
        disk_write_kb: m.disk_write_bytes as f64 / 1024.0,
        rows,
        batch_id,
    }
}

pub async fn run_benchmark_year(
    data_root: PathBuf,
    day_min: u32,
    day_max: u32,
    output_csv: Option<PathBuf>,
    par: ParallelismConfig,
) -> anyhow::Result<()> {
    if day_min < 1 || day_max < day_min || day_max > 365 {
        anyhow::bail!("day_min>=1, day_max<=365, day_max>=day_min");
    }
    fs::create_dir_all(&data_root).await?;

    let out_path = output_csv.unwrap_or_else(|| {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("benchmarks").join("year_benchmark.csv")
    });
    if let Some(parent) = out_path.parent() {
        fs::create_dir_all(parent).await?;
    }

    let mut wtr = csv::Writer::from_path(&out_path)?;
    wtr.write_record([
        "day",
        "layer",
        "seconds",
        "cpu_peak_pct",
        "mem_kb",
        "disk_read_kb",
        "disk_write_kb",
        "rows",
        "batch_id",
    ])?;

    let interval = Duration::from_millis(SAMPLE_MS);

    for day in day_min..=day_max {
        let batch_id = day as i64;
        tracing::info!(day, batch_id, "benchmark-year iteracao");
        tokio::task::spawn_blocking({
            let dr = data_root.clone();
            move || copy_archive_to_staging(&dr, batch_id)
        })
        .await??;

        let opts = RunOptions {
            incremental: true,
            batch_id,
        };
        opts.validate()?;

        let root_b = data_root.clone();
        let (m_b, rb) = measure_async_phase(interval, async move {
            bronze::run_bronze(&root_b, opts, par).await
        })
        .await;
        let rows_b = rb?;
        wtr.serialize(metrics_to_csv_row(day, "bronze", &m_b, rows_b, batch_id))?;

        let root_s = data_root.clone();
        let (m_s, rs) = measure_async_phase(interval, async move {
            silver::run_silver(&root_s, opts, par).await
        })
        .await;
        let rows_s = rs?;
        wtr.serialize(metrics_to_csv_row(day, "silver", &m_s, rows_s, batch_id))?;

        let root_g = data_root.clone();
        let (m_g, rg) = measure_async_phase(interval, async move {
            gold::run_gold(&root_g, opts, par).await
        })
        .await;
        let rows_g = rg?;
        wtr.serialize(metrics_to_csv_row(day, "gold", &m_g, rows_g, batch_id))?;

        delta_maintenance::run_maintenance(&data_root).await?;
    }

    wtr.flush()?;
    tracing::info!(path = %out_path.display(), "benchmark-year CSV concluido");
    Ok(())
}
