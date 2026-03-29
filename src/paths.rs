use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use url::Url;

/// Raiz dos dados: env `DATALYTICS_DATA` ou `./data` relativo ao processo atual.
pub fn workspace_data_root() -> PathBuf {
    std::env::var("DATALYTICS_DATA")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::current_dir().expect("cwd").join("data"))
}

pub fn parquet_dir(root: &Path) -> PathBuf {
    root.join("parquet")
}

pub fn staging_parquet_dir(root: &Path) -> PathBuf {
    root.join("staging").join("parquet")
}

/// Lista `batch_id` presentes em `staging/parquet/compradores/batch_id=*` (Parquet ainda não processado).
pub fn discover_staging_batch_ids(data_root: &Path) -> anyhow::Result<Vec<i64>> {
    let base = staging_parquet_dir(data_root).join("compradores");
    if !base.is_dir() {
        anyhow::bail!(
            "Pasta ausente ou nao e diretorio: {:?}. Gere Parquet com json_to_parquet_staging.py.",
            base
        );
    }
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(&base).map_err(|e| anyhow::anyhow!("read_dir {:?}: {}", base, e))? {
        let entry = entry.map_err(|e| anyhow::anyhow!("{}", e))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(rest) = name.strip_prefix("batch_id=") {
            if let Ok(n) = rest.parse::<i64>() {
                ids.push(n);
            }
        }
    }
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        anyhow::bail!(
            "Nenhum batch_id encontrado em {:?}. Converta NDJSON para Parquet (staging) antes.",
            base
        );
    }
    Ok(ids)
}

pub fn staging_processed_dir(root: &Path) -> PathBuf {
    root.join("staging").join("processed")
}

pub fn bronze_dir(root: &Path) -> PathBuf {
    root.join("delta").join("bronze")
}

pub fn silver_dir(root: &Path) -> PathBuf {
    root.join("delta").join("silver")
}

pub fn gold_dir(root: &Path) -> PathBuf {
    root.join("delta").join("gold")
}

/// Converte diretorio absoluto em URL `file://` para Delta / object_store.
pub fn dir_to_delta_url(dir: &Path) -> Result<Url> {
    let abs = dir
        .canonicalize()
        .with_context(|| format!("canonicalize {:?}", dir))?;
    Url::from_directory_path(&abs).map_err(|()| anyhow::anyhow!("URL invalida para {:?}", abs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_url_starts_with_file() {
        let tmp = std::env::temp_dir().join("datalytics_path_test");
        std::fs::create_dir_all(&tmp).unwrap();
        let u = dir_to_delta_url(&tmp).unwrap();
        assert!(u.as_str().starts_with("file:"));
    }
}
