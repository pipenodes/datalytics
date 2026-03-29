/// Valor de CLI `--batch-id`: inteiro ou `all` (todos os lotes com Parquet pendente em staging).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchIdArg {
    All,
    Single(i64),
}

impl std::str::FromStr for BatchIdArg {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let t = s.trim();
        if t.eq_ignore_ascii_case("all") {
            return Ok(BatchIdArg::All);
        }
        let n: i64 = t
            .parse()
            .map_err(|_| format!("esperado inteiro ou 'all', recebido: {s:?}"))?;
        Ok(BatchIdArg::Single(n))
    }
}

/// Opções de execução do pipeline (full refresh vs incremental).
#[derive(Clone, Copy, Debug)]
pub struct RunOptions {
    /// Se true: Bronze/Silver/Gold usam `Append` onde aplicável; Silver/Gold filtram por `batch_id`.
    pub incremental: bool,
    /// Lote lógico: 0 = carga full inicial; 1..365 = dia incremental (alinhado ao gerador Python).
    pub batch_id: i64,
}

impl RunOptions {
    pub fn validate(self) -> anyhow::Result<()> {
        if self.batch_id < 0 {
            anyhow::bail!("--batch-id deve ser >= 0");
        }
        Ok(())
    }
}

/// Paralelismo interno do pipeline (benchmarks sequencial vs paralelo).
#[derive(Clone, Copy, Debug)]
pub struct ParallelismConfig {
    /// `true`: as 5 entidades Bronze em paralelo; `false`: sequencial.
    pub bronze_parallel_entities: bool,
    /// `true`: as duas tabelas Silver em paralelo; `false`: sequencial.
    pub silver_parallel_tables: bool,
    /// `true`: os dois datamarts Gold em paralelo; `false`: sequencial.
    pub gold_parallel_datamarts: bool,
}

impl ParallelismConfig {
    pub fn sequential() -> Self {
        Self {
            bronze_parallel_entities: false,
            silver_parallel_tables: false,
            gold_parallel_datamarts: false,
        }
    }

    pub fn max_parallel() -> Self {
        Self {
            bronze_parallel_entities: true,
            silver_parallel_tables: true,
            gold_parallel_datamarts: true,
        }
    }
}

impl Default for ParallelismConfig {
    fn default() -> Self {
        Self::max_parallel()
    }
}
