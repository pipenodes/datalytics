# Datalytics — Delta Lake (Rust) + geração Python (JSON → Parquet staging → Bronze)

**Especificação:** [docs/spec/RF-DATALYTICS-FUNCIONAL.md](../../docs/spec/RF-DATALYTICS-FUNCIONAL.md)

## Pré-requisitos

- Rust stable
- Python 3.11+ (`pip install -r python/requirements.txt`)

## Fluxo recomendado (incremental por defeito)

1. **Carga full (JSON, scale 10)** — `batch_id=0` em `data/json/full/`
2. **NDJSON → Parquet staging (ZSTD)** + cópia em `data/staging/archive/batch_id=0/`
3. **Pipeline Rust** com `--batch-id 0` (append na primeira criação das tabelas)
4. **365 dias incrementais** (JSON em `data/json/incremental/batch_id=1..365/`), depois `json_to_parquet_staging` por dia (ou script em loop)
5. **`cargo run -- --batch-id <dia> all`** por cada lote
6. Após `all`: **OPTIMIZE** automático em todas as tabelas Delta

### 1) Full JSON + Parquet staging

```powershell
cd python
pip install -r requirements.txt
python generate_full.py --out ..\data
python json_to_parquet_staging.py --data ..\data --batch json/full/batch_id=0
```

### 2) Bronze / Silver / Gold (incremental; omitir `--full-refresh`)

```powershell
cd ..
cargo run --release -- --data (Resolve-Path .\data) --batch-id 0 all
```

- **`--full-refresh`**: overwrite das tabelas Delta (limpa diretório da tabela antes de gravar).
- **`--batch-id`**: `0` = lote full; `1..365` = dia incremental (alinhado ao Python); **`all`** = todos os lotes que ainda têm Parquet pendente em `data/staging/parquet/compradores/batch_id=*` (ordem crescente). Incompatível com `--full-refresh`. Nos subcomandos `benchmark` / `benchmark-year`, use sempre um número.
- **`--sequential`**: desliga paralelismo interno entre entidades/tabelas/datamarts.

Processar **todos** os lotes em staging de uma vez (Bronze → Silver → Gold → OPTIMIZE por lote). O último `all` é o subcomando; o `all` em `--batch-id` é o valor do parâmetro:

```powershell
cargo run --release -- --data (Resolve-Path .\data) --batch-id all all
```

O mesmo vale para `bronze`, `silver` ou `gold` isolados (executa essa etapa para cada `batch_id` descoberto).

### 3) Carga incremental (365 dias)

```powershell
cd python
# Todos os 365 dias (ajuste --full-scale ao da carga full: 1 ou 10)
python generate_incremental_year.py --out ..\data --full-scale 1
# Apenas dias 1 a 5 (teste)
python generate_incremental_year.py --out ..\data --full-scale 1 --day-min 1 --day-max 5
```

Para cada `batch_id` gerado, converter para Parquet e arquivo (loop):

```powershell
python convert_all_incremental_batches.py --data ..\data --day-min 1 --day-max 365
```

### 4) Processar um lote incremental

```powershell
cd ..
cargo run --release -- --data (Resolve-Path .\data) --batch-id 7 all
```

## Layout de pastas

| Caminho | Conteúdo |
|---------|-----------|
| `data/json/full/`, `data/json/incremental/` | NDJSON por entidade e `batch_id` |
| `data/staging/parquet/` | Entrada do Bronze (movido para `processed/` após sucesso) |
| `data/staging/archive/batch_id=X/` | Cópia de segurança para **benchmark-year** |
| `data/delta/bronze|silver|gold/` | Tabelas Delta |

## Benchmark anual (só mede Rust: Bronze, Silver, Gold)

Requer `data/staging/archive/batch_id=<dia>` para cada dia (gerado por `json_to_parquet_staging`).

```powershell
cargo run --release -- --data (Resolve-Path .\data) benchmark-year --day-min 1 --day-max 365 --output-csv benchmarks/year_benchmark.csv
```

Relatório Python (Markdown + PNG):

```powershell
cd python
pip install -r requirements.txt
python ..\benchmarks\report_year.py --csv ..\benchmarks\year_benchmark.csv --out ..\benchmarks
```

## Legado: `generate_synthetic_data.py`

Gera Parquet flat em `data/parquet/` + JSON; inclui colunas de data em estoque/vendas. Para o pipeline novo, use **JSON → `json_to_parquet_staging`** com o mesmo `batch_id`.

## Benchmark antigo por `scale` (1..10)

Pode estar desalinhado com o layout staging; preferir **benchmark-year**.

Variável **`DATALYTICS_DATA`**: raiz de `data/` (opcional).
