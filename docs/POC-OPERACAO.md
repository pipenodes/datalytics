# Guia de operação — POC Datalytics (Delta Lake local)

Este documento descreve como instalar, gerar dados sintéticos, materializar as camadas Bronze / Silver / Gold e executar cargas incrementais. Público-alvo: desenvolvedores e operadores do ambiente de desenvolvimento.

**Fluxo atual (JSON → Parquet staging → Delta particionado, benchmark anual):** ver [README.md](../README.md) na raiz do crate `datalytics/`.

## 1. Visão geral

| Componente | Função |
|------------|--------|
| **Python** | Gera Parquet + NDJSON (entidades de negócio, coluna `batch_id`, volumes escaláveis). |
| **Rust (`datalytics_pipeline`)** | Lê Parquet Bronze, escreve tabelas Delta no disco; Silver (joins) e Gold (datamarts) via DataFusion. |
| **Armazenamento** | Apenas sistema de ficheiros local (`file://`), pasta `data/` sob o diretório configurado. |

Arquitetura em medalhão:

```
Parquet/JSON (Python) → Bronze (5 tabelas Delta) → Silver (2 tabelas) → Gold (2 datamarts)
```

Especificação funcional: [`../../docs/spec/RF-DATALYTICS-FUNCIONAL.md`](../../docs/spec/RF-DATALYTICS-FUNCIONAL.md).

## 2. Pré-requisitos

- **Rust**: toolchain stable recente (compatível com `deltalake` 0.31).
- **Python**: 3.11 ou superior.
- **SO**: Windows, Linux ou macOS (caminhos nos exemplos usam PowerShell; em bash, adapte `cd` e variáveis).

### Instalação única

```powershell
# Na raiz do crate datalytics
cd datalytics\python
pip install -r requirements.txt

cd ..
cargo build --release
```

## 3. Estrutura de dados após execução

Assume `--data` apontando para `datalytics\data` (ou `./data` com o processo iniciado em `datalytics/`).

```
data/
  parquet/                    # entrada para o Rust (Bronze)
    compradores.parquet
    vendedores.parquet
    produtos.parquet
    estoque.parquet
    vendas.parquet
  json/                         # NDJSON particionado (auditoria / outros usos)
    <entidade>/part-*.jsonl
  delta/
    bronze/                     # 5 tabelas Delta
      compradores/
      vendedores/
      produtos/
      estoque/
      vendas/
    silver/
      produtos_estoque/
      produtos_venda/
    gold/
      produtos_mais_vendidos_com_10pct_em_estoque/
      produto_menos_vendidos_ocupando_10pct_do_estoque/
```

Cada tabela Delta contém `_delta_log/` e ficheiros Parquet geridos pelo protocolo Delta.

## 4. Variáveis e parâmetros globais

| Mecanismo | Descrição |
|-----------|-----------|
| `DATALYTICS_DATA` | Caminho absoluto ou relativo para a pasta que contém `parquet/` e `delta/`. Alternativa ao `--data` do CLI Rust. |
| `--data <pasta>` | Opção do binário Rust (recomendado em scripts). |

## 5. Fluxo A — Primeira carga (full refresh)

Gera dados com volumes base (scale = 1) e recria todas as tabelas Delta.

```powershell
cd datalytics\python
python generate_synthetic_data.py --out ..\data --scale 1 --batch-id 1

cd ..
cargo run --release -- --data (Resolve-Path .\data) all
```

Subcomandos em alternativa ao `all`:

- `bronze` — só ingestão Parquet → Delta Bronze
- `silver` — só Silver (requer Bronze já carregado)
- `gold` — só Gold (requer Bronze)

**Modo full:** o Rust remove diretórios das tabelas Delta antes de gravar (`Overwrite`).

## 6. Fluxo B — Carga “quintuplicada” (volumes × 5)

Mesmo procedimento, com `--scale 5`. Volumes aproximados: 5M compradores, 100k vendedores, 500k produtos, 5M linhas de estoque, 5M vendas.

```powershell
cd datalytics\python
python generate_synthetic_data.py --out ..\data --scale 5 --batch-id 1

cd ..
cargo run --release -- --data (Resolve-Path .\data) all
```

Atalho PowerShell (default scale = 5):

```powershell
cd datalytics\python
.\generate_scaled.ps1 -Scale 5 -BatchId 1
```

**Tempo e disco:** cargas grandes podem demorar vários minutos e ocupar gigabytes; execute em máquina com RAM e disco suficientes.

## 7. Fluxo C — Carga incremental (novo lote)

1. Gere um **novo** Parquet com outro `--batch-id` (os IDs de negócio são deslocados automaticamente para não colidir com lotes anteriores).

```powershell
cd datalytics\python
python generate_synthetic_data.py --out ..\data --scale 5 --batch-id 2
```

2. Execute o pipeline em modo incremental com o **mesmo** `batch_id`:

```powershell
cd ..
cargo run --release -- --data (Resolve-Path .\data) --incremental --batch-id 2 all
```

Comportamento:

- **Bronze / Silver / Gold:** novos commits Delta com `Append` (não apaga histórico anterior).
- **Silver:** apenas linhas do lote indicado (`WHERE batch_id = …`).
- **Gold:** métricas apenas sobre `vendas`/`estoque` desse lote; coluna `batch_id` no resultado igual ao lote. Em modo full, o Gold usa `batch_id = -1` para indicar snapshot global.

## 8. Referência — CLI Python (`generate_synthetic_data.py`)

| Opção | Default | Descrição |
|-------|---------|-----------|
| `--out` | `../data` rel. ao script | Raiz onde são criados `parquet/` e `json/`. |
| `--scale` | `1` | Multiplicador dos volumes base. |
| `--batch-id` | `1` | Identificador do lote (≥ 1). |
| `--seed` | `42` | Semente do gerador pseudoaleatório. |

## 9. Referência — CLI Rust (`datalytics_pipeline`)

| Opção | Default | Descrição |
|-------|---------|-----------|
| `--data` | `./data` (cwd) ou `DATALYTICS_DATA` | Pasta raiz dos dados. |
| `--incremental` | `false` | Ativa append e filtros por lote no Silver/Gold. |
| `--batch-id` | `1` | Deve coincidir com o lote gerado no Python quando `--incremental` está ativo. |

Subcomandos: `bronze`, `silver`, `gold`, `all`.

Exemplo com variável de ambiente (PowerShell):

```powershell
$env:DATALYTICS_DATA = "D:\projeto\datalytics\data"
cd datalytics
cargo run --release -- gold
```

## 10. Regras de consistência

- O **mesmo** `batch_id` deve ser usado no Python e no Rust numa carga incremental.
- Tabelas Delta criadas **antes** da introdução da coluna `batch_id` não são compatíveis com o novo Parquet: faça um **full refresh** após regenerar dados com o script atual, ou remova manualmente `data/delta` antes de uma nova carga completa.
- Em modo **full**, o Silver junta todos os lotes presentes no Bronze (join por `produto_id` e `batch_id`).

## 11. Problemas frequentes

| Sintoma | Causa provável | Ação |
|---------|----------------|------|
| Erro de schema ao dar append no Bronze | Parquet sem `batch_id` ou tipo diferente | Regenerar Parquet com o script atual; ou full refresh. |
| Silver/Gold vazios em incremental | `batch_id` do Rust ≠ do Python | Alinhar `--batch-id`. |
| `Parquet ausente` | Caminho `--data` incorreto | Verificar `data/parquet/*.parquet` e `--data`. |
| Falha `canonicalize` no Windows | Pasta inexistente | Criar `data` ou passar caminho válido. |

## 12. Limitações da POC

- Sem object storage (S3, ADLS, GCS); extensão futura exige `storage_options` no cliente Delta.
- Sem agendador nem orquestrador; execução manual ou CI/CD à sua cargo.
- Testes de carga e SLAs não fazem parte deste escopo.

## 13. Verificação rápida pós-execução

- Existência de `data/delta/bronze/*/ _delta_log/`.
- Contagem de versões no log Delta (ficheiros em `_delta_log/`) aumenta em execuções incrementais.
- Consulta externa: Spark, Polars ou `delta-rs`/Python podem abrir as mesmas pastas `file://` para leitura.

---

Para um resumo curto, ver também [`../README.md`](../README.md).
