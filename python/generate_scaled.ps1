# Exemplo: gerar dados com volumes multiplicados (default scale=5) e batch_id configuravel.
param(
    [int]$Scale = 5,
    [int]$BatchId = 1,
    [string]$Out = ""
)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
if ($Out -eq "") {
    $Out = Join-Path $root "data"
}
python (Join-Path $PSScriptRoot "generate_synthetic_data.py") --out $Out --scale $Scale --batch-id $BatchId
