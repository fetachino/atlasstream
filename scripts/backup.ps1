param(
    [string]$DatabaseUrl = $env:ATLAS_DATABASE_URL,
    [string]$OutDir = "backups",
    [int]$RetentionDays = 7
)
$ErrorActionPreference = "Stop"
if (-not $DatabaseUrl) { throw "Set ATLAS_DATABASE_URL or pass -DatabaseUrl" }
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
$dump = Join-Path $OutDir "atlasstream-$stamp.dump"
& pg_dump --dbname $DatabaseUrl --format=custom --file $dump
if ($LASTEXITCODE -ne 0) { throw "pg_dump failed with exit code $LASTEXITCODE" }
$cutoff = (Get-Date).AddDays(-$RetentionDays)
Get-ChildItem $OutDir -Filter "*.dump" | Where-Object { $_.LastWriteTime -lt $cutoff } | Remove-Item
Write-Output $dump
