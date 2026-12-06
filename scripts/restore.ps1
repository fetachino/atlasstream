param(
    [Parameter(Mandatory = $true)][string]$Backup,
    [string]$DatabaseUrl = $env:ATLAS_DATABASE_URL,
    [switch]$Force
)
$ErrorActionPreference = "Stop"
if (-not $DatabaseUrl) { throw "Set ATLAS_DATABASE_URL or pass -DatabaseUrl" }
if (-not (Test-Path $Backup)) { throw "backup not found: $Backup" }
if (-not $Force) { throw "refusing to overwrite the target without -Force" }
& pg_restore --clean --if-exists --no-owner --dbname $DatabaseUrl $Backup
if ($LASTEXITCODE -ne 0) { throw "pg_restore failed with exit code $LASTEXITCODE" }
Write-Output "restored $Backup"
