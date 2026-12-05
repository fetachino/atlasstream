param(
  [Parameter(ValueFromRemainingArguments = $true)]
  [string[]]$LoadgenArgs
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
try {
  $go = Get-Command go -ErrorAction SilentlyContinue
  if (-not $go) {
    $candidate = 'C:\Program Files\Go\bin\go.exe'
    if (Test-Path $candidate) { $go = Get-Item $candidate } else { throw 'Go was not found on PATH.' }
  }
  $url = if ($env:ATLAS_API_URL) { $env:ATLAS_API_URL } else { 'http://localhost:8080' }
  $rate = if ($env:LOAD_RATE) { $env:LOAD_RATE } else { '50' }
  $duration = if ($env:LOAD_DURATION) { $env:LOAD_DURATION } else { '30s' }
  $concurrency = if ($env:LOAD_CONCURRENCY) { $env:LOAD_CONCURRENCY } else { '16' }
  & $go.Source run ./cmd/loadgen -url $url -rate $rate -duration $duration -concurrency $concurrency @LoadgenArgs
  exit $LASTEXITCODE
} finally {
  Pop-Location
}
