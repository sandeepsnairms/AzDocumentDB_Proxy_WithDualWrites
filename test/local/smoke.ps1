<#
.SYNOPSIS
Smoke-tests the local proxy stack end-to-end using mongosh from a throwaway container.

Exercises the four write shapes the proxy tees into the mirror path:
  insertOne, insertMany, updateOne (upsert), deleteOne
plus a read to prove the primary responded to the client.

Then reads the secondary directly and asserts every write eventually shows up there
(via the blob-log → worker apply path).

.PARAMETER Wait
Seconds to poll the secondary for convergence. Default 30.

.PARAMETER Database
Database name to exercise. Default 'smoke'.

.PARAMETER Collection
Collection name. Default 'items'.

.EXAMPLE
  ./smoke.ps1
  ./smoke.ps1 -Wait 60 -Database bench -Collection widgets
#>

[CmdletBinding()]
param(
  [int]$Wait = 30,
  [string]$Database = 'smoke',
  [string]$Collection = 'items'
)

$ErrorActionPreference = 'Stop'

$runId = [Guid]::NewGuid().ToString('N').Substring(0, 8)
$proxyUri     = 'mongodb://host.docker.internal:27017/?directConnection=true'
$secondaryUri = 'mongodb://host.docker.internal:27019/?directConnection=true'

Write-Host "Smoke run id=$runId  db=$Database coll=$Collection" -ForegroundColor Cyan

function Invoke-Mongosh {
  param([string]$Uri, [string]$Script)
  $out = docker run --rm --add-host=host.docker.internal:host-gateway mongo:7 `
    mongosh --quiet $Uri --eval $Script 2>&1
  if ($LASTEXITCODE -ne 0) {
    Write-Host $out -ForegroundColor Red
    throw "mongosh failed against $Uri"
  }
  return $out
}

# --------- WRITE via proxy ---------
Write-Host ""
Write-Host "[1/3] Writing through PROXY (127.0.0.1:27017) ..." -ForegroundColor Cyan

$writeScript = @"
var db = db.getSiblingDB('$Database');
db.$Collection.insertOne({ _id: 'ins1-$runId', k: 'insertOne', run: '$runId' });
db.$Collection.insertMany([
  { _id: 'ins2-$runId', k: 'insertMany[0]', run: '$runId' },
  { _id: 'ins3-$runId', k: 'insertMany[1]', run: '$runId' }
]);
db.$Collection.updateOne(
  { _id: 'upd1-$runId' },
  { `$set: { k: 'updateOne', run: '$runId' } },
  { upsert: true }
);
db.$Collection.insertOne({ _id: 'del1-$runId', k: 'toBeDeleted', run: '$runId' });
db.$Collection.deleteOne({ _id: 'del1-$runId' });
var found = db.$Collection.find({ run: '$runId' }).toArray();
print('PROXY_WRITE_COUNT=' + found.length);
"@

$writeOut = Invoke-Mongosh -Uri $proxyUri -Script $writeScript
Write-Host $writeOut
if ($writeOut -notmatch 'PROXY_WRITE_COUNT=4') {
  throw "Expected 4 live docs on primary via proxy (3 inserts + 1 upsert); saw: $writeOut"
}
Write-Host "  ✓ Proxy accepted writes; primary read-back == 4 docs" -ForegroundColor Green

# --------- CONVERGENCE poll on SECONDARY ---------
Write-Host ""
Write-Host "[2/3] Waiting up to ${Wait}s for SECONDARY (127.0.0.1:27019) to converge ..." -ForegroundColor Cyan

$deadline = (Get-Date).AddSeconds($Wait)
$expectedIds = @("ins1-$runId", "ins2-$runId", "ins3-$runId", "upd1-$runId")
$forbiddenId = "del1-$runId"

$lastCount = -1
$converged = $false
while ((Get-Date) -lt $deadline) {
  $probe = Invoke-Mongosh -Uri $secondaryUri -Script @"
var db = db.getSiblingDB('$Database');
var docs = db.$Collection.find({ run: '$runId' }).toArray();
print('SECONDARY_COUNT=' + docs.length);
print('IDS=' + docs.map(d => d._id).sort().join(','));
"@
  $count = ($probe -split "`n" | Where-Object { $_ -match 'SECONDARY_COUNT=(\d+)' } | ForEach-Object { [int]($Matches[1]) }) | Select-Object -First 1
  if ($count -ne $lastCount) {
    Write-Host "  secondary count=$count" -ForegroundColor DarkGray
    $lastCount = $count
  }
  if ($count -ge 4) {
    $ids = ($probe -split "`n" | Where-Object { $_ -match 'IDS=(.*)' } | ForEach-Object { $Matches[1] }) | Select-Object -First 1
    $seen = $ids -split ',' | Where-Object { $_ }
    $missing = $expectedIds | Where-Object { $_ -notin $seen }
    $stale = if ($seen -contains $forbiddenId) { @($forbiddenId) } else { @() }
    if ($missing.Count -eq 0 -and $stale.Count -eq 0) {
      $converged = $true
      break
    }
    if ($missing.Count -gt 0) { Write-Host "  still missing: $($missing -join ', ')" -ForegroundColor Yellow }
    if ($stale.Count   -gt 0) { Write-Host "  unexpected present: $($stale -join ', ')" -ForegroundColor Yellow }
  }
  Start-Sleep -Milliseconds 500
}

if (-not $converged) {
  Write-Host ""
  Write-Host "SECONDARY did not converge within ${Wait}s." -ForegroundColor Red
  Write-Host "Worker log (tail):" -ForegroundColor Red
  Get-Content (Join-Path $env:TEMP 'dwp-worker.log') -Tail 40 -ErrorAction SilentlyContinue
  throw "Convergence check failed."
}

Write-Host "  ✓ Secondary converged: 4 expected docs present, deleted doc absent" -ForegroundColor Green

# --------- Summary ---------
Write-Host ""
Write-Host "[3/3] Result" -ForegroundColor Cyan
Write-Host "  runId       : $runId" -ForegroundColor Green
Write-Host "  db.coll     : $Database.$Collection"
Write-Host "  proxy writes: 3 inserts + 1 upsert + 1 delete → 4 net docs"
Write-Host "  primary     : 4 docs (read-through-proxy check)"
Write-Host "  secondary   : 4 docs (blob-log drain converged)"
Write-Host ""
Write-Host "PROXY + WORKER + AZURITE pipeline is working end-to-end." -ForegroundColor Green
