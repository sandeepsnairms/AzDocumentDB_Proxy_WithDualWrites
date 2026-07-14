<#
.SYNOPSIS
End-to-end local test of the online migration scenario (docs/online-migration-scenario.md)
using the Docker stack in test/local/docker-compose.yml.

.DESCRIPTION
Maps the four migration phases onto the local containers:

  SOURCE  MongoDB  = primary-mongo   (host 27018)   -- the existing cluster
  TARGET  DocumentDB stand-in = secondary-mongo (host 27019) -- the migration target
  Blob-log transport = Azurite (host 10000)

Phase 1  Apps behind proxy, no dual writes   proxy primary=SOURCE, no worker
Phase 2  Seed the target                     logical copy SOURCE -> TARGET
Phase 3  Flip + reverse-sync                  proxy primary=TARGET, worker applies -> SOURCE
Phase 4  Stop dual writes                     kill worker; new writes land on TARGET only

Proxy + worker run on the host as background dotnet processes (like run.ps1) so each
phase can launch them with a different primary / mirror-target config. Each phase uses
its own blob container so envelopes never leak across phases.

.PARAMETER SkipBuild
Assume proxy + worker are already built.

.PARAMETER KeepUp
Leave docker compose running at the end (skip teardown).

.EXAMPLE
  cd test/local
  pwsh ./migrate-scenario.ps1
#>

[CmdletBinding()]
param(
  [switch]$SkipBuild,
  [switch]$KeepUp
)

$ErrorActionPreference = 'Stop'
$scriptDir  = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot   = Resolve-Path (Join-Path $scriptDir '..\..')
$composeFile = Join-Path $scriptDir 'docker-compose.yml'

$proxyProj  = 'src/AzDocDBProxy_DualWrt/AzDocDBProxy_DualWrt.csproj'
$workerProj = 'src/AzDocDBProxy_DualWrt.Worker/AzDocDBProxy_DualWrt.Worker.csproj'

$rid  = [Guid]::NewGuid().ToString('N').Substring(0, 6)
$db   = 'migdemo'
$coll = 'orders'

# Roles (host ports). SOURCE = existing MongoDB, TARGET = Azure DocumentDB stand-in.
$SOURCE_HOST = '127.0.0.1:27018'
$TARGET_HOST = '127.0.0.1:27019'
$SOURCE_URI_DOCKER = 'mongodb://host.docker.internal:27018/?directConnection=true'
$TARGET_URI_DOCKER = 'mongodb://host.docker.internal:27019/?directConnection=true'
$PROXY_URI_DOCKER  = 'mongodb://host.docker.internal:27017/?directConnection=true'

$azuriteConn = 'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;'

$proxyLog  = Join-Path $env:TEMP "mig-proxy.log"
$workerLog = Join-Path $env:TEMP "mig-worker.log"

$script:proxyProc  = $null
$script:workerProc = $null

# ---------------- helpers ----------------
function Section($n, $t) { Write-Host ""; Write-Host "==== PHASE $n : $t ====" -ForegroundColor Cyan }
function Ok($m)   { Write-Host "  [ok] $m" -ForegroundColor Green }
function Info($m) { Write-Host "  $m" -ForegroundColor DarkGray }

function Wait-Healthy {
  param([string]$Name, [int]$TimeoutSec = 60)
  $deadline = (Get-Date).AddSeconds($TimeoutSec)
  while ((Get-Date) -lt $deadline) {
    $s = docker inspect --format '{{.State.Health.Status}}' $Name 2>$null
    if ($s -eq 'healthy') { Ok "$Name healthy"; return }
    Start-Sleep -Milliseconds 500
  }
  throw "$Name did not reach healthy within $TimeoutSec s"
}

function Wait-Port {
  param([int]$Port, [int]$TimeoutSec = 40)
  $deadline = (Get-Date).AddSeconds($TimeoutSec)
  while ((Get-Date) -lt $deadline) {
    try {
      $c = New-Object System.Net.Sockets.TcpClient
      $c.Connect('127.0.0.1', $Port); $c.Close(); return
    } catch { Start-Sleep -Milliseconds 300 }
  }
  throw "Port $Port not listening after $TimeoutSec s"
}

function Start-AppBg {
  param([string]$Proj, [hashtable]$EnvVars, [string]$OutLog)
  foreach ($k in $EnvVars.Keys) { Set-Item -Path "Env:$k" -Value $EnvVars[$k] }
  if (Test-Path $OutLog) { Remove-Item $OutLog -Force -ErrorAction SilentlyContinue }
  return Start-Process -FilePath 'dotnet' `
    -ArgumentList @('run', '--no-build', '--project', $Proj) `
    -WorkingDirectory $repoRoot -PassThru -NoNewWindow `
    -RedirectStandardOutput $OutLog -RedirectStandardError "$OutLog.err"
}

function Stop-App {
  param($Proc)
  if ($Proc -and -not $Proc.HasExited) {
    Stop-Process -Id $Proc.Id -Force -ErrorAction SilentlyContinue
    try { $Proc.WaitForExit(5000) | Out-Null } catch { }
  }
}

function Invoke-Mongosh {
  param([string]$Uri, [string]$Script)
  $out = docker run --rm --add-host=host.docker.internal:host-gateway mongo:7 `
    mongosh --quiet $Uri --eval $Script 2>&1
  if ($LASTEXITCODE -ne 0) { Write-Host $out -ForegroundColor Red; throw "mongosh failed against $Uri" }
  return ($out -join "`n")
}

function Get-Ids {
  param([string]$Uri, [string]$RunId)
  $probe = Invoke-Mongosh $Uri "var d=db.getSiblingDB('$db');print('IDS='+d.$coll.find({run:'$RunId'}).toArray().map(x=>x._id).sort().join(','))"
  $line = ($probe -split "`n" | Where-Object { $_ -match '^IDS=' } | Select-Object -First 1)
  $val = ($line -replace '^IDS=', '').Trim()
  if ([string]::IsNullOrWhiteSpace($val)) { return @() }
  return @($val -split ',' | Where-Object { $_ })
}

function Assert-Has {
  param([string]$Uri, [string]$RunId, [string[]]$Expected, [string]$Where)
  $seen = Get-Ids $Uri $RunId
  $missing = $Expected | Where-Object { $_ -notin $seen }
  if ($missing.Count -gt 0) { throw "$Where missing ids: $($missing -join ', ') (saw: $($seen -join ', '))" }
  Ok "$Where has $($Expected -join ', ')"
}

function Assert-Absent {
  param([string]$Uri, [string]$RunId, [string[]]$Forbidden, [string]$Where)
  $seen = Get-Ids $Uri $RunId
  $present = $Forbidden | Where-Object { $_ -in $seen }
  if ($present.Count -gt 0) { throw "$Where unexpectedly has: $($present -join ', ')" }
  Ok "$Where does NOT have $($Forbidden -join ', ') (as expected)"
}

function Wait-Converge {
  param([string]$Uri, [string]$RunId, [string[]]$Expected, [string]$Where, [int]$TimeoutSec = 40)
  $deadline = (Get-Date).AddSeconds($TimeoutSec)
  $last = -1
  while ((Get-Date) -lt $deadline) {
    $seen = Get-Ids $Uri $RunId
    $have = @($Expected | Where-Object { $_ -in $seen }).Count
    if ($have -ne $last) { Info "$Where converged $have/$($Expected.Count)"; $last = $have }
    if ($have -eq $Expected.Count) { Ok "$Where converged: $($Expected -join ', ')"; return }
    Start-Sleep -Milliseconds 500
  }
  throw "$Where did not converge to [$($Expected -join ', ')] within $TimeoutSec s"
}

function Write-ViaProxy {
  param([string]$RunId, [hashtable[]]$Docs)
  $js = "var d=db.getSiblingDB('$db');"
  foreach ($doc in $Docs) {
    $js += "d.$coll.insertOne({_id:'$($doc.id)',run:'$RunId',phase:'$($doc.phase)'});"
  }
  $js += "print('WROTE=' + d.$coll.countDocuments({run:'$RunId'}));"
  [void](Invoke-Mongosh $PROXY_URI_DOCKER $js)
}

function New-ProxyEnv {
  param([string]$PrimaryEndpoint, [string]$Container)
  return @{
    'DOTNET_ENVIRONMENT'                      = 'Local'
    'Logging__LogLevel__Default'              = 'Information'
    'Listener__BindAddress'                   = '127.0.0.1'
    'Listener__Port'                          = '27017'
    'Backends__PrimaryWrite__ForwardEndpoint' = $PrimaryEndpoint
    'Backends__PrimaryWrite__UseSrv'          = 'false'
    'Backends__PrimaryWrite__UseTls'          = 'false'
    'BlobMirror__ConnectionString'            = $azuriteConn
    'BlobMirror__ContainerName'               = $Container
    'BlobMirror__ReplicaId'                   = 'R0'
    'BlobMirror__LaneCount'                   = '8'
    'BlobMirror__BatchSize'                   = '200'
    'BlobMirror__FlushIntervalMs'             = '25'
    'Journal__Mode'                           = 'Off'
  }
}

function New-WorkerEnv {
  param([string]$TargetUri, [string]$Container)
  return @{
    'DOTNET_ENVIRONMENT'                        = 'Local'
    'Logging__LogLevel__Default'                = 'Information'
    'Mongo__Uri'                                = $TargetUri
    'Mongo__MaxBulkBatchSize'                   = '500'
    'Mongo__ApplyTimeoutMs'                     = '30000'
    'BlobMirror__ConnectionString'              = $azuriteConn
    'BlobMirror__ContainerName'                 = $Container
    'BlobMirror__LaneCount'                     = '8'
    'BlobMirror__ReaderPollIntervalMs'          = '25'
    'BlobMirror__JanitorIntervalSeconds'        = '1'
    'BlobMirror__MaxLeasesPerDrainer'           = '0'
    'BlobMirror__DeleteAfterApply'              = 'true'
    'Collator__Enabled'                         = 'true'
    'Collator__FlushIntervalMs'                 = '500'
    'Collator__FlushMaxDocs'                    = '15000'
    'Collator__MaxParallelCollections'          = '8'
    'Collator__MaxBulkParallelismPerCollection' = '8'
    'Collator__MaxBulkBatchSize'                = '1500'
  }
}

# ---------------- run ----------------
Write-Host "Migration scenario E2E  run=$rid  db=$db coll=$coll" -ForegroundColor Magenta
Write-Host "SOURCE(existing)=$SOURCE_HOST   TARGET(DocumentDB)=$TARGET_HOST" -ForegroundColor Magenta

try {
  # ---- infra ----
  Write-Host ""
  Write-Host "docker compose up -d --wait ..." -ForegroundColor Cyan
  docker compose -f $composeFile up -d --wait
  if ($LASTEXITCODE -ne 0) { throw "docker compose up failed." }
  Wait-Healthy 'dwp-primary-mongo'
  Wait-Healthy 'dwp-secondary-mongo'
  Wait-Healthy 'dwp-azurite'

  if (-not $SkipBuild) {
    Write-Host "Building proxy + worker ..." -ForegroundColor Cyan
    Push-Location $repoRoot
    try {
      dotnet build -nologo -v:m $proxyProj
      if ($LASTEXITCODE -ne 0) { throw "Build failed ($proxyProj)." }
      dotnet build -nologo -v:m $workerProj
      if ($LASTEXITCODE -ne 0) { throw "Build failed ($workerProj)." }
    } finally { Pop-Location }
  }

  $p1 = @("p1a-$rid", "p1b-$rid")
  $p3 = @("p3a-$rid", "p3b-$rid")
  $p4 = @("p4a-$rid")

  # ---- PHASE 1: apps behind proxy, no dual writes ----
  Section 1 "Apps behind proxy (primary=SOURCE, no worker / no dual writes)"
  $script:proxyProc = Start-AppBg $proxyProj (New-ProxyEnv $SOURCE_HOST "mig-$rid-p1") $proxyLog
  Wait-Port 27017
  Ok "proxy up (pid=$($script:proxyProc.Id)), primary=SOURCE"
  Write-ViaProxy $rid @(@{id=$p1[0];phase='1'}, @{id=$p1[1];phase='1'})
  Assert-Has    $SOURCE_URI_DOCKER $rid $p1 "SOURCE"
  Assert-Absent $TARGET_URI_DOCKER $rid $p1 "TARGET"
  Stop-App $script:proxyProc; $script:proxyProc = $null
  Ok "proxy stopped"

  # ---- PHASE 2: online-migrate SOURCE -> TARGET ----
  Section 2 "Seed the target (logical copy SOURCE -> TARGET)"
  $seedJs = @"
var src = new Mongo('host.docker.internal:27018');
var s = src.getDB('$db');
var docs = s.$coll.find({}).toArray();
var t = db.getSiblingDB('$db');
if (docs.length) { t.$coll.insertMany(docs); }
print('SEEDED=' + t.$coll.countDocuments({}));
"@
  Info (Invoke-Mongosh $TARGET_URI_DOCKER $seedJs)
  Assert-Has $TARGET_URI_DOCKER $rid $p1 "TARGET (after seed)"

  # ---- PHASE 3: flip + reverse-sync ----
  Section 3 "Flip proxy to TARGET, dual-write back to SOURCE"
  $script:proxyProc  = Start-AppBg $proxyProj  (New-ProxyEnv  $TARGET_HOST        "mig-$rid-p3") $proxyLog
  Wait-Port 27017
  $script:workerProc = Start-AppBg $workerProj (New-WorkerEnv $SOURCE_URI_DOCKER  "mig-$rid-p3") $workerLog
  Ok "proxy up (primary=TARGET), worker up (mirror -> SOURCE)"
  Write-ViaProxy $rid @(@{id=$p3[0];phase='3'}, @{id=$p3[1];phase='3'})
  Assert-Has     $TARGET_URI_DOCKER $rid $p3 "TARGET (sync write)"
  Wait-Converge  $SOURCE_URI_DOCKER $rid $p3 "SOURCE (reverse mirror)"
  Assert-Has     $SOURCE_URI_DOCKER $rid $p1 "SOURCE (still has pre-migration data)"

  # ---- PHASE 4: stop dual writes ----
  Section 4 "Stop dual writes (kill worker); new writes land on TARGET only"
  Stop-App $script:workerProc; $script:workerProc = $null
  Ok "worker stopped (dual writes off)"
  Write-ViaProxy $rid @(@{id=$p4[0];phase='4'})
  Assert-Has $TARGET_URI_DOCKER $rid $p4 "TARGET"
  Info "waiting a grace period to confirm SOURCE does not receive the write ..."
  Start-Sleep -Seconds 6
  Assert-Absent $SOURCE_URI_DOCKER $rid $p4 "SOURCE (dual writes stopped)"

  Write-Host ""
  Write-Host "ALL PHASES PASSED - migration scenario verified end-to-end." -ForegroundColor Green
}
finally {
  Stop-App $script:workerProc
  Stop-App $script:proxyProc
  if (-not $KeepUp) {
    Write-Host ""
    Write-Host "docker compose down ..." -ForegroundColor Yellow
    docker compose -f $composeFile down --remove-orphans | Out-Null
  } else {
    Write-Host "Leaving docker compose up (-KeepUp)." -ForegroundColor DarkGray
  }
  Write-Host "Logs: proxy=$proxyLog  worker=$workerLog" -ForegroundColor DarkGray
}
