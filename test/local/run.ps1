<#
.SYNOPSIS
Boots the full local dual-write proxy stack: primary Mongo + secondary Mongo + Azurite
via docker compose, then launches the worker (background) and proxy (foreground).

.DESCRIPTION
End-to-end topology mirrored from production:
  mongosh / driver
        │
        ▼   (Mongo wire on 27017)
     PROXY  ───► primary-mongo:27018   (live write path, synchronous)
        │
        └────► Azurite blob-log ──► WORKER ──► secondary-mongo:27019

Everything runs on localhost. Config is passed via environment variables so no
appsettings.Local.json files are created (which would be gitignored anyway).

Press Ctrl+C to stop the proxy; use stop.ps1 (or the -Down switch) to tear down
docker services and the worker background job.

.PARAMETER Down
Tear down: stop worker + docker compose. Skip proxy start.

.PARAMETER Rebuild
Force `dotnet build` before launch.

.PARAMETER SkipCompose
Assume docker compose is already up (faster iteration).

.PARAMETER Verbose
Set MinimumLevel=Debug on both proxy and worker.

.EXAMPLE
  ./run.ps1                    # first run: brings compose up, waits healthy, launches worker+proxy
  ./run.ps1 -SkipCompose       # faster restart when containers already healthy
  ./run.ps1 -Down              # cleanup
#>

[CmdletBinding()]
param(
  [switch]$Down,
  [switch]$Rebuild,
  [switch]$SkipCompose,
  [switch]$VerboseLogs
)

$ErrorActionPreference = 'Stop'
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot  = Resolve-Path (Join-Path $scriptDir '..\..')
$composeFile = Join-Path $scriptDir 'docker-compose.yml'
$workerLog = Join-Path $env:TEMP 'dwp-worker.log'
$workerPidFile = Join-Path $env:TEMP 'dwp-worker.pid'

# ---------- helpers ----------
function Test-DockerReady {
  try { docker version --format '{{.Server.Version}}' *>$null; return $LASTEXITCODE -eq 0 }
  catch { return $false }
}

function Wait-Healthy {
  param([string]$Name, [int]$TimeoutSec = 60)
  $deadline = (Get-Date).AddSeconds($TimeoutSec)
  while ((Get-Date) -lt $deadline) {
    $s = docker inspect --format '{{.State.Health.Status}}' $Name 2>$null
    if ($s -eq 'healthy') { Write-Host "  ✓ $Name healthy" -ForegroundColor Green; return }
    Start-Sleep -Milliseconds 500
  }
  throw "$Name did not reach healthy within $TimeoutSec s"
}

function Stop-Worker {
  if (Test-Path $workerPidFile) {
    $workerPid = Get-Content $workerPidFile -ErrorAction SilentlyContinue
    if ($workerPid) {
      Get-Process -Id $workerPid -ErrorAction SilentlyContinue | ForEach-Object {
        Write-Host "Stopping worker pid=$($_.Id) ..." -ForegroundColor Yellow
        Stop-Process -Id $_.Id -Force -ErrorAction SilentlyContinue
      }
    }
    Remove-Item $workerPidFile -ErrorAction SilentlyContinue
  }
}

# ---------- teardown path ----------
if ($Down) {
  Stop-Worker
  if (-not $SkipCompose) {
    Write-Host "docker compose down ..." -ForegroundColor Yellow
    docker compose -f $composeFile down --remove-orphans
  }
  Write-Host "Stack down. Worker log: $workerLog" -ForegroundColor Green
  return
}

if (-not (Test-DockerReady)) {
  throw "Docker daemon not reachable. Start Docker Desktop / dockerd and retry."
}

# ---------- optional rebuild ----------
if ($Rebuild) {
  Write-Host "Building solution ..." -ForegroundColor Cyan
  Push-Location $repoRoot
  try { dotnet build -nologo -v:m AzDocDBProxy_DualWrt.slnx } finally { Pop-Location }
  if ($LASTEXITCODE -ne 0) { throw "Build failed." }
}

# ---------- compose up ----------
if (-not $SkipCompose) {
  Write-Host "docker compose up -d ..." -ForegroundColor Cyan
  docker compose -f $composeFile up -d --wait
  if ($LASTEXITCODE -ne 0) { throw "docker compose up failed." }
} else {
  Write-Host "Skipping compose (assuming already up)." -ForegroundColor DarkGray
}

Wait-Healthy 'dwp-primary-mongo'
Wait-Healthy 'dwp-secondary-mongo'
Wait-Healthy 'dwp-azurite'

# ---------- config (env-var driven, no file writes) ----------
# Azurite well-known dev account. Public constant; safe in scripts.
$azuriteAccount = 'devstoreaccount1'
$azuriteKey     = 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='
$azuriteConn    = "DefaultEndpointsProtocol=http;AccountName=$azuriteAccount;AccountKey=$azuriteKey;BlobEndpoint=http://127.0.0.1:10000/$azuriteAccount;"
$mirrorContainer = 'dwp-mirror-log-local'
$logLevel = if ($VerboseLogs) { 'Debug' } else { 'Information' }

# .NET Configuration binds `Section__Key` env vars automatically via AddEnvironmentVariables
$proxyEnv = @{
  'DOTNET_ENVIRONMENT'                        = 'Local'
  'Logging__LogLevel__Default'                = $logLevel
  'Listener__BindAddress'                     = '127.0.0.1'
  'Listener__Port'                            = '27017'
  'Backends__PrimaryWrite__ForwardEndpoint'   = '127.0.0.1:27018'
  'Backends__PrimaryWrite__UseSrv'            = 'false'
  'Backends__PrimaryWrite__UseTls'            = 'false'
  'BlobMirror__ConnectionString'              = $azuriteConn
  'BlobMirror__ContainerName'                 = $mirrorContainer
  'BlobMirror__ReplicaId'                     = 'R0'
  'BlobMirror__LaneCount'                     = '8'
  'BlobMirror__BatchSize'                     = '200'
  'BlobMirror__FlushIntervalMs'               = '25'
  'Journal__Mode'                             = 'Off'
}

$workerEnv = @{
  'DOTNET_ENVIRONMENT'                    = 'Local'
  'Logging__LogLevel__Default'            = $logLevel
  'Mongo__Uri'                            = 'mongodb://127.0.0.1:27019/?directConnection=true'
  'Mongo__MaxBulkBatchSize'               = '500'
  'Mongo__ApplyTimeoutMs'                 = '30000'
  'BlobMirror__ConnectionString'          = $azuriteConn
  'BlobMirror__ContainerName'             = $mirrorContainer
  'BlobMirror__LaneCount'                 = '8'
  'BlobMirror__ReaderPollIntervalMs'      = '25'
  'BlobMirror__JanitorIntervalSeconds'    = '1'
  'BlobMirror__MaxLeasesPerDrainer'       = '0'   # single-worker local: take all replica folders
  'BlobMirror__DeleteAfterApply'          = 'true'
  # Collator config matches production AKS (see deploy/AKS/deploy-to-aks.ps1).
  # Keep in sync so local repro exercises the sharded flush path.
  'Collator__Enabled'                          = 'true'
  'Collator__FlushIntervalMs'                  = '1500'
  'Collator__FlushMaxDocs'                     = '15000'
  'Collator__MaxParallelCollections'           = '8'
  'Collator__MaxBulkParallelismPerCollection'  = '8'
  'Collator__MaxBulkBatchSize'                 = '1500'
}

function New-ProcessStartInfo {
  # Legacy helper (kept for compatibility). Current workflow uses Start-Process
  # + -RedirectStandardOutput which is simpler and works cleanly on Windows PS.
  param([string]$Project, [hashtable]$Env, [string]$StdOut, [string]$StdErr)
  $psi = New-Object System.Diagnostics.ProcessStartInfo
  $psi.FileName = 'dotnet'
  $psi.ArgumentList.Add('run') | Out-Null
  $psi.ArgumentList.Add('--no-build') | Out-Null
  $psi.ArgumentList.Add('--project') | Out-Null
  $psi.ArgumentList.Add($Project) | Out-Null
  $psi.WorkingDirectory = $repoRoot
  $psi.UseShellExecute = $false
  $psi.RedirectStandardOutput = [bool]$StdOut
  $psi.RedirectStandardError  = [bool]$StdErr
  foreach ($k in $Env.Keys) { $psi.EnvironmentVariables[$k] = $Env[$k] }
  return $psi
}

# Ensure a fresh build if -no-build won't fly (missing bin/)
$proxyProj  = 'src/AzDocDBProxy_DualWrt/AzDocDBProxy_DualWrt.csproj'
$workerProj = 'src/AzDocDBProxy_DualWrt.Worker/AzDocDBProxy_DualWrt.Worker.csproj'
$proxyBin   = Join-Path $repoRoot 'src/AzDocDBProxy_DualWrt/bin/Debug/net10.0/AzDocDBProxy_DualWrt.dll'
$workerBin  = Join-Path $repoRoot 'src/AzDocDBProxy_DualWrt.Worker/bin/Debug/net10.0/AzDocDBProxy_DualWrt.Worker.dll'
if (-not (Test-Path $proxyBin) -or -not (Test-Path $workerBin) -or $Rebuild) {
  Write-Host "Building projects (missing bin or -Rebuild) ..." -ForegroundColor Cyan
  Push-Location $repoRoot
  try { dotnet build -nologo -v:m $proxyProj $workerProj } finally { Pop-Location }
  if ($LASTEXITCODE -ne 0) { throw "Build failed." }
}

# ---------- launch worker (background, logs → temp file) ----------
Stop-Worker
"" | Set-Content $workerLog
"" | Set-Content "$workerLog.err"
Write-Host ""
Write-Host "Launching WORKER (background, log → $workerLog) ..." -ForegroundColor Cyan
# Apply worker env vars to the current process env so the child inherits them,
# then snapshot the current values so we can restore them for the proxy.
$savedEnv = @{}
foreach ($k in $workerEnv.Keys) {
  $savedEnv[$k] = [Environment]::GetEnvironmentVariable($k, 'Process')
  Set-Item -Path "env:$k" -Value $workerEnv[$k]
}
$workerProc = Start-Process -FilePath dotnet `
  -ArgumentList $workerBin `
  -RedirectStandardOutput $workerLog `
  -RedirectStandardError  "$workerLog.err" `
  -WorkingDirectory $repoRoot `
  -WindowStyle Hidden `
  -PassThru
$workerProc.Id | Set-Content $workerPidFile
# Restore inherited env so proxy launches with a clean slate.
foreach ($k in $workerEnv.Keys) {
  if ($null -eq $savedEnv[$k]) { Remove-Item -Path "env:$k" -ErrorAction SilentlyContinue }
  else { Set-Item -Path "env:$k" -Value $savedEnv[$k] }
}
Write-Host "  worker pid=$($workerProc.Id)" -ForegroundColor DarkGray

# Give the worker a moment to spin up the drain service
Start-Sleep -Seconds 3
if ($workerProc.HasExited) {
  Write-Host "WORKER exited early. Tail:" -ForegroundColor Red
  Get-Content $workerLog -Tail 30
  Write-Host "--- stderr ---" -ForegroundColor Red
  Get-Content "$workerLog.err" -Tail 20
  throw "Worker failed to start."
}

# ---------- launch proxy (foreground, this shell) ----------
Write-Host ""
Write-Host "Endpoints:" -ForegroundColor Green
Write-Host "  proxy      → mongodb://127.0.0.1:27017/?directConnection=true"
Write-Host "  primary    → mongodb://127.0.0.1:27018/?directConnection=true (direct)"
Write-Host "  secondary  → mongodb://127.0.0.1:27019/?directConnection=true (dual-write target)"
Write-Host "  azurite    → http://127.0.0.1:10000/devstoreaccount1"
Write-Host "  mirror ctn → $mirrorContainer"
Write-Host ""
Write-Host "Smoke test:  pwsh $scriptDir\smoke.ps1"
Write-Host "Worker log:  Get-Content $workerLog -Wait -Tail 20"
Write-Host "Tear down:   pwsh $scriptDir\run.ps1 -Down"
Write-Host ""
Write-Host "Launching PROXY in foreground. Ctrl+C to stop." -ForegroundColor Cyan
Write-Host ""

foreach ($k in $proxyEnv.Keys) { Set-Item -Path "env:$k" -Value $proxyEnv[$k] }
try {
  Push-Location $repoRoot
  # Run the built DLL directly to avoid dotnet-run triggering an msbuild pass
  # that would collide with the running worker's file locks.
  & dotnet $proxyBin
} finally {
  Pop-Location
  Stop-Worker
  Write-Host ""
  Write-Host "Proxy exited. Worker stopped. (Compose still up — run with -Down to remove.)" -ForegroundColor Yellow
}
