param(
    [int]$Docs = 20000,
    [int]$Concurrency = 16,
    [int]$BatchSize = 1000
)

$ErrorActionPreference = 'Stop'

function Get-QueueCounts {
    $j = az servicebus queue show -g MongoMigrationProxyTest_Sandeep `
        --namespace-name dwp-sb-m4lmplj4xjsjs -n mirror-ops `
        --query "countDetails" -o json 2>$null | ConvertFrom-Json
    return [pscustomobject]@{
        Active = [int]$j.activeMessageCount
        Dlq    = [int]$j.deadLetterMessageCount
        Sched  = [int]$j.scheduledMessageCount
    }
}

$pre = Get-QueueCounts
Write-Host "Pre-test: active=$($pre.Active) dlq=$($pre.Dlq)" -ForegroundColor Cyan

if (-not $env:DWP_PROXY_URI -or -not $env:DWP_SECONDARY_URI) {
    throw "DWP_PROXY_URI / DWP_SECONDARY_URI must be set in this shell."
}

# Start probe in background — it will do the primary insert load then time out trying to converge (noop = no secondary writes)
$probeJob = Start-Job -ScriptBlock {
    param($docs, $conc, $batch, $repoRoot, $proxyUri, $secUri)
    Set-Location $repoRoot
    $env:DWP_PROXY_URI     = $proxyUri
    $env:DWP_SECONDARY_URI = $secUri
    & dotnet run --project tools/AzDocDBProxy_DualWrt.Replay/AzDocDBProxy_DualWrt.Replay.csproj -c Release --no-build -- `
        probe --docs $docs --concurrency $conc --batch-size $batch --converge-timeout 5 2>&1
} -ArgumentList $Docs, $Concurrency, $BatchSize, $PWD.Path, $env:DWP_PROXY_URI, $env:DWP_SECONDARY_URI

Write-Host "Probe job started: $($probeJob.Id). Polling queue..." -ForegroundColor Cyan

$samples = New-Object 'System.Collections.Generic.List[object]'
$peakActive = 0
$peakAt = $null
$startedAt = Get-Date

# Poll until queue stabilizes near 0 OR job completes + 30s idle
$idleSeconds = 0
$lastActive = -1
while ($true) {
    Start-Sleep -Milliseconds 1000
    $q = Get-QueueCounts
    $now = Get-Date
    $samples.Add([pscustomobject]@{ T = $now; Active = $q.Active; Dlq = $q.Dlq })
    if ($q.Active -gt $peakActive) {
        $peakActive = $q.Active
        $peakAt = $now
    }
    Write-Host ("  t={0,5:0.0}s  active={1,6}  dlq={2}" -f (($now - $startedAt).TotalSeconds), $q.Active, $q.Dlq)

    if ($q.Active -eq 0 -and $lastActive -eq 0) {
        $idleSeconds++
        if ($idleSeconds -ge 3 -and $probeJob.State -ne 'Running') { break }
        if ($idleSeconds -ge 10) { break }
    } else {
        $idleSeconds = 0
    }
    $lastActive = $q.Active

    if (($now - $startedAt).TotalSeconds -gt 600) { Write-Warning "Hard 10-min stop."; break }
}

# Reap probe job
Wait-Job $probeJob -Timeout 60 | Out-Null
$probeOutput = Receive-Job $probeJob 2>&1
Remove-Job $probeJob -Force

Write-Host "`n--- Probe output (last 12 lines) ---" -ForegroundColor Cyan
$probeOutput | Select-Object -Last 12

# Compute drain rate: from peak back down to 0
$drainStart = $samples | Where-Object { $_.Active -eq $peakActive } | Select-Object -First 1
$drainEnd   = $samples | Where-Object { $_.T -gt $drainStart.T -and $_.Active -eq 0 } | Select-Object -First 1

Write-Host "`n====== NOOP PIPELINE THROUGHPUT ======" -ForegroundColor Green
Write-Host ("docs sent to primary : {0}" -f $Docs)
Write-Host ("peak queue depth     : {0} at +{1:0.0}s" -f $peakActive, (($peakAt - $startedAt).TotalSeconds))
if ($drainEnd) {
    $drainSecs = ($drainEnd.T - $drainStart.T).TotalSeconds
    $drainRate = [math]::Round($peakActive / [math]::Max(0.1, $drainSecs), 0)
    Write-Host ("drain time peak->0   : {0:0.0}s" -f $drainSecs)
    Write-Host ("pipeline drain rate  : {0} docs/s (noop, pure SB+batcher+dispatch)" -f $drainRate)
} else {
    Write-Host "Queue did not reach 0 within the observation window." -ForegroundColor Yellow
}
Write-Host "======================================" -ForegroundColor Green
