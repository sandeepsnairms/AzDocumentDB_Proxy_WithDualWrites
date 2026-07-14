#!/usr/bin/env pwsh
# Watch the mirror-apply backlog drain in real time.
# Uses `kubectl logs --since=<window>` (immediate, no LAW ingestion delay).
# Declares "backlog drained" after ConsecutiveZero windows in a row with no
# Bulk applied events fleet-wide. IdleLeaseReleaseSeconds default = 120s, so
# 3 consecutive zero windows of 30s is a strong signal.

param(
    [string]$Namespace = 'dwp',
    [string]$AppLabel = 'app=dwp-worker',
    [int]$WindowSeconds = 30,
    [int]$ConsecutiveZeroToDeclareDone = 3,
    [int]$MaxMinutes = 60
)

$ErrorActionPreference = 'Stop'
$start = Get-Date
$deadline = $start.AddMinutes($MaxMinutes)
$zeroStreak = 0
$sampleNo = 0
$peakRate = 0.0
$totalEnv = 0L
$backlogStart = $null

Write-Host ("=== Mirror-apply backlog monitor  window={0}s  done-after={1}x0  max={2}min ===" -f $WindowSeconds,$ConsecutiveZeroToDeclareDone,$MaxMinutes) -ForegroundColor Cyan
Write-Host "Time UTC              batches   envelopes   env/s    p95_ms   note"
Write-Host "--------------------  --------  ----------  -------  -------  ----"

while ((Get-Date) -lt $deadline) {
    $sampleNo++
    $tSample = Get-Date
    $sinceArg = ("{0}s" -f $WindowSeconds)
    $raw = kubectl -n $Namespace logs -l $AppLabel --since=$sinceArg --tail=-1 --prefix=false 2>$null
    if (-not $raw) { $raw = @() }

    # Bulk applied lines look like:
    #   Bulk applied to db.coll ops=NNN ok=NNN ... elapsedMs=NNN
    $matches = @($raw | Select-String -Pattern 'Bulk applied to .* ops=(\d+) .* elapsedMs=(\d+)' -AllMatches)
    $batches = $matches.Count
    $envSum = 0L
    $elapsed = @()
    foreach ($m in $matches) {
        $envSum += [long]$m.Matches[0].Groups[1].Value
        $elapsed += [int]$m.Matches[0].Groups[2].Value
    }
    $rate = if ($WindowSeconds -gt 0) { [math]::Round($envSum / $WindowSeconds, 1) } else { 0.0 }
    $p95 = if ($elapsed.Count -gt 0) {
        $sorted = $elapsed | Sort-Object
        $sorted[[math]::Min($sorted.Count-1, [int][math]::Ceiling($sorted.Count * 0.95) - 1)]
    } else { 0 }

    if ($rate -gt $peakRate) { $peakRate = $rate }
    $totalEnv += $envSum
    if ($envSum -gt 0 -and $backlogStart -eq $null) { $backlogStart = $tSample }

    $note = ''
    if ($envSum -eq 0) {
        $zeroStreak++
        $note = ("zero streak={0}" -f $zeroStreak)
    } else {
        $zeroStreak = 0
    }

    Write-Host ("{0}  {1,8}  {2,10}  {3,7}  {4,7}  {5}" -f `
        (Get-Date -Format 'yyyy-MM-ddTHH:mm:ssZ'), $batches, $envSum, $rate, $p95, $note)

    if ($zeroStreak -ge $ConsecutiveZeroToDeclareDone) {
        $elapsedMin = [math]::Round(((Get-Date) - $start).TotalMinutes, 2)
        $drainMin = if ($backlogStart) { [math]::Round(($tSample - $backlogStart).TotalMinutes, 2) } else { 0.0 }
        Write-Host ""
        Write-Host ("=== Backlog drained after {0} zero windows ===" -f $ConsecutiveZeroToDeclareDone) -ForegroundColor Green
        Write-Host ("Monitor ran      : {0} min" -f $elapsedMin) -ForegroundColor Gray
        Write-Host ("Envelopes seen   : {0}" -f $totalEnv) -ForegroundColor Gray
        Write-Host ("Peak env/s       : {0}" -f $peakRate) -ForegroundColor Gray
        if ($backlogStart) {
            Write-Host ("Active drain span: {0} min (first non-zero window -> now)" -f $drainMin) -ForegroundColor Gray
        } else {
            Write-Host "Active drain span: 0 min (no apply activity observed - backlog was already empty at monitor start)" -ForegroundColor Yellow
        }
        exit 0
    }

    Start-Sleep -Seconds $WindowSeconds
}

Write-Host ""
Write-Host "=== Monitor deadline reached without declaring done ===" -ForegroundColor Yellow
Write-Host ("Envelopes seen   : {0}" -f $totalEnv) -ForegroundColor Gray
Write-Host ("Peak env/s       : {0}" -f $peakRate) -ForegroundColor Gray
Write-Host ("Zero-streak at end: {0}" -f $zeroStreak) -ForegroundColor Gray
exit 1
