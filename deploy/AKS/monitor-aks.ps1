# Live monitor for the AKS AzDocDBProxy_DualWrt stack.
# One-line-per-tick snapshot every $IntervalSec of the metrics that matter
# during a restore: pod status, CPU/mem, blob-log growth, worker apply
# progress, LB endpoint reachability.
#
# Usage:
#   pwsh -File .\deploy\AKS\monitor-aks.ps1
#   pwsh -File .\deploy\AKS\monitor-aks.ps1 -IntervalSec 5 -TailLog

param(
    [string]$ResourceGroupName = '<resource-group>',
    [string]$AksClusterName    = '<aks-cluster>',
    [string]$StorageAccount    = '<storage-account>',
    [string]$Container         = 'dwp-mirror-log',
    [string]$Namespace         = 'dwp',
    [string]$ProxyIp           = '<proxy-ip>',
    [int]$IntervalSec          = 10,
    [switch]$TailLog
)

$ErrorActionPreference = 'Continue'

Write-Host "=== AKS dwp monitor ===" -ForegroundColor Cyan
Write-Host "Cluster    : $AksClusterName ($ResourceGroupName)" -ForegroundColor Gray
Write-Host "Namespace  : $Namespace" -ForegroundColor Gray
Write-Host "Storage    : $StorageAccount / $Container" -ForegroundColor Gray
Write-Host "Proxy LB   : ${ProxyIp}:27017" -ForegroundColor Gray
Write-Host "Interval   : ${IntervalSec}s`n" -ForegroundColor Gray

$header = "{0,-8} {1,-6} {2,-6} {3,-8} {4,-8} {5,-6} {6,-6} {7,-8} {8,-10} {9,-6} {10}" -f `
    'time','pRun','wRun','pCPU','wCPU','pMem','wMem','blobs','bytes','tcp','worker-tail'
Write-Host $header -ForegroundColor Yellow
Write-Host ('-' * 120) -ForegroundColor DarkGray

function Get-BlobStats {
    param([string]$Account, [string]$Container)
    $json = az storage blob list `
        --account-name $Account `
        --container-name $Container `
        --auth-mode login `
        --num-results '*' `
        --query "[].{n:name, s:properties.contentLength}" -o json 2>$null
    if (-not $json) { return @{ Count = 0; Bytes = 0 } }
    $blobs = $json | ConvertFrom-Json
    if (-not $blobs) { return @{ Count = 0; Bytes = 0 } }
    $bytes = ($blobs | Measure-Object -Property s -Sum).Sum
    return @{ Count = $blobs.Count; Bytes = $bytes }
}

function Format-Bytes {
    param([long]$Bytes)
    if     ($Bytes -ge 1TB) { '{0:N2}T' -f ($Bytes / 1TB) }
    elseif ($Bytes -ge 1GB) { '{0:N2}G' -f ($Bytes / 1GB) }
    elseif ($Bytes -ge 1MB) { '{0:N1}M' -f ($Bytes / 1MB) }
    elseif ($Bytes -ge 1KB) { '{0:N0}K' -f ($Bytes / 1KB) }
    else                    { "$Bytes" }
}

function Test-Tcp {
    param([string]$Ip, [int]$Port, [int]$TimeoutMs = 1500)
    $tcp = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $tcp.BeginConnect($Ip, $Port, $null, $null)
        if ($iar.AsyncWaitHandle.WaitOne($TimeoutMs, $false)) {
            $tcp.EndConnect($iar); return 'up'
        }
        return 'DOWN'
    } catch { return 'ERR' } finally { $tcp.Close() }
}

while ($true) {
    $now = (Get-Date).ToString('HH:mm:ss')

    # Pod status counts (running / total per app label)
    $pods = kubectl -n $Namespace get pods -o json 2>$null | ConvertFrom-Json
    $proxyPods  = @($pods.items | Where-Object { $_.metadata.labels.app -eq 'dwp-proxy'  })
    $workerPods = @($pods.items | Where-Object { $_.metadata.labels.app -eq 'dwp-worker' })
    $pRun = "$((@($proxyPods  | Where-Object { $_.status.phase -eq 'Running' })).Count)/$($proxyPods.Count)"
    $wRun = "$((@($workerPods | Where-Object { $_.status.phase -eq 'Running' })).Count)/$($workerPods.Count)"

    # kubectl top (may be empty on first tick before metrics settle).
    # Parse defensively: trim, split on runs of whitespace, only accept rows
    # that look like  <podname>  <NNNm>  <NNNMi>.
    $topJson = kubectl -n $Namespace top pods --no-headers 2>$null
    $pCpu = $wCpu = $pMem = $wMem = '-'
    if ($topJson) {
        $pCpuSum = 0; $pMemSum = 0; $pHit = $false
        $wCpuSum = 0; $wMemSum = 0; $wHit = $false
        foreach ($raw in ($topJson -split "`r?`n")) {
            $line = $raw.Trim()
            if (-not $line) { continue }
            $cols = $line -split '\s+'
            if ($cols.Count -lt 3) { continue }
            $name = $cols[0]
            if ($cols[1] -notmatch '^(\d+)m$') { continue }
            $cpuM = [int]$Matches[1]
            if ($cols[2] -notmatch '^(\d+)Mi$') { continue }
            $memM = [int]$Matches[1]
            if     ($name -like 'dwp-proxy-*')  { $pCpuSum += $cpuM; $pMemSum += $memM; $pHit = $true }
            elseif ($name -like 'dwp-worker-*') { $wCpuSum += $cpuM; $wMemSum += $memM; $wHit = $true }
        }
        if ($pHit) { $pCpu = "${pCpuSum}m"; $pMem = "${pMemSum}Mi" }
        if ($wHit) { $wCpu = "${wCpuSum}m"; $wMem = "${wMemSum}Mi" }
    }

    # Blob-log stats
    $bs = Get-BlobStats -Account $StorageAccount -Container $Container
    $blobCount = $bs.Count
    $blobBytes = Format-Bytes $bs.Bytes

    # LB TCP reachability
    $tcp = Test-Tcp -Ip $ProxyIp -Port 27017

    # Worker log tail (last non-empty line, trimmed)
    $tailLine = ''
    $firstWorker = ($workerPods | Where-Object { $_.status.phase -eq 'Running' } | Select-Object -First 1).metadata.name
    if ($firstWorker) {
        $logLine = kubectl -n $Namespace logs $firstWorker --tail=1 2>$null
        if ($logLine) { $tailLine = ($logLine -replace '\s+', ' ') }
        if ($tailLine.Length -gt 60) { $tailLine = $tailLine.Substring($tailLine.Length - 60) }
    }

    $line = "{0,-8} {1,-6} {2,-6} {3,-8} {4,-8} {5,-6} {6,-6} {7,-8} {8,-10} {9,-6} {10}" -f `
        $now, $pRun, $wRun, $pCpu, $wCpu, $pMem, $wMem, $blobCount, $blobBytes, $tcp, $tailLine

    $color = 'Gray'
    $proxyFull  = $proxyPods.Count  -gt 0 -and $pRun -eq "$($proxyPods.Count)/$($proxyPods.Count)"
    $workerFull = $workerPods.Count -gt 0 -and $wRun -eq "$($workerPods.Count)/$($workerPods.Count)"
    if ($tcp -ne 'up' -or -not $proxyFull -or -not $workerFull) { $color = 'DarkYellow' }
    Write-Host $line -ForegroundColor $color

    Start-Sleep -Seconds $IntervalSec
}
